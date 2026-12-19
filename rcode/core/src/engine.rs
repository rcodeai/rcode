//! Two-phase extension lifecycle: topological init/post-init, supervised concurrent run, reverse shutdown.
//!
//! Spec: CORE-API-01, CORE-API-02, CORE-API-04, CORE-INV-02, CTR-INV-02
use crate::checkpoint::{
    participant_id_is_valid, participant_set_matches, validate_checkpoint_data, CheckpointBackend,
    CheckpointData, CheckpointParticipant, CheckpointParticipation, CheckpointStaging,
    ParticipantSnapshot, QuiescePhase, CHECKPOINT_FORMAT_VERSION, ROOT_PARTICIPANT_ID,
};
use crate::config::{ConfigDocument, ConfigValidationPayload, HOOK_CONFIG_VALIDATE};
use crate::error::{CoreError, CoreResult};
use crate::keys::HookOutcome;
use crate::scope::Scope;
use crate::sources::{PreparedSources, SourceContext, SourceInputs, SourcePass};
use async_trait::async_trait;
use std::collections::{BinaryHeap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::task::{JoinError, JoinSet};
use tokio::time::Instant;
/// Dyn-compatible async extension lifecycle: `init`, `post_init`, then `run`, then `shutdown`
/// (`CORE-API-01`).
#[async_trait]
pub trait Extension: Send + Sync {
    fn name(&self) -> &str;
    fn depends_on(&self) -> &[&str] { &[] }
    fn after(&self) -> &[&str] { &[] }
    /// REQUIRED (no default): explicit statelessness or this extension's checkpoint participant.
    fn checkpoint_participation(&self) -> CheckpointParticipation;
    async fn prepare_source_inputs(
        &self,
        _scope: &Scope,
        _inputs: &mut SourceInputs,
    ) -> CoreResult<()> {
        Ok(())
    }

    async fn prepare_sources(&self, _ctx: &mut SourceContext<'_>) -> CoreResult<()> { Ok(()) }
    async fn init(&self, scope: &Scope) -> CoreResult<()> { let _ = scope; Ok(()) }
    async fn post_init(&self, scope: &Scope) -> CoreResult<()> { let _ = scope; Ok(()) }
    /// Optional graceful-quiescence hook driven by `Engine` checkpoint preparation.
    async fn quiesce(&self, scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        let _ = (scope, phase);
        Ok(())
    }
    async fn run(&self, scope: Scope) -> CoreResult<()> { let _ = scope; Ok(()) }
    async fn shutdown(&self, scope: &Scope) -> CoreResult<()> { let _ = scope; Ok(()) }
}
fn position(extensions: &[Arc<dyn Extension>], name: &str) -> Option<usize> {
    extensions.iter().position(|extension| extension.name() == name)
}
/// Deterministic, duplicate-rejecting extension collection (`CORE-API-04`).
#[derive(Default)]
pub struct ExtensionRegistry {
    extensions: Vec<Arc<dyn Extension>>,
}
impl ExtensionRegistry {
    pub fn new() -> Self { Self::default() }
    pub fn register(&mut self, extension: Arc<dyn Extension>) -> CoreResult<()> {
        if position(&self.extensions, extension.name()).is_some() {
            return Err(CoreError::DuplicateExtension(extension.name().to_string()));
        }
        self.extensions.push(extension);
        Ok(())
    }
    pub fn replace(&mut self, extension: Arc<dyn Extension>) {
        match position(&self.extensions, extension.name()) {
            Some(index) => self.extensions[index] = extension,
            None => self.extensions.push(extension),
        }
    }
    pub fn get(&self, name: &str) -> Option<Arc<dyn Extension>> {
        position(&self.extensions, name).map(|index| Arc::clone(&self.extensions[index]))
    }
    pub fn iter(&self) -> impl Iterator<Item = &Arc<dyn Extension>> { self.extensions.iter() }
}
/// Validates the dependency graph before constructing an `Engine` (`CORE-API-02`).
pub struct EngineBuilder {
    registry: ExtensionRegistry,
    initial_config: ConfigDocument,
    shutdown_timeout: Option<Duration>,
    checkpoint_preparation_timeout: Option<Duration>,
    root_participation: Option<CheckpointParticipation>,
}
impl EngineBuilder {
    pub fn new() -> Self {
        // Draining and checkpoint preparation are unbounded until configured: no numeric
        // defaults are invented (`CORE-API-02`, `CTR-INV-02`).
        Self {
            registry: ExtensionRegistry::new(),
            initial_config: ConfigDocument::new(),
            shutdown_timeout: None,
            checkpoint_preparation_timeout: None,
            root_participation: None,
        }
    }
    pub fn with_registry(mut self, registry: ExtensionRegistry) -> CoreResult<Self> {
        for extension in registry.extensions {
            self.registry.register(extension)?;
        }
        Ok(self)
    }
    pub fn register<E: Extension + 'static>(self, extension: E) -> CoreResult<Self> {
        self.register_arc(Arc::new(extension))
    }
    pub fn register_arc(mut self, extension: Arc<dyn Extension>) -> CoreResult<Self> {
        self.registry.register(extension)?;
        Ok(self)
    }
    pub fn replace<E: Extension + 'static>(self, extension: E) -> Self {
        self.replace_arc(Arc::new(extension))
    }
    pub fn replace_arc(mut self, extension: Arc<dyn Extension>) -> Self {
        self.registry.replace(extension);
        self
    }
    pub fn with_initial_config(mut self, config: ConfigDocument) -> Self {
        self.initial_config = config;
        self
    }
    pub fn with_shutdown_timeout(mut self, timeout: Duration) -> Self {
        self.shutdown_timeout = Some(timeout);
        self
    }
    /// REQUIRED: the composition root must explicitly declare its checkpoint participation.
    pub fn with_root_checkpoint_participation(mut self, participation: CheckpointParticipation) -> Self {
        self.root_participation = Some(participation);
        self
    }
    /// Bounds graceful checkpoint preparation only; independent of `with_shutdown_timeout`.
    pub fn with_checkpoint_preparation_timeout(mut self, timeout: Duration) -> Self {
        self.checkpoint_preparation_timeout = Some(timeout);
        self
    }
    /// Validates names, graph, root participation, and participant IDs; returns a `Created` engine.
    pub fn build(self) -> CoreResult<Engine> {
        let EngineBuilder {
            registry,
            initial_config,
            shutdown_timeout,
            checkpoint_preparation_timeout,
            root_participation,
        } = self;
        let extensions = registry.extensions;
        let root_participation = root_participation.ok_or_else(|| {
            CoreError::Config(
                "root checkpoint participation must be declared with with_root_checkpoint_participation"
                    .to_string(),
            )
        })?;
        if extensions.iter().any(|extension| extension.name() == ROOT_PARTICIPANT_ID) {
            return Err(CoreError::Config(format!(
                "extension name '{ROOT_PARTICIPANT_ID}' is reserved for the root checkpoint participant"
            )));
        }
        let order = validate_graph(&extensions)?;
        let mut participants = Vec::new();
        for index in &order {
            let extension = &extensions[*index];
            if let CheckpointParticipation::Participant(participant) =
                extension.checkpoint_participation()
            {
                let id = extension.name().to_string();
                if !participant_id_is_valid(&id) {
                    return Err(CoreError::Config(format!(
                        "checkpoint participant ID '{id}' is not path-safe"
                    )));
                }
                participants.push(ParticipantBinding { id, participant });
            }
        }
        if let CheckpointParticipation::Participant(participant) = root_participation {
            participants.push(ParticipantBinding {
                id: ROOT_PARTICIPANT_ID.to_string(),
                participant,
            });
        }
        let mut participant_ids: Vec<String> =
            participants.iter().map(|binding| binding.id.clone()).collect();
        participant_ids.sort();
        let source_extensions = order
            .iter()
            .map(|index| {
                let extension = &extensions[*index];
                (extension.name().to_string(), Arc::downgrade(extension))
            })
            .collect();
        let root = Scope::new_root(initial_config);
        root.register_service(Arc::new(SourcePass::new(source_extensions)))?;
        Ok(Engine {
            root,
            extensions,
            order,
            participants,
            participant_ids,
            shutdown_timeout,
            checkpoint_preparation_timeout,
            lifecycle: Mutex::new(LifecycleState::Created),
        })
    }
}
struct ParticipantBinding {
    id: String,
    participant: Arc<dyn CheckpointParticipant>,
}
fn validate_graph(extensions: &[Arc<dyn Extension>]) -> CoreResult<Vec<usize>> {
    let mut edges: Vec<HashSet<usize>> = vec![HashSet::new(); extensions.len()];
    for (index, extension) in extensions.iter().enumerate() {
        for dependency in extension.depends_on() {
            let prerequisite = position(extensions, dependency).ok_or_else(|| {
                CoreError::MissingDependency {
                    extension: extension.name().to_string(),
                    dependency: (*dependency).to_string(),
                }
            })?;
            edges[prerequisite].insert(index);
        }
        for hint in extension.after() {
            if let Some(prerequisite) = position(extensions, hint) {
                edges[prerequisite].insert(index);
            }
        }
    }
    topological_order(extensions, &edges)
}
fn topological_order(extensions: &[Arc<dyn Extension>], edges: &[HashSet<usize>]) -> CoreResult<Vec<usize>> {
    let count = extensions.len();
    let mut indegree = vec![0usize; count];
    for targets in edges {
        for target in targets {
            indegree[*target] += 1;
        }
    }
    let mut ready: BinaryHeap<std::cmp::Reverse<usize>> = (0..count)
        .filter(|index| indegree[*index] == 0)
        .map(std::cmp::Reverse)
        .collect();
    let mut order = Vec::with_capacity(count);
    while let Some(std::cmp::Reverse(index)) = ready.pop() {
        order.push(index);
        for target in &edges[index] {
            indegree[*target] -= 1;
            if indegree[*target] == 0 {
                ready.push(std::cmp::Reverse(*target));
            }
        }
    }
    if order.len() == count {
        return Ok(order);
    }
    let cycle = (0..count)
        .filter(|index| indegree[*index] > 0)
        .map(|index| extensions[index].name().to_string())
        .collect();
    Err(CoreError::DependencyCycle(cycle))
}
/// Absorbs one finished run task; returns `false` when it signals fatal termination.
fn absorb_join_result(
    joined: Result<CoreResult<()>, JoinError>,
    first_error: &mut Option<CoreError>,
) -> bool {
    match joined {
        Ok(Ok(())) => true,
        Ok(Err(error)) => {
            first_error.get_or_insert(error);
            false
        }
        Err(join_error) if join_error.is_cancelled() => false,
        Err(join_error) => {
            first_error.get_or_insert(CoreError::External {
                extension: "<unknown>".to_string(),
                message: format!("extension run task terminated: {join_error}"),
            });
            false
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LifecycleState {
    Created,
    Initialized,
    Running,
    ShutDown,
}
impl LifecycleState {
    fn as_str(self) -> &'static str {
        match self {
            LifecycleState::Created => "Created",
            LifecycleState::Initialized => "Initialized",
            LifecycleState::Running => "Running",
            LifecycleState::ShutDown => "ShutDown",
        }
    }
    fn require(self, expected: LifecycleState) -> CoreResult<()> {
        if self == expected {
            return Ok(());
        }
        Err(CoreError::InvalidLifecycleState { expected: expected.as_str(), actual: self.as_str() })
    }
}
/// Two-phase microkernel engine owning the root scope and every extension (`CORE-API-02`).
pub struct Engine {
    root: Scope,
    extensions: Vec<Arc<dyn Extension>>,
    order: Vec<usize>,
    participants: Vec<ParticipantBinding>,
    participant_ids: Vec<String>,
    shutdown_timeout: Option<Duration>,
    checkpoint_preparation_timeout: Option<Duration>,
    lifecycle: Mutex<LifecycleState>,
}
impl Engine {
    pub fn root_scope(&self) -> Scope { self.root.clone() }

    fn clear_startup_source_inputs(&self) {
        if let Some(prepared) = self.root.service::<PreparedSources>() {
            prepared.inputs().clear_values();
        }
    }
    pub async fn run_lifecycle(&self) -> CoreResult<()> {
        self.init().await?;
        let run_result = self.run().await;
        let shutdown_result = self.shutdown().await;
        run_result.and(shutdown_result)
    }
    /// Phase 1: a topological `prepare_sources` pass, then topological init, one startup
    /// `HOOK_CONFIG_VALIDATE` pass, restart-registry freeze, then topological `post_init`.
    ///
    /// Any source preparation, init, validation, or post-init failure rolls initialized extensions
    /// back in reverse order, cancels the root token, and leaves the engine terminal `ShutDown`.
    /// startup validation leaves the config store unfrozen; `post_init` failure occurs after the
    /// freeze and still drives the normal reverse shutdown. Services, hooks, and subscriptions
    /// registered before the failure may remain visible in the cancelled root scope; external
    /// effects cannot be rolled back.
    pub async fn init(&self) -> CoreResult<()> {
        let mut state = self.lifecycle.lock().await;
        state.require(LifecycleState::Created)?;
        let mut initialized = Vec::with_capacity(self.order.len());
        match self.startup(&mut initialized).await {
            Ok(()) => {
                *state = LifecycleState::Initialized;
                Ok(())
            }
            Err(error) => {
                self.clear_startup_source_inputs();
                for index in initialized.iter().rev() {
                    if let Err(shutdown_error) = self.extensions[*index].shutdown(&self.root).await {
                        tracing::warn!(
                            extension = self.extensions[*index].name(),
                            %shutdown_error,
                            "extension shutdown failed during init rollback"
                        );
                    }
                }
                self.root.cancel();
                *state = LifecycleState::ShutDown;
                Err(error)
            }
        }
    }
    async fn startup(&self, initialized: &mut Vec<usize>) -> CoreResult<()> {
        let source_pass = self.root.require_service::<SourcePass>()?;
        let mut inputs = SourceInputs::default();
        for index in &self.order {
            let extension = &self.extensions[*index];
            if extension
                .prepare_source_inputs(&self.root, &mut inputs)
                .await
                .is_err()
            {
                return Err(inputs
                    .take_failure_error(extension.name())
                    .unwrap_or_else(|| {
                        CoreError::Config(format!(
                            "configuration source input preparation failed for owner '{}'; inspect this extension's source setup",
                            extension.name()
                        ))
                    }));
            }
            inputs.clear_failure();
        }
        let prepared_sources = source_pass.collect(&self.root, inputs).await?;
        self.root.register_service(Arc::new(prepared_sources))?;

        for index in &self.order {
            self.extensions[*index].init(&self.root).await?;
            initialized.push(*index);
        }

        self.clear_startup_source_inputs();
        let snapshot = self.root.config();
        let mut payload = ConfigValidationPayload {
            current: Arc::clone(&snapshot), candidate: snapshot,
            changed_sections: Vec::new(), rejection_reason: None,
        };
        match self.root.hooks().trigger(&HOOK_CONFIG_VALIDATE, &self.root, &mut payload).await? {
            HookOutcome::Continue => {}
            HookOutcome::ShortCircuit => {
                return Err(CoreError::ConfigReloadRejected {
                    reason: payload.rejection_reason.unwrap_or_else(|| {
                        "startup configuration validation was rejected".to_string()
                    }),
                });
            }
        }
        self.root.config_store().freeze_startup()?;
        for index in &self.order {
            self.extensions[*index].post_init(&self.root).await?;
            if let Some(error) = self.root.config_store().terminal_error() {
                return Err(error);
            }
        }
        self.restore().await
    }
    /// Mandatory backend lookup and all-or-nothing two-phase restore (`CORE-API-02`, `CORE-INV-09`).
    async fn restore(&self) -> CoreResult<()> {
        let backend = self.root.require_service::<dyn CheckpointBackend>()?;
        let Some(data) = backend.load_latest().await? else {
            return Ok(());
        };
        validate_checkpoint_data(&data, false)?;
        if !participant_set_matches(&data.participants, &self.participant_ids) {
            return Err(CoreError::Checkpoint(format!(
                "checkpoint participant set mismatch: expected {} declared participants, found {}",
                self.participant_ids.len(),
                data.participants.len()
            )));
        }
        let mut prepared = Vec::with_capacity(self.participants.len());
        for binding in &self.participants {
            let snapshot = data
                .participants
                .iter()
                .find(|snapshot| snapshot.participant_id == binding.id)
                .ok_or_else(|| {
                    CoreError::Checkpoint("declared checkpoint participant is missing".to_string())
                })?;
            prepared.push(
                binding
                    .participant
                    .prepare_restore(&self.root, snapshot.schema_version, &snapshot.payload)
                    .await?,
            );
        }
        for (binding, prepared) in self.participants.iter().zip(prepared) {
            binding.participant.apply_restore(&self.root, prepared).await?;
        }
        Ok(())
    }
    pub async fn run(&self) -> CoreResult<()> {
        {
            let mut state = self.lifecycle.lock().await;
            state.require(LifecycleState::Initialized)?;
            *state = LifecycleState::Running;
        }
        let run_result = self.supervise().await;
        let shutdown_result = self.cancel_and_shutdown().await;
        let terminal = self.root.config_store().terminal_error();
        if let (Err(_), Err(shutdown_error)) = (&run_result, &shutdown_result) {
            tracing::warn!(%shutdown_error, "shutdown after run failure also failed");
        }
        match shutdown_result {
            Err(shutdown_error) => Err(shutdown_error),
            Ok(()) => match (terminal, run_result) {
                (Some(error), _) => Err(error),
                (None, Err(error)) => Err(error),
                (None, Ok(())) => Ok(()),
            },
        }
    }
    async fn quiesce_all(&self) -> CoreResult<()> {
        for phase in [QuiescePhase::StopIngress, QuiescePhase::DrainProducers] {
            for index in self.order.iter().rev() {
                self.extensions[*index].quiesce(&self.root, phase).await?;
            }
        }
        for index in &self.order {
            self.extensions[*index]
                .quiesce(&self.root, QuiescePhase::DrainObservers)
                .await?;
        }
        Ok(())
    }
    async fn capture(&self) -> CoreResult<CheckpointData> {
        let mut participants = Vec::with_capacity(self.participants.len());
        for binding in &self.participants {
            let schema_version = binding.participant.schema_version();
            let payload = binding.participant.capture(&self.root).await?;
            participants.push(ParticipantSnapshot {
                participant_id: binding.id.clone(),
                schema_version,
                payload,
            });
        }
        participants.sort_by(|left, right| left.participant_id.cmp(&right.participant_id));
        Ok(CheckpointData {
            format_version: CHECKPOINT_FORMAT_VERSION,
            generation: 0,
            participants,
        })
    }
    fn preparation_timeout_error(&self) -> CoreError {
        CoreError::Timeout {
            operation: "checkpoint preparation".to_string(),
            timeout_ms: self
                .checkpoint_preparation_timeout
                .map_or(0, |timeout| timeout.as_millis() as u64),
        }
    }
    async fn prepare_checkpoint(&self) -> CoreResult<Box<dyn CheckpointStaging>> {
        let backend = self.root.require_service::<dyn CheckpointBackend>()?;
        let deadline = self
            .checkpoint_preparation_timeout
            .map(|timeout| Instant::now() + timeout);
        let prepare = async {
            self.quiesce_all().await?;
            let data = self.capture().await?;
            backend.stage(data, &self.participant_ids, deadline).await
        };
        let Some(deadline_at) = deadline else {
            return prepare.await;
        };
        match tokio::time::timeout_at(deadline_at, prepare).await {
            Ok(Ok(staging)) => {
                if Instant::now() >= deadline_at {
                    let _ = staging.abort().await;
                    return Err(self.preparation_timeout_error());
                }
                Ok(staging)
            }
            Ok(Err(error)) => Err(error),
            Err(_) => Err(self.preparation_timeout_error()),
        }
    }
    async fn prepare_and_commit(
        &self,
        tasks: &mut JoinSet<CoreResult<()>>,
        first_error: &mut Option<CoreError>,
    ) {
        let mut preparation = Box::pin(self.prepare_checkpoint());
        let cancellation = self.root.cancellation().cancelled();
        tokio::pin!(cancellation);
        let staging = loop {
            let has_tasks = !tasks.is_empty();
            tokio::select! {
                biased;
                _ = &mut cancellation => return,
                joined = tasks.join_next(), if has_tasks => match joined {
                    None => {}
                    Some(joined) => {
                        if !absorb_join_result(joined, first_error) {
                            return;
                        }
                    }
                },
                staged = &mut preparation => match staged {
                    Ok(staging) => break staging,
                    Err(error) => {
                        first_error.get_or_insert(error);
                        return;
                    }
                },
            }
        };
        // Fatal/forced observations here happen before commit begins and abort staging;
        // `commit()` is then awaited with no timeout, select, or cancellation.
        while let Some(joined) = tasks.try_join_next() {
            if !absorb_join_result(joined, first_error) {
                let _ = staging.abort().await;
                return;
            }
        }
        if self.root.cancellation().is_cancelled() {
            let _ = staging.abort().await;
            return;
        }
        if let Err(error) = staging.commit().await {
            first_error.get_or_insert(error);
        }
    }
    async fn supervise(&self) -> CoreResult<()> {
        let mut tasks = JoinSet::new();
        for index in &self.order {
            let extension = Arc::clone(&self.extensions[*index]);
            let scope = self.root.clone();
            tasks.spawn(async move { extension.run(scope).await });
        }
        let mut first_error: Option<CoreError> = None;
        enum Trigger { Graceful, Fatal, Forced }
        let trigger = if tasks.is_empty() {
            // A composition with no run tasks exits Ok naturally and still checkpoints.
            Trigger::Graceful
        } else {
            let cancellation = self.root.cancellation().cancelled();
            tokio::pin!(cancellation);
            let shutdown = self.root.shutdown_signal().cancelled();
            tokio::pin!(shutdown);
            loop {
                tokio::select! {
                    biased;
                    _ = &mut cancellation => break Trigger::Forced,
                    joined = tasks.join_next() => match joined {
                        None => break Trigger::Graceful,
                        Some(joined) => {
                            if !absorb_join_result(joined, &mut first_error) {
                                break Trigger::Fatal;
                            }
                            if tasks.is_empty() {
                                break Trigger::Graceful;
                            }
                        }
                    },
                    _ = &mut shutdown => break Trigger::Graceful,
                }
            }
        };
        if matches!(trigger, Trigger::Graceful) {
            self.prepare_and_commit(&mut tasks, &mut first_error).await;
        }
        self.root.cancel();
        let drain = async {
            while let Some(joined) = tasks.join_next().await {
                absorb_join_result(joined, &mut first_error);
            }
        };
        let drained = match self.shutdown_timeout {
            Some(timeout) => tokio::time::timeout(timeout, drain).await.is_ok(),
            None => {
                drain.await;
                true
            }
        };
        if !drained {
            tasks.abort_all();
            while tasks.join_next().await.is_some() {}
        }
        first_error.map_or(Ok(()), Err)
    }
    pub async fn shutdown(&self) -> CoreResult<()> {
        self.cancel_and_shutdown().await?;
        match self.root.config_store().terminal_error() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
    async fn cancel_and_shutdown(&self) -> CoreResult<()> {
        self.root.cancel();
        let mut state = self.lifecycle.lock().await;
        if *state == LifecycleState::ShutDown {
            return Ok(());
        }
        let mut first_error = None;
        if *state != LifecycleState::Created {
            for index in self.order.iter().rev() {
                if let Err(error) = self.extensions[*index].shutdown(&self.root).await {
                    tracing::warn!(
                        extension = self.extensions[*index].name(),
                        %error,
                        "extension shutdown failed"
                    );
                    first_error.get_or_insert(error);
                }
            }
        }
        *state = LifecycleState::ShutDown;
        first_error.map_or(Ok(()), Err)
    }
}
