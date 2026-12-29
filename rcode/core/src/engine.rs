//! Two-phase extension lifecycle: topological init/post-init, supervised concurrent run,
//! optional graceful drain, and reverse shutdown.
//! Spec: CORE-API-01, CORE-API-02, CORE-API-04, CORE-API-09, CORE-INV-02, CORE-INV-09, CTR-INV-02
use crate::config::{validate_config_candidate, ConfigDocument, ConfigSourceAuthority};
use crate::error::{CoreError, CoreResult};
use crate::scope::Scope;
use crate::sources::{PreparedSources, SourceContext, SourceInputs, SourcePass};
use async_trait::async_trait;
use std::collections::{BinaryHeap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::task::{JoinError, JoinSet};
use tokio::time::Instant;
/// Graceful-drain fence phases, driven by `Engine` in `CORE-API-02` order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuiescePhase {
    /// Stop accepting new external ingress (listeners, CLI input, timers, watchers) while
    /// already-admitted work keeps running. Returns promptly without waiting for producers;
    /// trusted in-process internal admission stays open.
    StopIngress,
    /// Drain all accepted in-flight producers (turns, workers, subagents) and the publication/call
    /// futures they own to a clean boundary without cancelling their scopes and without emitting
    /// destructive close events. Trusted internal admission remains open and newly admitted work
    /// is drained too; producer ordering/joining is trusted, not enforced. After those joins, the
    /// extension MAY perform its own graceful finalization/persistence within this callback.
    DrainProducers,
    /// Seal the extension's own remaining internal admission gates and final queue fence (without
    /// discarding already-queued work or events), then drain read-only observers until every
    /// receiver is empty, so derived state reflects every event actually delivered during producer
    /// drain; it MAY then persist that owner-local state within this callback. The seal runs after
    /// the complete global `DrainProducers` pass. A non-compliant publication racing the seal/fence
    /// may be routed or lost with no deterministic outcome; after the fence completes and the read
    /// loop is frozen, later publications are not routed.
    /// Events already dropped by a lossy observer subscription are irrecoverable, counted as lag,
    /// and never fabricated or replayed.
    DrainObservers,
}
#[async_trait]
pub trait Extension: Send + Sync {
    fn name(&self) -> &str;
    fn depends_on(&self) -> &[&str] { &[] }
    fn after(&self) -> &[&str] { &[] }
    async fn prepare_source_inputs(&self, _scope: &Scope, _inputs: &mut SourceInputs) -> CoreResult<()> { Ok(()) }
    async fn prepare_sources(&self, _ctx: &mut SourceContext<'_>) -> CoreResult<()> { Ok(()) }
    fn bind_config_source(&self, _authority: ConfigSourceAuthority) -> CoreResult<()> {
        Err(CoreError::Config(format!("extension '{}' does not accept a configuration source authority", self.name())))
    }
    async fn init(&self, scope: &Scope) -> CoreResult<()> { let _ = scope; Ok(()) }
    async fn post_init(&self, scope: &Scope) -> CoreResult<()> { let _ = scope; Ok(()) }
    /// Optional graceful-drain hook; never runs on forced teardown.
    async fn quiesce(&self, scope: &Scope, phase: QuiescePhase) -> CoreResult<()> { let _ = (scope, phase); Ok(()) }
    async fn run(&self, scope: Scope) -> CoreResult<()> { let _ = scope; Ok(()) }
    async fn shutdown(&self, scope: &Scope) -> CoreResult<()> { let _ = scope; Ok(()) }
}
fn position(extensions: &[Arc<dyn Extension>], name: &str) -> Option<usize> {
    extensions.iter().position(|extension| extension.name() == name)
}
#[derive(Default)]
pub struct ExtensionRegistry { extensions: Vec<Arc<dyn Extension>> }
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
pub struct EngineBuilder {
    registry: ExtensionRegistry, initial_config: ConfigDocument,
    shutdown_timeout: Option<Duration>, drain_timeout: Option<Duration>,
    config_source_coordinators: Vec<String>,
}
impl EngineBuilder {
    pub fn new() -> Self {
        Self {
            registry: ExtensionRegistry::new(), initial_config: ConfigDocument::new(),
            shutdown_timeout: None, drain_timeout: None, config_source_coordinators: Vec::new(),
        }
    }
    pub fn with_registry(mut self, registry: ExtensionRegistry) -> CoreResult<Self> {
        for extension in registry.extensions { self.registry.register(extension)?; }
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
    pub fn with_initial_config(mut self, config: ConfigDocument) -> Self { self.initial_config = config; self }
    /// Dedicated window bounding graceful drain (StopIngress + DrainProducers +
    /// DrainObservers and owner-local finalization inside them). Independent of
    /// `with_shutdown_timeout`, which keeps its ordinary post-cancellation run-task
    /// drain semantics. Absent = unbounded drain.
    pub fn with_drain_timeout(mut self, timeout: Duration) -> Self { self.drain_timeout = Some(timeout); self }
    /// Bounds only the ordinary post-cancellation drain of `run` tasks; it never bounds
    /// graceful drain. Absent = unbounded drain.
    pub fn with_shutdown_timeout(mut self, timeout: Duration) -> Self { self.shutdown_timeout = Some(timeout); self }
    pub fn with_config_source_coordinator(mut self, extension_name: impl Into<String>) -> Self {
        self.config_source_coordinators.push(extension_name.into()); self
    }
    pub fn build(self) -> CoreResult<Engine> {
        let EngineBuilder {
            registry, initial_config, shutdown_timeout, drain_timeout, config_source_coordinators,
        } = self;
        if config_source_coordinators.len() > 1 {
            return Err(CoreError::Config("config source coordinator may be selected only once".to_string()));
        }
        let extensions = registry.extensions;
        let order = topological_order(&extensions)?;
        let source_extensions = order.iter().map(|index| {
            let extension = &extensions[*index];
            (extension.name().to_string(), Arc::downgrade(extension))
        }).collect();
        let coordinator = config_source_coordinators.into_iter().next();
        let (root, authority) = Scope::new_root_with_config_source(initial_config);
        if let Some(name) = coordinator {
            let selected = extensions.iter().find(|extension| extension.name() == name)
                .ok_or_else(|| CoreError::ExtensionNotFound(name.clone()))?;
            selected.bind_config_source(authority)?;
        } else { drop(authority); }
        root.register_service(Arc::new(SourcePass::new(source_extensions)))?;
        Ok(Engine {
            root, extensions, order, shutdown_timeout, drain_timeout,
            lifecycle: Mutex::new(LifecycleState::Created),
        })
    }
}
fn topological_order(extensions: &[Arc<dyn Extension>]) -> CoreResult<Vec<usize>> {
    let mut edges: Vec<HashSet<usize>> = vec![HashSet::new(); extensions.len()];
    for (index, extension) in extensions.iter().enumerate() {
        for dependency in extension.depends_on() {
            let prerequisite = position(extensions, dependency).ok_or_else(|| CoreError::MissingDependency {
                extension: extension.name().to_string(), dependency: (*dependency).to_string(),
            })?;
            edges[prerequisite].insert(index);
        }
        for hint in extension.after() {
            if let Some(prerequisite) = position(extensions, hint) { edges[prerequisite].insert(index); }
        }
    }
    let count = extensions.len();
    let mut indegree = vec![0usize; count];
    for targets in &edges { for target in targets { indegree[*target] += 1; } }
    let mut ready: BinaryHeap<std::cmp::Reverse<usize>> = (0..count)
        .filter(|index| indegree[*index] == 0).map(std::cmp::Reverse).collect();
    let mut order = Vec::with_capacity(count);
    while let Some(std::cmp::Reverse(index)) = ready.pop() {
        order.push(index);
        for target in &edges[index] {
            indegree[*target] -= 1;
            if indegree[*target] == 0 { ready.push(std::cmp::Reverse(*target)); }
        }
    }
    if order.len() == count { return Ok(order); }
    let cycle = (0..count).filter(|index| indegree[*index] > 0)
        .map(|index| extensions[index].name().to_string()).collect();
    Err(CoreError::DependencyCycle(cycle))
}
fn absorb_join_result(joined: Result<CoreResult<()>, JoinError>, first_error: &mut Option<CoreError>) -> bool {
    match joined {
        Ok(Ok(())) => true,
        Ok(Err(error)) => { first_error.get_or_insert(error); false }
        Err(join_error) if join_error.is_cancelled() => true,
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
enum LifecycleState { Created, Initialized, Running, ShutDown }
impl LifecycleState {
    fn as_str(self) -> &'static str {
        match self {
            LifecycleState::Created => "Created", LifecycleState::Initialized => "Initialized",
            LifecycleState::Running => "Running", LifecycleState::ShutDown => "ShutDown",
        }
    }
    fn require(self, expected: LifecycleState) -> CoreResult<()> {
        if self == expected { return Ok(()); }
        Err(CoreError::InvalidLifecycleState { expected: expected.as_str(), actual: self.as_str() })
    }
}
pub struct Engine {
    root: Scope, extensions: Vec<Arc<dyn Extension>>, order: Vec<usize>,
    shutdown_timeout: Option<Duration>, drain_timeout: Option<Duration>,
    lifecycle: Mutex<LifecycleState>,
}
impl Engine {
    pub fn root_scope(&self) -> Scope { self.root.clone() }
    fn clear_startup_source_inputs(&self) {
        if let Some(prepared) = self.root.service::<PreparedSources>() { prepared.inputs().clear_values(); }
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
            Ok(()) => { *state = LifecycleState::Initialized; Ok(()) }
            Err(error) => {
                self.clear_startup_source_inputs();
                let _ = self.shutdown_extensions(&initialized).await;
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
            if extension.prepare_source_inputs(&self.root, &mut inputs).await.is_err() {
                return Err(inputs.take_failure_error(extension.name()).unwrap_or_else(|| CoreError::Config(format!(
                    "configuration source input preparation failed for owner '{}'; inspect this extension's source setup", extension.name()
                ))));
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
        if let Err(reason) = validate_config_candidate(&self.root, &snapshot, &snapshot).await {
            return Err(CoreError::ConfigReloadRejected { reason });
        }
        self.root.config_store().freeze_startup()?;
        for index in &self.order {
            self.extensions[*index].post_init(&self.root).await?;
            if let Some(error) = self.root.config_store().terminal_error() { return Err(error); }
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
            tracing::warn!(
                shutdown_error = %shutdown_error.diagnostic(),
                "shutdown after run failure also failed"
            );
        }
        shutdown_result?;
        terminal.map_or(run_result, Err)
    }
    async fn quiesce_all(&self) -> CoreResult<()> {
        for phase in [QuiescePhase::StopIngress, QuiescePhase::DrainProducers] {
            for index in self.order.iter().rev() {
                self.extensions[*index].quiesce(&self.root, phase).await?;
            }
        }
        for index in &self.order {
            self.extensions[*index].quiesce(&self.root, QuiescePhase::DrainObservers).await?;
        }
        Ok(())
    }
    fn drain_timeout_error(&self) -> CoreError {
        CoreError::Timeout {
            operation: "graceful drain".to_string(),
            timeout_ms: self.drain_timeout.map_or(0, |timeout| timeout.as_millis() as u64),
        }
    }
    async fn graceful_drain(&self, tasks: &mut JoinSet<CoreResult<()>>, first_error: &mut Option<CoreError>) {
        let deadline = self.drain_timeout.map(|timeout| Instant::now() + timeout);
        let drained = async {
            match deadline {
                Some(deadline) => tokio::time::timeout_at(deadline, self.quiesce_all())
                    .await
                    .unwrap_or_else(|_| Err(self.drain_timeout_error())),
                None => self.quiesce_all().await,
            }
        };
        tokio::pin!(drained);
        let cancellation = self.root.cancellation().cancelled();
        tokio::pin!(cancellation);
        loop {
            let has_tasks = !tasks.is_empty();
            tokio::select! {
                biased;
                _ = &mut cancellation => return,
                joined = tasks.join_next(), if has_tasks => match joined {
                    Some(joined) => if !absorb_join_result(joined, first_error) { return; },
                    None => {}
                },
                result = &mut drained => {
                    if let Err(error) = result { first_error.get_or_insert(error); }
                    return;
                }
            }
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
        let cancellation = self.root.cancellation().cancelled();
        tokio::pin!(cancellation);
        let shutdown = self.root.shutdown_signal().cancelled();
        tokio::pin!(shutdown);
        let trigger = if self.root.shutdown_signal().is_cancelled() {
            Trigger::Graceful
        } else {
            loop {
                tokio::select! {
                    biased;
                    _ = &mut cancellation => break Trigger::Forced,
                    joined = tasks.join_next() => match joined {
                        None => break Trigger::Graceful,
                        Some(joined) => {
                            if !absorb_join_result(joined, &mut first_error) { break Trigger::Fatal; }
                            if tasks.is_empty() { break Trigger::Graceful; }
                        }
                    },
                    _ = &mut shutdown => break Trigger::Graceful,
                }
            }
        };
        if matches!(trigger, Trigger::Graceful) {
            self.graceful_drain(&mut tasks, &mut first_error).await;
        }
        self.root.cancel();
        let drain = async {
            while let Some(joined) = tasks.join_next().await {
                absorb_join_result(joined, &mut first_error);
            }
        };
        if let Some(timeout) = self.shutdown_timeout {
            if tokio::time::timeout(timeout, drain).await.is_err() {
                tasks.abort_all();
                while tasks.join_next().await.is_some() {}
            }
        } else {
            drain.await;
        }
        first_error.map_or(Ok(()), Err)
    }
    pub async fn shutdown(&self) -> CoreResult<()> {
        self.cancel_and_shutdown().await?;
        self.root.config_store().terminal_error().map_or(Ok(()), Err)
    }
    async fn shutdown_extensions(&self, indices: &[usize]) -> Option<CoreError> {
        let mut first_error = None;
        for &index in indices.iter().rev() {
            if let Err(error) = self.extensions[index].shutdown(&self.root).await {
                tracing::warn!(
                    extension = self.extensions[index].name(),
                    error = %error.diagnostic(),
                    "extension shutdown failed"
                );
                first_error.get_or_insert(error);
            }
        }
        first_error
    }
    async fn cancel_and_shutdown(&self) -> CoreResult<()> {
        self.root.cancel();
        let mut state = self.lifecycle.lock().await;
        if *state == LifecycleState::ShutDown { return Ok(()); }
        let first_error = if *state != LifecycleState::Created {
            self.shutdown_extensions(&self.order).await
        } else {
            None
        };
        *state = LifecycleState::ShutDown;
        first_error.map_or(Ok(()), Err)
    }
}
