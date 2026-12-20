//! `CORE-ACC-11` / `CORE-ACC-12`: deterministic checkpoint participation, restore,
//! quiescence fencing, graceful/forced lifecycle, and in-memory backend regression tests.
//!
//! Every composition registers its backend explicitly and owns its log, scope tree, and
//! synchronization primitives. Ordering is observed through gates/notifications; no test
//! sleeps, touches the environment/CWD, or installs process-global state (CTR-INV-07).

use async_trait::async_trait;
use rcode_core::{
    CheckpointBackend, CheckpointData, CheckpointParticipant, CheckpointParticipation,
    CheckpointStaging, ConfigDocument, ConfigSourceAuthority, CoreError, CoreResult, DeliveryMode,
    Engine, EngineBuilder, EventReceiver, EventTopic, Extension, InMemoryCheckpointBackend,
    ParticipantSnapshot, PreparedRestore, QuiescePhase, Scope, ScopeFilter,
    CHECKPOINT_FORMAT_VERSION, ROOT_PARTICIPANT_ID,
};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{Mutex as AsyncMutex, Notify};
use tokio::time::Instant;

type Log = Arc<Mutex<Vec<String>>>;

fn log() -> Log {
    Arc::new(Mutex::new(Vec::new()))
}

fn record(log: &Log, entry: impl Into<String>) {
    log.lock().expect("test log poisoned").push(entry.into());
}

fn entries(log: &Log) -> Vec<String> {
    log.lock().expect("test log poisoned").clone()
}

fn prefixed(entries: &[String], prefix: &str) -> Vec<String> {
    entries
        .iter()
        .filter(|entry| entry.starts_with(prefix))
        .cloned()
        .collect()
}

fn index_of(entries: &[String], needle: &str) -> usize {
    entries
        .iter()
        .position(|entry| entry == needle)
        .unwrap_or_else(|| panic!("missing log entry {needle:?}: {entries:?}"))
}

fn payload_text(payload: &[u8]) -> String {
    String::from_utf8_lossy(payload).into_owned()
}

fn checkpoint_payload(data: &CheckpointData, participant_id: &str) -> String {
    let participant = data
        .participants
        .iter()
        .find(|participant| participant.participant_id == participant_id)
        .unwrap_or_else(|| {
            panic!("missing participant {participant_id:?} in {data:?}")
        });
    payload_text(&participant.payload)
}

fn staged_data(participants: Vec<ParticipantSnapshot>) -> CheckpointData {
    CheckpointData {
        format_version: CHECKPOINT_FORMAT_VERSION,
        generation: 0,
        participants,
    }
}

fn committed_data(participants: Vec<ParticipantSnapshot>) -> CheckpointData {
    CheckpointData {
        format_version: CHECKPOINT_FORMAT_VERSION,
        generation: 1,
        participants,
    }
}

fn snapshot(participant_id: &str, schema_version: u32, payload: &[u8]) -> ParticipantSnapshot {
    ParticipantSnapshot {
        participant_id: participant_id.to_string(),
        schema_version,
        payload: payload.to_vec(),
    }
}

fn base_builder() -> EngineBuilder {
    EngineBuilder::new().with_root_checkpoint_participation(CheckpointParticipation::Stateless)
}

fn attach_backend(engine: Engine, backend: Arc<dyn CheckpointBackend>) -> Engine {
    engine
        .root_scope()
        .register_service::<dyn CheckpointBackend>(backend)
        .expect("backend service must register exactly once");
    engine
}

fn config_with_seed() -> ConfigDocument {
    let mut document = ConfigDocument::new();
    document.insert("seed".to_string(), serde_json::json!("initial"));
    document
}

// ---------------------------------------------------------------------------------------
// Participants and extensions
// ---------------------------------------------------------------------------------------

struct RecordingParticipant {
    label: &'static str,
    schema_version: u32,
    capture_payload: Vec<u8>,
    prepared: String,
    log: Log,
    fail_prepare: bool,
    fail_apply: bool,
    capture_gate: Option<(Arc<Notify>, Arc<Notify>)>,
}

impl RecordingParticipant {
    fn new(label: &'static str, schema_version: u32, payload: &[u8], log: &Log) -> Self {
        Self {
            label,
            schema_version,
            capture_payload: payload.to_vec(),
            prepared: format!("prepared:{label}"),
            log: Arc::clone(log),
            fail_prepare: false,
            fail_apply: false,
            capture_gate: None,
        }
    }

    fn with_capture_gate(mut self, entered: &Arc<Notify>, release: &Arc<Notify>) -> Self {
        self.capture_gate = Some((Arc::clone(entered), Arc::clone(release)));
        self
    }

    fn failing_prepare(mut self) -> Self {
        self.fail_prepare = true;
        self
    }

    fn failing_apply(mut self) -> Self {
        self.fail_apply = true;
        self
    }
}

#[async_trait]
impl CheckpointParticipant for RecordingParticipant {
    fn schema_version(&self) -> u32 {
        self.schema_version
    }

    async fn capture(&self, scope: &Scope) -> CoreResult<Vec<u8>> {
        record(
            &self.log,
            format!(
                "capture:{}:work_cancelled={}",
                self.label,
                scope.cancellation().is_cancelled()
            ),
        );
        if let Some((entered, release)) = &self.capture_gate {
            entered.notify_one();
            release.notified().await;
            record(&self.log, format!("capture:{}:released", self.label));
        }
        Ok(self.capture_payload.clone())
    }

    async fn prepare_restore(
        &self,
        scope: &Scope,
        schema_version: u32,
        payload: &[u8],
    ) -> CoreResult<PreparedRestore> {
        record(
            &self.log,
            format!(
                "prepare:{}:schema={schema_version}:frozen={}:seed={}:payload={}",
                self.label,
                scope.config_store().is_startup_frozen(),
                scope.config().raw_section("seed").is_some(),
                payload_text(payload)
            ),
        );
        if self.fail_prepare {
            return Err(CoreError::External {
                extension: self.label.to_string(),
                message: "prepare failed".to_string(),
            });
        }
        Ok(Box::new(self.prepared.clone()))
    }

    async fn apply_restore(&self, _scope: &Scope, prepared: PreparedRestore) -> CoreResult<()> {
        let prepared = prepared.downcast::<String>().map_err(|_| {
            CoreError::Checkpoint("unexpected prepared restore type".to_string())
        })?;
        record(&self.log, format!("apply:{}:{}", self.label, prepared.as_str()));
        if *prepared != self.prepared {
            return Err(CoreError::External {
                extension: self.label.to_string(),
                message: "prepared value mismatch".to_string(),
            });
        }
        if self.fail_apply {
            return Err(CoreError::External {
                extension: self.label.to_string(),
                message: "apply failed".to_string(),
            });
        }
        Ok(())
    }
}

struct ParticipantExtension {
    name: &'static str,
    participant: Arc<RecordingParticipant>,
    required: &'static [&'static str],
}

impl ParticipantExtension {
    fn new(name: &'static str, participant: Arc<RecordingParticipant>) -> Self {
        Self {
            name,
            participant,
            required: &[],
        }
    }

    fn requires(mut self, required: &'static [&'static str]) -> Self {
        self.required = required;
        self
    }
}

#[async_trait]
impl Extension for ParticipantExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn depends_on(&self) -> &[&str] {
        self.required
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        let participant: Arc<dyn CheckpointParticipant> = self.participant.clone();
        CheckpointParticipation::Participant(participant)
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.participant.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct ExternalPreflightParticipant {
    label: &'static str,
    expected_external: usize,
    external: Arc<AtomicUsize>,
    mutate_after_prepare: Option<usize>,
    log: Log,
}

impl ExternalPreflightParticipant {
    fn new(
        label: &'static str,
        expected_external: usize,
        external: &Arc<AtomicUsize>,
        log: &Log,
    ) -> Self {
        Self {
            label,
            expected_external,
            external: Arc::clone(external),
            mutate_after_prepare: None,
            log: Arc::clone(log),
        }
    }

    fn mutating_after_prepare(mut self, value: usize) -> Self {
        self.mutate_after_prepare = Some(value);
        self
    }
}

#[async_trait]
impl CheckpointParticipant for ExternalPreflightParticipant {
    fn schema_version(&self) -> u32 {
        1
    }

    async fn capture(&self, _scope: &Scope) -> CoreResult<Vec<u8>> {
        record(&self.log, format!("external-capture:{}", self.label));
        Ok(format!("external:{}", self.label).into_bytes())
    }

    async fn prepare_restore(
        &self,
        _scope: &Scope,
        schema_version: u32,
        payload: &[u8],
    ) -> CoreResult<PreparedRestore> {
        let observed = self.external.load(Ordering::SeqCst);
        record(
            &self.log,
            format!(
                "external-prepare:{}:schema={schema_version}:expected={}:observed={observed}:payload={}",
                self.label,
                self.expected_external,
                payload_text(payload)
            ),
        );
        if observed != self.expected_external {
            return Err(CoreError::External {
                extension: self.label.to_string(),
                message: "external state mismatch".to_string(),
            });
        }
        if let Some(mutated) = self.mutate_after_prepare {
            self.external.store(mutated, Ordering::SeqCst);
            record(
                &self.log,
                format!("external-mutate:{}:{mutated}", self.label),
            );
        }
        Ok(Box::new(observed))
    }

    async fn apply_restore(&self, _scope: &Scope, prepared: PreparedRestore) -> CoreResult<()> {
        let prepared = prepared.downcast::<usize>().map_err(|_| {
            CoreError::Checkpoint("unexpected external preflight value".to_string())
        })?;
        let current = self.external.load(Ordering::SeqCst);
        record(
            &self.log,
            format!(
                "external-apply:{}:prepared={}:current={current}",
                self.label, *prepared
            ),
        );
        Ok(())
    }
}

struct ExternalParticipantExtension {
    participant: Arc<ExternalPreflightParticipant>,
    required: &'static [&'static str],
}

impl ExternalParticipantExtension {
    fn new(participant: Arc<ExternalPreflightParticipant>) -> Self {
        Self {
            participant,
            required: &[],
        }
    }

    fn requires(mut self, required: &'static [&'static str]) -> Self {
        self.required = required;
        self
    }
}

#[async_trait]
impl Extension for ExternalParticipantExtension {
    fn name(&self) -> &str {
        self.participant.label
    }

    fn depends_on(&self) -> &[&str] {
        self.required
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        let participant = self.participant.clone();
        let participant: Arc<dyn CheckpointParticipant> = participant;
        CheckpointParticipation::Participant(participant)
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(
            &self.participant.log,
            format!("shutdown:{}", self.participant.label),
        );
        Ok(())
    }
}

struct FenceExtension {
    name: &'static str,
    required: &'static [&'static str],
    log: Log,
}

impl FenceExtension {
    fn new(name: &'static str, log: &Log) -> Self {
        Self {
            name,
            required: &[],
            log: Arc::clone(log),
        }
    }

    fn requires(mut self, required: &'static [&'static str]) -> Self {
        self.required = required;
        self
    }
}

#[async_trait]
impl Extension for FenceExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn depends_on(&self) -> &[&str] {
        self.required
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn quiesce(&self, scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        record(
            &self.log,
            format!(
                "quiesce:{}:{phase:?}:work_cancelled={}",
                self.name,
                scope.cancellation().is_cancelled()
            ),
        );
        Ok(())
    }

    async fn run(&self, _scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct GatedQuiesceExtension {
    name: &'static str,
    log: Log,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl GatedQuiesceExtension {
    fn new(
        name: &'static str,
        log: &Log,
        entered: &Arc<Notify>,
        release: &Arc<Notify>,
    ) -> Self {
        Self {
            name,
            log: Arc::clone(log),
            entered: Arc::clone(entered),
            release: Arc::clone(release),
        }
    }
}

#[async_trait]
impl Extension for GatedQuiesceExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn quiesce(&self, _scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        record(
            &self.log,
            format!("quiesce-gate:{}:{phase:?}", self.name),
        );
        self.entered.notify_one();
        self.release.notified().await;
        record(
            &self.log,
            format!("quiesce-gate:{}:{phase:?}:released", self.name),
        );
        Ok(())
    }

    async fn run(&self, _scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SignalMode {
    WorkOnly,
    ShutdownThenWork,
}

struct SignalExtension {
    name: &'static str,
    log: Log,
    started: Arc<Notify>,
    mode: SignalMode,
}

impl SignalExtension {
    fn new(name: &'static str, log: &Log, started: &Arc<Notify>, mode: SignalMode) -> Self {
        Self {
            name,
            log: Arc::clone(log),
            started: Arc::clone(started),
            mode,
        }
    }
}

#[async_trait]
impl Extension for SignalExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        self.started.notify_one();
        if self.mode == SignalMode::ShutdownThenWork {
            scope.shutdown_signal().cancelled().await;
            record(
                &self.log,
                format!(
                    "run:{}:shutdown_intent:work_cancelled={}",
                    self.name,
                    scope.cancellation().is_cancelled()
                ),
            );
        }
        scope.cancellation().cancelled().await;
        record(&self.log, format!("run:{}:cancelled", self.name));
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct SelfShutdownExtension {
    name: &'static str,
    log: Log,
}

impl SelfShutdownExtension {
    fn new(name: &'static str, log: &Log) -> Self {
        Self {
            name,
            log: Arc::clone(log),
        }
    }
}

#[async_trait]
impl Extension for SelfShutdownExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        scope.request_shutdown();
        record(
            &self.log,
            format!(
                "run:{}:requested:work_cancelled={}:intent={}",
                self.name,
                scope.cancellation().is_cancelled(),
                scope.shutdown_signal().is_cancelled()
            ),
        );
        scope.cancellation().cancelled().await;
        record(&self.log, format!("run:{}:cancelled", self.name));
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum FailureMode {
    Error,
    Panic,
}

struct FailingRunExtension {
    name: &'static str,
    log: Log,
    mode: FailureMode,
}

impl FailingRunExtension {
    fn new(name: &'static str, log: &Log, mode: FailureMode) -> Self {
        Self {
            name,
            log: Arc::clone(log),
            mode,
        }
    }
}

#[async_trait]
impl Extension for FailingRunExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn run(&self, _scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        match self.mode {
            FailureMode::Error => Err(CoreError::External {
                extension: self.name.to_string(),
                message: "run failed".to_string(),
            }),
            FailureMode::Panic => panic!("run panic sentinel"),
        }
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct LateRunExtension {
    name: &'static str,
    log: Log,
    started: Arc<Notify>,
    release: Arc<Notify>,
    mode: FailureMode,
}

impl LateRunExtension {
    fn new(
        name: &'static str,
        log: &Log,
        started: &Arc<Notify>,
        release: &Arc<Notify>,
        mode: FailureMode,
    ) -> Self {
        Self {
            name,
            log: Arc::clone(log),
            started: Arc::clone(started),
            release: Arc::clone(release),
            mode,
        }
    }
}

#[async_trait]
impl Extension for LateRunExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn run(&self, _scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        self.started.notify_one();
        self.release.notified().await;
        match self.mode {
            FailureMode::Error => Err(CoreError::External {
                extension: self.name.to_string(),
                message: "run failed".to_string(),
            }),
            FailureMode::Panic => panic!("late run panic sentinel"),
        }
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct ObserverPanicExtension {
    name: &'static str,
    log: Log,
    authority: Arc<Mutex<Option<ConfigSourceAuthority>>>,
}

impl ObserverPanicExtension {
    fn new(name: &'static str, log: &Log) -> Self {
        Self {
            name,
            log: Arc::clone(log),
            authority: Arc::new(Mutex::new(None)),
        }
    }
}

#[async_trait]
impl Extension for ObserverPanicExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    fn bind_config_source(&self, authority: ConfigSourceAuthority) -> CoreResult<()> {
        *self.authority.lock().expect("authority slot poisoned") = Some(authority);
        Ok(())
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        scope
            .config_store()
            .register_observer("test.panicking_observer", |_previous, _effective| {
                panic!("observer sentinel")
            })?;
        Ok(())
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        record(&self.log, format!("run:{}", self.name));
        let mut desired = ConfigDocument::new();
        desired.insert("boom".to_string(), serde_json::json!(true));
        let authority = self
            .authority
            .lock()
            .expect("authority slot poisoned")
            .clone()
            .expect("source authority bound before run");
        let result = authority.propose_reload(&scope, desired).await;
        let outcome = match result {
            Err(CoreError::ConfigObserverPanicked { observer_id, version }) => {
                format!("panicked:{observer_id}:{version}")
            }
            Err(error) => format!("error:{error}"),
            Ok(_) => "reloaded".to_string(),
        };
        record(&self.log, format!("run:{}:reload:{outcome}", self.name));
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------
// Backends
// ---------------------------------------------------------------------------------------

#[derive(Clone, Copy, Default)]
struct BackendFlags {
    stage_gated: bool,
    commit_gated: bool,
    ignore_deadline: bool,
}

struct BackendState {
    log: Log,
    stage_entered: Notify,
    stage_release: Notify,
    commit_entered: Notify,
    commit_release: Notify,
    stage_gated: bool,
    commit_gated: bool,
    ignore_deadline: bool,
    stage_deadlines: Mutex<Vec<Option<Instant>>>,
    expected: Mutex<Option<Vec<String>>>,
    abort_calls: AtomicUsize,
    commit_calls: AtomicUsize,
    cancel_before_stage_return: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

struct GatedBackend {
    inner: Arc<InMemoryCheckpointBackend>,
    state: Arc<BackendState>,
}

impl GatedBackend {
    fn new(
        inner: &Arc<InMemoryCheckpointBackend>,
        log: &Log,
        flags: BackendFlags,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::clone(inner),
            state: Arc::new(BackendState {
                log: Arc::clone(log),
                stage_entered: Notify::new(),
                stage_release: Notify::new(),
                commit_entered: Notify::new(),
                commit_release: Notify::new(),
                stage_gated: flags.stage_gated,
                commit_gated: flags.commit_gated,
                ignore_deadline: flags.ignore_deadline,
                stage_deadlines: Mutex::new(Vec::new()),
                expected: Mutex::new(None),
                abort_calls: AtomicUsize::new(0),
                commit_calls: AtomicUsize::new(0),
                cancel_before_stage_return: Mutex::new(None),
            }),
        })
    }

    fn set_cancel_before_stage_return(&self, cancel: Arc<dyn Fn() + Send + Sync>) {
        *self
            .state
            .cancel_before_stage_return
            .lock()
            .expect("test backend poisoned") = Some(cancel);
    }

    fn stage_deadline(&self) -> Option<Instant> {
        self.state
            .stage_deadlines
            .lock()
            .expect("test backend poisoned")
            .last()
            .cloned()
            .flatten()
    }

    fn expected_participants(&self) -> Vec<String> {
        self.state
            .expected
            .lock()
            .expect("test backend poisoned")
            .clone()
            .expect("stage must be called")
    }

    fn abort_calls(&self) -> usize {
        self.state.abort_calls.load(Ordering::SeqCst)
    }

    fn commit_calls(&self) -> usize {
        self.state.commit_calls.load(Ordering::SeqCst)
    }
}

struct GatedStaging {
    inner: Option<Box<dyn CheckpointStaging>>,
    state: Arc<BackendState>,
}

#[async_trait]
impl CheckpointStaging for GatedStaging {
    async fn commit(mut self: Box<Self>) -> CoreResult<u64> {
        self.state.commit_calls.fetch_add(1, Ordering::SeqCst);
        record(&self.state.log, "commit");
        self.state.commit_entered.notify_one();
        if self.state.commit_gated {
            self.state.commit_release.notified().await;
        }
        let inner = self.inner.take().expect("staging handle already consumed");
        inner.commit().await
    }

    async fn abort(mut self: Box<Self>) -> CoreResult<()> {
        self.state.abort_calls.fetch_add(1, Ordering::SeqCst);
        record(&self.state.log, "abort");
        let inner = self.inner.take().expect("staging handle already consumed");
        inner.abort().await
    }
}

#[async_trait]
impl CheckpointBackend for GatedBackend {
    async fn load_latest(&self) -> CoreResult<Option<CheckpointData>> {
        self.inner.load_latest().await
    }

    async fn stage(
        &self,
        data: CheckpointData,
        expected_participants: &[String],
        deadline: Option<Instant>,
    ) -> CoreResult<Box<dyn CheckpointStaging>> {
        record(&self.state.log, "stage");
        self.state
            .stage_deadlines
            .lock()
            .expect("test backend poisoned")
            .push(deadline);
        *self.state.expected.lock().expect("test backend poisoned") =
            Some(expected_participants.to_vec());
        self.state.stage_entered.notify_one();
        if self.state.stage_gated {
            self.state.stage_release.notified().await;
        }
        let cancel = self
            .state
            .cancel_before_stage_return
            .lock()
            .expect("test backend poisoned")
            .clone();
        if let Some(cancel) = cancel {
            cancel();
        }
        let inner_deadline = if self.state.ignore_deadline { None } else { deadline };
        let inner = self.inner.stage(data, expected_participants, inner_deadline).await?;
        Ok(Box::new(GatedStaging {
            inner: Some(inner),
            state: Arc::clone(&self.state),
        }))
    }
}

enum ScriptedLatest {
    Data(CheckpointData),
    Failure,
}

struct ScriptedBackend {
    latest: ScriptedLatest,
}

#[async_trait]
impl CheckpointBackend for ScriptedBackend {
    async fn load_latest(&self) -> CoreResult<Option<CheckpointData>> {
        match &self.latest {
            ScriptedLatest::Data(data) => Ok(Some(data.clone())),
            ScriptedLatest::Failure => Err(CoreError::External {
                extension: "scripted_backend".to_string(),
                message: "load failed".to_string(),
            }),
        }
    }

    async fn stage(
        &self,
        _data: CheckpointData,
        _expected_participants: &[String],
        _deadline: Option<Instant>,
    ) -> CoreResult<Box<dyn CheckpointStaging>> {
        Err(CoreError::Checkpoint(
            "scripted backend does not stage".to_string(),
        ))
    }
}

struct CaptureSubscriber {
    events: Arc<Mutex<Vec<String>>>,
    next_span: AtomicU64,
}

impl tracing::Subscriber for CaptureSubscriber {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(self.next_span.fetch_add(1, Ordering::Relaxed))
    }

    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        let mut visitor = CaptureVisitor::default();
        event.record(&mut visitor);
        self.events
            .lock()
            .expect("trace capture poisoned")
            .push(visitor.output);
    }

    fn enter(&self, _span: &tracing::span::Id) {}

    fn exit(&self, _span: &tracing::span::Id) {}
}

#[derive(Default)]
struct CaptureVisitor {
    output: String,
}

impl tracing::field::Visit for CaptureVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write as _;
        let _ = write!(self.output, "{}={value:?} ", field.name());
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        use std::fmt::Write as _;
        let _ = write!(self.output, "{}={value} ", field.name());
    }
}

const DRAIN_TOPIC_NAME: &str = "checkpoint.test.drain";
const PRODUCER_AFTER: &[&str] = &["consumer"];

fn drain_topic() -> EventTopic<u32> {
    EventTopic::new(DRAIN_TOPIC_NAME, DeliveryMode::Reliable)
}

struct InternalGate {
    open: AtomicBool,
}

impl InternalGate {
    fn new() -> Self {
        Self {
            open: AtomicBool::new(true),
        }
    }

    fn is_open(&self) -> bool {
        self.open.load(Ordering::SeqCst)
    }

    fn close(&self) {
        self.open.store(false, Ordering::SeqCst);
    }

    fn try_admit(&self) -> bool {
        self.is_open()
    }
}

struct DrainParticipant {
    label: &'static str,
    derived: Arc<AtomicUsize>,
    last_payload: Arc<AtomicUsize>,
    log: Log,
}

impl DrainParticipant {
    fn new(
        label: &'static str,
        derived: &Arc<AtomicUsize>,
        last_payload: &Arc<AtomicUsize>,
        log: &Log,
    ) -> Self {
        Self {
            label,
            derived: Arc::clone(derived),
            last_payload: Arc::clone(last_payload),
            log: Arc::clone(log),
        }
    }
}

#[async_trait]
impl CheckpointParticipant for DrainParticipant {
    fn schema_version(&self) -> u32 {
        1
    }

    async fn capture(&self, _scope: &Scope) -> CoreResult<Vec<u8>> {
        let derived = self.derived.load(Ordering::SeqCst);
        let last = self.last_payload.load(Ordering::SeqCst);
        record(
            &self.log,
            format!("capture:{}:derived={derived}:last={last}", self.label),
        );
        Ok(format!("derived={derived};last={last}").into_bytes())
    }

    async fn prepare_restore(
        &self,
        _scope: &Scope,
        schema_version: u32,
        payload: &[u8],
    ) -> CoreResult<PreparedRestore> {
        record(
            &self.log,
            format!(
                "prepare:{}:schema={schema_version}:payload={}",
                self.label,
                payload_text(payload)
            ),
        );
        Ok(Box::new(payload_text(payload)))
    }

    async fn apply_restore(&self, _scope: &Scope, prepared: PreparedRestore) -> CoreResult<()> {
        let prepared = prepared.downcast::<String>().map_err(|_| {
            CoreError::Checkpoint("unexpected prepared drain state".to_string())
        })?;
        record(&self.log, format!("apply:{}:{}", self.label, prepared.as_str()));
        Ok(())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SealAction {
    NoSeal,
    PublishSelf,
    AwaitRootPublish,
}

struct DrainConsumerExtension {
    name: &'static str,
    log: Log,
    derived: Arc<AtomicUsize>,
    last_payload: Arc<AtomicUsize>,
    gate: Arc<InternalGate>,
    receiver: AsyncMutex<Option<EventReceiver<u32>>>,
    started: Arc<Notify>,
    expected_events: usize,
    seal_action: SealAction,
    post_seal_release: Arc<Notify>,
    post_seal_done: Arc<Notify>,
    participant: Arc<DrainParticipant>,
}

impl DrainConsumerExtension {
    fn new(
        name: &'static str,
        log: &Log,
        expected_events: usize,
        seal_action: SealAction,
    ) -> Self {
        let derived = Arc::new(AtomicUsize::new(0));
        let last_payload = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(InternalGate::new());
        let participant = Arc::new(DrainParticipant::new(
            name,
            &derived,
            &last_payload,
            log,
        ));
        Self {
            name,
            log: Arc::clone(log),
            derived,
            last_payload,
            gate,
            receiver: AsyncMutex::new(None),
            started: Arc::new(Notify::new()),
            expected_events,
            seal_action,
            post_seal_release: Arc::new(Notify::new()),
            post_seal_done: Arc::new(Notify::new()),
            participant,
        }
    }
}

#[async_trait]
impl Extension for DrainConsumerExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        let participant = self.participant.clone();
        let participant: Arc<dyn CheckpointParticipant> = participant;
        CheckpointParticipation::Participant(participant)
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        let receiver = scope
            .event_bus()
            .subscribe(&drain_topic(), ScopeFilter::All)?;
        *self.receiver.lock().await = Some(receiver);
        record(&self.log, format!("run:{}:subscribed", self.name));
        self.started.notify_one();
        scope.cancellation().cancelled().await;
        record(&self.log, format!("run:{}:cancelled", self.name));
        Ok(())
    }

    async fn quiesce(&self, scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        match phase {
            QuiescePhase::StopIngress => {
                record(&self.log, format!("quiesce:{}:StopIngress", self.name));
            }
            QuiescePhase::DrainProducers => {
                record(
                    &self.log,
                    format!(
                        "quiesce:{}:DrainProducers:gate-open={}",
                        self.name,
                        self.gate.is_open()
                    ),
                );
                record(
                    &self.log,
                    format!(
                        "quiesce:{}:DrainProducers:internal-admitted={}",
                        self.name,
                        self.gate.try_admit()
                    ),
                );
                // Await the known admitted publications; this is not a poll-until-quiet loop.
                for index in 0..self.expected_events {
                    let envelope = {
                        let mut receiver = self.receiver.lock().await;
                        receiver
                            .as_mut()
                            .expect("consumer receiver must be installed by run")
                            .recv()
                            .await
                            .expect("consumer receiver closed before expected drain event")
                    };
                    let payload = *envelope.payload;
                    self.derived.fetch_add(1, Ordering::SeqCst);
                    self.last_payload.store(payload as usize, Ordering::SeqCst);
                    record(
                        &self.log,
                        format!(
                            "quiesce:{}:DrainProducers:received:{index}:{payload}",
                            self.name
                        ),
                    );
                }
                record(
                    &self.log,
                    format!("quiesce:{}:DrainProducers:drained", self.name),
                );
            }
            QuiescePhase::DrainObservers => {
                self.gate.close();
                record(
                    &self.log,
                    format!("quiesce:{}:DrainObservers:sealed", self.name),
                );
                record(
                    &self.log,
                    format!(
                        "quiesce:{}:DrainObservers:internal-admitted={}",
                        self.name,
                        self.gate.try_admit()
                    ),
                );
                match self.seal_action {
                    SealAction::NoSeal => {
                        let _ = self.receiver.lock().await.take();
                        record(
                            &self.log,
                            format!("quiesce:{}:DrainObservers:fence-complete", self.name),
                        );
                    }
                    SealAction::PublishSelf => {
                        // Publish only after the final fence: the seal-to-fence race outcome
                        // is intentionally unpinned because the contract permits either.
                        let _ = self.receiver.lock().await.take();
                        record(
                            &self.log,
                            format!("quiesce:{}:DrainObservers:fence-complete", self.name),
                        );
                        let topic = drain_topic();
                        let published = scope
                            .event_bus()
                            .publish(&topic, scope, "consumer-post-fence", None, 99)
                            .await;
                        record(
                            &self.log,
                            format!(
                                "quiesce:{}:DrainObservers:post-fence-publish:{published:?}",
                                self.name
                            ),
                        );
                        let empty_topic = EventTopic::new(
                            "checkpoint.test.drain.unsubscribed",
                            DeliveryMode::Reliable,
                        );
                        let published = scope
                            .event_bus()
                            .publish(&empty_topic, scope, "consumer-zero-subscribers", None, 100)
                            .await;
                        record(
                            &self.log,
                            format!(
                                "quiesce:{}:DrainObservers:post-fence-zero-subscriber-publish:{published:?}",
                                self.name
                            ),
                        );
                    }
                    SealAction::AwaitRootPublish => {
                        let _ = self.receiver.lock().await.take();
                        record(
                            &self.log,
                            format!("quiesce:{}:DrainObservers:fence-complete", self.name),
                        );
                        self.post_seal_release.notify_one();
                        self.post_seal_done.notified().await;
                        record(
                            &self.log,
                            format!(
                                "quiesce:{}:DrainObservers:post-seal-root-publish-ack",
                                self.name
                            ),
                        );
                    }
                }
                record(
                    &self.log,
                    format!("quiesce:{}:DrainObservers:complete", self.name),
                );
            }
        }
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

struct DelayedProducerExtension {
    name: &'static str,
    log: Log,
    release: Arc<Notify>,
    run_ready: Arc<Notify>,
    publish_ready: Arc<Notify>,
    task: AsyncMutex<Option<tokio::task::JoinHandle<CoreResult<()>>>>,
}

impl DelayedProducerExtension {
    fn new(name: &'static str, log: &Log) -> Self {
        Self {
            name,
            log: Arc::clone(log),
            release: Arc::new(Notify::new()),
            run_ready: Arc::new(Notify::new()),
            publish_ready: Arc::new(Notify::new()),
            task: AsyncMutex::new(None),
        }
    }
}

#[async_trait]
impl Extension for DelayedProducerExtension {
    fn name(&self) -> &str {
        self.name
    }

    fn after(&self) -> &[&str] {
        PRODUCER_AFTER
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn run(&self, scope: Scope) -> CoreResult<()> {
        let scope_for_publish = scope.clone();
        let log = Arc::clone(&self.log);
        let release = Arc::clone(&self.release);
        let publish_ready = Arc::clone(&self.publish_ready);
        let task: tokio::task::JoinHandle<CoreResult<()>> = tokio::spawn(async move {
            let topic = drain_topic();
            let bus = scope_for_publish.event_bus().clone();
            let publish = bus.publish(&topic, &scope_for_publish, "producer", None, 7);
            tokio::pin!(publish);
            record(&log, "producer:publish-future-created");
            publish_ready.notify_one();
            release.notified().await;
            match publish.await {
                Ok(id) => {
                    record(&log, format!("producer:publish-ok:{id}"));
                    Ok(())
                }
                Err(error) => {
                    record(&log, format!("producer:publish-error:{error}"));
                    Err(error)
                }
            }
        });
        *self.task.lock().await = Some(task);
        self.run_ready.notify_one();
        scope.cancellation().cancelled().await;
        record(&self.log, format!("run:{}:cancelled", self.name));
        Ok(())
    }

    async fn quiesce(&self, _scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        match phase {
            QuiescePhase::StopIngress => {
                record(&self.log, format!("quiesce:{}:StopIngress", self.name));
            }
            QuiescePhase::DrainProducers => {
                record(
                    &self.log,
                    format!("quiesce:{}:DrainProducers:release", self.name),
                );
                self.release.notify_one();
                let task = self
                    .task
                    .lock()
                    .await
                    .take()
                    .expect("producer task must be installed by run");
                task.await.expect("producer publication task panicked")?;
                record(
                    &self.log,
                    format!("quiesce:{}:DrainProducers:joined", self.name),
                );
            }
            QuiescePhase::DrainObservers => {
                record(
                    &self.log,
                    format!("quiesce:{}:DrainObservers", self.name),
                );
            }
        }
        Ok(())
    }

    async fn shutdown(&self, _scope: &Scope) -> CoreResult<()> {
        record(&self.log, format!("shutdown:{}", self.name));
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------
// Builder, backend, and root declarations
// ---------------------------------------------------------------------------------------

#[test]
fn build_requires_root_participation_and_rejects_reserved_or_unsafe_participant_ids() {
    match EngineBuilder::new().build() {
        Err(CoreError::Config(message)) => {
            assert!(
                message.contains("root checkpoint participation"),
                "unexpected message: {message}"
            );
        }
        other => panic!("omitted root participation must fail with Config: {:?}", other.is_ok()),
    }

    let log = log();
    let reserved = base_builder()
        .register(FenceExtension::new(ROOT_PARTICIPANT_ID, &log))
        .unwrap()
        .build();
    assert!(
        matches!(reserved, Err(CoreError::Config(_))),
        "an extension named the reserved root participant ID must be rejected"
    );

    let participant = Arc::new(RecordingParticipant::new("bad/name", 1, b"state", &log));
    let unsafe_participant = base_builder()
        .register(ParticipantExtension::new("bad/name", participant))
        .unwrap()
        .build();
    assert!(
        matches!(unsafe_participant, Err(CoreError::Config(_))),
        "a Participant with a non-path-safe name must be rejected"
    );

    let stateless = base_builder()
        .register(FenceExtension::new("bad/name", &log))
        .unwrap()
        .build();
    assert!(
        stateless.is_ok(),
        "a Stateless extension with a non-path-safe name must be accepted"
    );
}

#[tokio::test]
async fn init_without_backend_fails_closed_and_never_opens_admission() {
    let log = log();
    let engine = base_builder()
        .register(FenceExtension::new("first", &log))
        .unwrap()
        .register(FenceExtension::new("second", &log).requires(&["first"]))
        .unwrap()
        .build()
        .unwrap();

    assert!(
        engine.root_scope().service::<dyn CheckpointBackend>().is_none(),
        "the builder must never auto-register a backend"
    );

    match engine.init().await {
        Err(CoreError::ServiceMissing(_)) => {}
        other => panic!("expected ServiceMissing, got {:?}", other.is_ok()),
    }
    assert_eq!(
        prefixed(&entries(&log), "shutdown:"),
        vec!["shutdown:second", "shutdown:first"],
        "init failure must run reverse shutdown for every initialized extension"
    );
    assert!(engine.root_scope().cancellation().is_cancelled());

    match engine.run().await {
        Err(CoreError::InvalidLifecycleState { expected, actual }) => {
            assert_eq!(expected, "Initialized");
            assert_eq!(actual, "ShutDown");
        }
        other => panic!("expected InvalidLifecycleState, got {:?}", other.is_ok()),
    }
    assert!(
        prefixed(&entries(&log), "run:").is_empty(),
        "admission must never open after a missing-backend startup failure"
    );
}

#[tokio::test]
async fn fresh_namespace_reaches_initialized_and_shutdown_without_run_never_commits() {
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let engine = attach_backend(base_builder().build().unwrap(), inner.clone());

    engine.init().await.unwrap();
    assert_eq!(inner.latest_generation(), None);
    assert!(inner.load_latest().await.unwrap().is_none());

    engine.shutdown().await.unwrap();
    assert_eq!(
        inner.latest_generation(),
        None,
        "Engine::shutdown without run must never commit a generation"
    );
    assert!(matches!(
        engine.run().await,
        Err(CoreError::InvalidLifecycleState { .. })
    ));
}

#[tokio::test]
async fn all_stateless_composition_commits_and_restores_an_empty_generation() {
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let first_log = log();
    let first = attach_backend(
        base_builder()
            .register(FenceExtension::new("solo", &first_log))
            .unwrap()
            .build()
            .unwrap(),
        inner.clone(),
    );

    first.run_lifecycle().await.unwrap();
    assert_eq!(prefixed(&entries(&first_log), "run:"), vec!["run:solo"]);
    assert_eq!(prefixed(&entries(&first_log), "shutdown:"), vec!["shutdown:solo"]);
    assert_eq!(inner.latest_generation(), Some(1));

    let data = inner.load_latest().await.unwrap().unwrap();
    assert_eq!(data.format_version, CHECKPOINT_FORMAT_VERSION);
    assert_eq!(data.generation, 1);
    assert!(data.participants.is_empty());

    let second_log = log();
    let second = attach_backend(
        base_builder()
            .register(FenceExtension::new("solo", &second_log))
            .unwrap()
            .build()
            .unwrap(),
        inner.clone(),
    );
    second.init().await.unwrap();
    assert_eq!(second.root_scope().config_store().current().version(), 1);
    second.shutdown().await.unwrap();
    assert_eq!(inner.latest_generation(), Some(1));
}

// ---------------------------------------------------------------------------------------
// Capture and restore
// ---------------------------------------------------------------------------------------

#[tokio::test]
async fn capture_stages_exactly_the_sorted_declared_participants_and_restores_them() {
    let capture_log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let backend = GatedBackend::new(&inner, &capture_log, BackendFlags::default());
    let zeta = Arc::new(RecordingParticipant::new(
        "zeta",
        7,
        b"zeta-payload",
        &capture_log,
    ));
    let alpha = Arc::new(RecordingParticipant::new(
        "alpha",
        3,
        b"alpha-payload",
        &capture_log,
    ));

    let first = attach_backend(
        base_builder()
            .register(ParticipantExtension::new("zeta", Arc::clone(&zeta)))
            .unwrap()
            .register(ParticipantExtension::new("alpha", Arc::clone(&alpha)))
            .unwrap()
            .build()
            .unwrap(),
        backend.clone(),
    );
    first.run_lifecycle().await.unwrap();

    assert_eq!(
        backend.expected_participants(),
        vec!["alpha", "zeta"],
        "stage must receive exactly the sorted declared participant set"
    );
    let data = inner.load_latest().await.unwrap().unwrap();
    assert_eq!(data.generation, 1);
    assert_eq!(
        data.participants
            .iter()
            .map(|snapshot| snapshot.participant_id.as_str())
            .collect::<Vec<_>>(),
        vec!["alpha", "zeta"]
    );
    assert_eq!(data.participants[0].schema_version, 3);
    assert_eq!(data.participants[0].payload, b"alpha-payload".to_vec());
    assert_eq!(data.participants[1].schema_version, 7);
    assert_eq!(data.participants[1].payload, b"zeta-payload".to_vec());

    let restore_log = log();
    let restored_zeta = Arc::new(RecordingParticipant::new("zeta", 7, b"zeta-payload", &restore_log));
    let restored_alpha =
        Arc::new(RecordingParticipant::new("alpha", 3, b"alpha-payload", &restore_log));
    let second = attach_backend(
        base_builder()
            .register(ParticipantExtension::new("zeta", Arc::clone(&restored_zeta)))
            .unwrap()
            .register(ParticipantExtension::new("alpha", Arc::clone(&restored_alpha)))
            .unwrap()
            .build()
            .unwrap(),
        backend,
    );
    second.init().await.unwrap();

    let entries = entries(&restore_log);
    assert_eq!(
        prefixed(&entries, "prepare:"),
        vec![
            "prepare:zeta:schema=7:frozen=true:seed=false:payload=zeta-payload",
            "prepare:alpha:schema=3:frozen=true:seed=false:payload=alpha-payload",
        ]
    );
    assert_eq!(
        prefixed(&entries, "apply:"),
        vec!["apply:zeta:prepared:zeta", "apply:alpha:prepared:alpha"]
    );
    let last_prepare = entries
        .iter()
        .rposition(|entry| entry.starts_with("prepare:"))
        .unwrap();
    let first_apply = entries
        .iter()
        .position(|entry| entry.starts_with("apply:"))
        .unwrap();
    assert!(
        last_prepare < first_apply,
        "every prepare must complete before the first apply: {entries:?}"
    );
    second.shutdown().await.unwrap();
}

#[tokio::test]
async fn restore_prepares_all_participants_before_apply_with_exact_values() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    inner
        .stage(
            staged_data(vec![
                snapshot("alpha", 3, b"alpha-payload"),
                snapshot("beta", 5, b"beta-payload"),
            ]),
            &["alpha".to_string(), "beta".to_string()],
            None,
        )
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();

    let alpha = Arc::new(RecordingParticipant::new("alpha", 3, b"alpha-payload", &log));
    let beta = Arc::new(RecordingParticipant::new("beta", 5, b"beta-payload", &log));
    let engine = attach_backend(
        base_builder()
            .with_initial_config(config_with_seed())
            .register(
                ParticipantExtension::new("beta", Arc::clone(&beta)).requires(&["alpha"]),
            )
            .unwrap()
            .register(ParticipantExtension::new("alpha", Arc::clone(&alpha)))
            .unwrap()
            .build()
            .unwrap(),
        inner,
    );

    engine.init().await.unwrap();
    let entries = entries(&log);
    assert_eq!(
        prefixed(&entries, "prepare:"),
        vec![
            "prepare:alpha:schema=3:frozen=true:seed=true:payload=alpha-payload",
            "prepare:beta:schema=5:frozen=true:seed=true:payload=beta-payload",
        ],
        "prepare must run in declared order with the frozen effective configuration"
    );
    assert_eq!(
        prefixed(&entries, "apply:"),
        vec!["apply:alpha:prepared:alpha", "apply:beta:prepared:beta"],
        "each apply must receive the value produced by its own prepare"
    );
    let last_prepare = entries
        .iter()
        .rposition(|entry| entry.starts_with("prepare:"))
        .unwrap();
    let first_apply = entries
        .iter()
        .position(|entry| entry.starts_with("apply:"))
        .unwrap();
    assert!(last_prepare < first_apply);
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn restore_prepare_failure_blocks_every_apply_and_rolls_back() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    inner
        .stage(
            staged_data(vec![
                snapshot("alpha", 1, b"alpha-payload"),
                snapshot("beta", 1, b"beta-payload"),
            ]),
            &["alpha".to_string(), "beta".to_string()],
            None,
        )
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();

    let alpha = Arc::new(RecordingParticipant::new("alpha", 1, b"alpha-payload", &log));
    let beta = Arc::new(
        RecordingParticipant::new("beta", 1, b"beta-payload", &log).failing_prepare(),
    );
    let engine = attach_backend(
        base_builder()
            .register(ParticipantExtension::new("alpha", Arc::clone(&alpha)))
            .unwrap()
            .register(ParticipantExtension::new("beta", Arc::clone(&beta)))
            .unwrap()
            .build()
            .unwrap(),
        inner,
    );

    let error = engine.init().await.unwrap_err();
    match error {
        CoreError::External { extension, message } => {
            assert_eq!(extension, "beta");
            assert_eq!(message, "prepare failed");
        }
        other => panic!("expected prepare failure, got {other}"),
    }
    let entries = entries(&log);
    assert_eq!(
        prefixed(&entries, "prepare:"),
        vec![
            "prepare:alpha:schema=1:frozen=true:seed=false:payload=alpha-payload",
            "prepare:beta:schema=1:frozen=true:seed=false:payload=beta-payload",
        ]
    );
    assert!(
        prefixed(&entries, "apply:").is_empty(),
        "no apply may run after a prepare failure: {entries:?}"
    );
    assert_eq!(
        prefixed(&entries, "shutdown:"),
        vec!["shutdown:beta", "shutdown:alpha"],
        "restore failure must reverse-shutdown initialized extensions"
    );
    assert!(engine.root_scope().cancellation().is_cancelled());
    assert!(matches!(
        engine.run().await,
        Err(CoreError::InvalidLifecycleState { .. })
    ));
}

#[tokio::test]
async fn restore_external_preflight_mismatch_aborts_before_any_apply() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    inner
        .stage(
            staged_data(vec![
                snapshot("alpha", 1, b"alpha-payload"),
                snapshot("beta", 1, b"beta-payload"),
            ]),
            &["alpha".to_string(), "beta".to_string()],
            None,
        )
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();

    let external = Arc::new(AtomicUsize::new(3));
    let alpha = Arc::new(ExternalPreflightParticipant::new(
        "alpha", 3, &external, &log,
    ));
    let beta = Arc::new(ExternalPreflightParticipant::new(
        "beta", 7, &external, &log,
    ));
    let engine = attach_backend(
        base_builder()
            .register(ExternalParticipantExtension::new(Arc::clone(&alpha)))
            .unwrap()
            .register(
                ExternalParticipantExtension::new(Arc::clone(&beta)).requires(&["alpha"]),
            )
            .unwrap()
            .build()
            .unwrap(),
        inner,
    );

    match engine.init().await {
        Err(CoreError::External { extension, message }) => {
            assert_eq!(extension, "beta");
            assert_eq!(message, "external state mismatch");
        }
        other => panic!("expected external preflight mismatch, got {other:?}"),
    }
    let recorded = entries(&log);
    assert_eq!(
        prefixed(&recorded, "external-prepare:"),
        vec![
            "external-prepare:alpha:schema=1:expected=3:observed=3:payload=alpha-payload",
            "external-prepare:beta:schema=1:expected=7:observed=3:payload=beta-payload",
        ],
        "each participant must preflight its external predicate during prepare"
    );
    assert!(
        prefixed(&recorded, "external-apply:").is_empty(),
        "a prepare-time external mismatch must abort before any apply: {recorded:?}"
    );
    assert_eq!(
        prefixed(&recorded, "shutdown:"),
        vec!["shutdown:beta", "shutdown:alpha"]
    );
    assert!(engine.root_scope().cancellation().is_cancelled());
    assert!(matches!(
        engine.run().await,
        Err(CoreError::InvalidLifecycleState { .. })
    ));
    assert_eq!(external.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn restore_does_not_recheck_external_preflight_after_successful_prepare() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    inner
        .stage(
            staged_data(vec![
                snapshot("alpha", 1, b"alpha-payload"),
                snapshot("beta", 1, b"beta-payload"),
            ]),
            &["alpha".to_string(), "beta".to_string()],
            None,
        )
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();

    let external = Arc::new(AtomicUsize::new(3));
    let alpha = Arc::new(ExternalPreflightParticipant::new(
        "alpha", 3, &external, &log,
    ));
    let beta = Arc::new(
        ExternalPreflightParticipant::new("beta", 3, &external, &log)
            .mutating_after_prepare(9),
    );
    let engine = attach_backend(
        base_builder()
            .register(ExternalParticipantExtension::new(Arc::clone(&alpha)))
            .unwrap()
            .register(
                ExternalParticipantExtension::new(Arc::clone(&beta)).requires(&["alpha"]),
            )
            .unwrap()
            .build()
            .unwrap(),
        inner,
    );

    engine.init().await.unwrap();
    assert_eq!(external.load(Ordering::SeqCst), 9);
    let recorded = entries(&log);
    assert_eq!(
        prefixed(&recorded, "external-prepare:"),
        vec![
            "external-prepare:alpha:schema=1:expected=3:observed=3:payload=alpha-payload",
            "external-prepare:beta:schema=1:expected=3:observed=3:payload=beta-payload",
        ],
        "all participants prepare once against the pre-mutation external state"
    );
    assert_eq!(
        prefixed(&recorded, "external-mutate:"),
        vec!["external-mutate:beta:9"]
    );
    assert_eq!(
        prefixed(&recorded, "external-apply:"),
        vec![
            "external-apply:alpha:prepared=3:current=9",
            "external-apply:beta:prepared=3:current=9",
        ],
        "apply must use each prepare snapshot without rechecking external state"
    );
    assert!(
        index_of(
            &recorded,
            "external-prepare:alpha:schema=1:expected=3:observed=3:payload=alpha-payload"
        ) < index_of(
            &recorded,
            "external-mutate:beta:9"
        )
    );
    assert!(
        index_of(&recorded, "external-mutate:beta:9")
            < index_of(
                &recorded,
                "external-apply:alpha:prepared=3:current=9"
            )
    );
    engine.shutdown().await.unwrap();
}

#[tokio::test]
async fn restore_apply_failure_aborts_startup_terminally() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    inner
        .stage(
            staged_data(vec![
                snapshot("alpha", 1, b"alpha-payload"),
                snapshot("beta", 1, b"beta-payload"),
            ]),
            &["alpha".to_string(), "beta".to_string()],
            None,
        )
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();

    let alpha = Arc::new(
        RecordingParticipant::new("alpha", 1, b"alpha-payload", &log).failing_apply(),
    );
    let beta = Arc::new(RecordingParticipant::new("beta", 1, b"beta-payload", &log));
    let engine = attach_backend(
        base_builder()
            .register(ParticipantExtension::new("alpha", Arc::clone(&alpha)))
            .unwrap()
            .register(ParticipantExtension::new("beta", Arc::clone(&beta)))
            .unwrap()
            .build()
            .unwrap(),
        inner,
    );

    let error = engine.init().await.unwrap_err();
    match error {
        CoreError::External { extension, message } => {
            assert_eq!(extension, "alpha");
            assert_eq!(message, "apply failed");
        }
        other => panic!("expected apply failure, got {other}"),
    }
    let entries = entries(&log);
    assert_eq!(
        prefixed(&entries, "apply:"),
        vec!["apply:alpha:prepared:alpha"],
        "apply must stop at the first failure"
    );
    assert_eq!(
        prefixed(&entries, "shutdown:"),
        vec!["shutdown:beta", "shutdown:alpha"]
    );
    assert!(engine.root_scope().cancellation().is_cancelled());
    assert!(matches!(
        engine.run().await,
        Err(CoreError::InvalidLifecycleState { .. })
    ));
}

#[derive(Clone, Copy)]
enum RestoreCase {
    UnsupportedFormat,
    UnsortedParticipants,
    DuplicateParticipants,
    UnknownParticipant,
    MissingParticipant,
    BackendFailure,
}

#[tokio::test]
async fn restore_rejects_bad_generations_before_prepare_or_apply() {
    let cases = [
        RestoreCase::UnsupportedFormat,
        RestoreCase::UnsortedParticipants,
        RestoreCase::DuplicateParticipants,
        RestoreCase::UnknownParticipant,
        RestoreCase::MissingParticipant,
        RestoreCase::BackendFailure,
    ];
    for case in cases {
        let log = log();
        let latest = match case {
            RestoreCase::UnsupportedFormat => ScriptedLatest::Data(CheckpointData {
                format_version: CHECKPOINT_FORMAT_VERSION + 1,
                generation: 1,
                participants: Vec::new(),
            }),
            RestoreCase::UnsortedParticipants => ScriptedLatest::Data(committed_data(vec![
                snapshot("zeta", 1, b"zeta"),
                snapshot("alpha", 1, b"alpha"),
            ])),
            RestoreCase::DuplicateParticipants => ScriptedLatest::Data(committed_data(vec![
                snapshot("alpha", 1, b"alpha"),
                snapshot("alpha", 1, b"alpha"),
            ])),
            RestoreCase::UnknownParticipant => ScriptedLatest::Data(committed_data(vec![
                snapshot("alpha", 1, b"alpha"),
                snapshot("zeta", 1, b"zeta"),
            ])),
            RestoreCase::MissingParticipant => ScriptedLatest::Data(committed_data(Vec::new())),
            RestoreCase::BackendFailure => ScriptedLatest::Failure,
        };
        let backend: Arc<dyn CheckpointBackend> = Arc::new(ScriptedBackend { latest });
        let participant = Arc::new(RecordingParticipant::new("alpha", 1, b"alpha", &log));
        let engine = attach_backend(
            base_builder()
                .register(ParticipantExtension::new("alpha", Arc::clone(&participant)))
                .unwrap()
                .build()
                .unwrap(),
            backend,
        );

        let error = engine.init().await.unwrap_err();
        let bad_backend = matches!(case, RestoreCase::BackendFailure);
        if bad_backend {
            assert!(
                matches!(&error, CoreError::External { extension, .. } if extension.as_str() == "scripted_backend"),
                "backend load failure must propagate: {error}"
            );
        } else {
            assert!(
                matches!(&error, CoreError::Checkpoint(_)),
                "invalid generation must fail closed with Checkpoint: {error}"
            );
        }

        let recorded = entries(&log);
        assert!(
            prefixed(&recorded, "prepare:").is_empty(),
            "restore validation must run before prepare: {recorded:?}"
        );
        assert!(
            prefixed(&recorded, "apply:").is_empty(),
            "restore validation must run before apply: {recorded:?}"
        );
        assert_eq!(prefixed(&recorded, "shutdown:"), vec!["shutdown:alpha"]);
        assert!(engine.root_scope().cancellation().is_cancelled());
        assert!(matches!(
            engine.run().await,
            Err(CoreError::InvalidLifecycleState { .. })
        ));
    }
}

#[tokio::test]
async fn checkpoint_debug_and_errors_never_expose_participant_payloads() {
    const SENTINEL: &str = "UNIQUE-PAYLOAD-SENTINEL";

    let payload = snapshot("alpha", 1, SENTINEL.as_bytes());
    assert!(
        !format!("{payload:?}").contains(SENTINEL),
        "ParticipantSnapshot Debug must not render payload bytes"
    );
    let data = committed_data(vec![payload, snapshot("zeta", 1, b"extra")]);
    assert!(
        !format!("{data:?}").contains(SENTINEL),
        "CheckpointData Debug must not render payload bytes"
    );

    let log = log();
    let backend: Arc<dyn CheckpointBackend> = Arc::new(ScriptedBackend {
        latest: ScriptedLatest::Data(data),
    });
    let participant = Arc::new(RecordingParticipant::new("alpha", 1, SENTINEL.as_bytes(), &log));
    let engine = attach_backend(
        base_builder()
            .register(ParticipantExtension::new("alpha", Arc::clone(&participant)))
            .unwrap()
            .build()
            .unwrap(),
        backend,
    );

    let error = engine.init().await.unwrap_err();
    let rendered = format!("{error}\n{error:?}");
    assert!(
        !rendered.contains(SENTINEL),
        "checkpoint errors must stay value-free: {rendered}"
    );
    assert!(matches!(&error, CoreError::Checkpoint(_)));
    assert!(prefixed(&entries(&log), "prepare:").is_empty());
}

#[tokio::test]
async fn checkpoint_tracing_never_exposes_participant_payloads() {
    const SENTINEL: &str = "TRACE-PAYLOAD-SENTINEL";

    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    inner
        .stage(
            staged_data(vec![snapshot("__root__", 1, SENTINEL.as_bytes())]),
            &[ROOT_PARTICIPANT_ID.to_string()],
            None,
        )
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    let participant = Arc::new(RecordingParticipant::new(
        "__root__",
        1,
        SENTINEL.as_bytes(),
        &log,
    ));
    let participant: Arc<dyn CheckpointParticipant> = participant;
    let engine = attach_backend(
        EngineBuilder::new()
            .with_root_checkpoint_participation(CheckpointParticipation::Participant(participant))
            .build()
            .unwrap(),
        inner,
    );

    // Thread-scoped dispatcher: no process-global subscriber is installed.
    let captured = Arc::new(Mutex::new(Vec::new()));
    let subscriber = CaptureSubscriber {
        events: Arc::clone(&captured),
        next_span: AtomicU64::new(1),
    };
    let guard = tracing::subscriber::set_default(subscriber);
    tracing::info!(target: "checkpoint_test", control = "VISIBLE-CONTROL-EVENT");

    engine.run_lifecycle().await.unwrap();
    drop(guard);

    let rendered = captured.lock().expect("trace capture poisoned").join("\n");
    assert!(
        rendered.contains("VISIBLE-CONTROL-EVENT"),
        "the test subscriber must capture tracing events: {rendered}"
    );
    assert!(
        !rendered.contains(SENTINEL),
        "checkpoint tracing must never render participant payloads: {rendered}"
    );
}

// ---------------------------------------------------------------------------------------
// In-memory backend mechanics
// ---------------------------------------------------------------------------------------

#[tokio::test]
async fn in_memory_backend_exposes_only_committed_generations_and_releases_dropped_staging() {
    let backend = InMemoryCheckpointBackend::new();
    assert_eq!(backend.latest_generation(), None);

    let mismatched = backend
        .stage(staged_data(Vec::new()), &["alpha".to_string()], None)
        .await;
    assert!(
        matches!(mismatched, Err(CoreError::Checkpoint(_))),
        "expected participant set must match exactly"
    );
    let unsorted_expected = backend
        .stage(
            staged_data(vec![
                snapshot("alpha", 1, b"alpha"),
                snapshot("zeta", 1, b"zeta"),
            ]),
            &["zeta".to_string(), "alpha".to_string()],
            None,
        )
        .await;
    assert!(
        matches!(unsorted_expected, Err(CoreError::Checkpoint(_))),
        "expected participant IDs must be sorted and unique"
    );

    let handle = backend
        .stage(staged_data(Vec::new()), &[], None)
        .await
        .unwrap();
    assert_eq!(
        backend.latest_generation(),
        None,
        "staging must not publish a generation"
    );
    assert!(
        backend.stage(staged_data(Vec::new()), &[], None).await.is_err(),
        "a second staging call must be rejected while a handle is live"
    );

    let expired = backend
        .stage(
            staged_data(Vec::new()),
            &[],
            Some(Instant::now() + Duration::ZERO),
        )
        .await;
    assert!(
        matches!(expired, Err(CoreError::Checkpoint(_))),
        "an already elapsed deadline must reject staging"
    );

    drop(handle);
    assert_eq!(backend.latest_generation(), None);
    let handle = backend
        .stage(staged_data(Vec::new()), &[], None)
        .await
        .unwrap();
    assert_eq!(handle.commit().await.unwrap(), 1);
    assert_eq!(backend.latest_generation(), Some(1));

    let dropped = backend
        .stage(staged_data(Vec::new()), &[], None)
        .await
        .unwrap();
    drop(dropped);
    assert_eq!(
        backend.latest_generation(),
        Some(1),
        "a dropped staging handle must publish nothing"
    );
}

// ---------------------------------------------------------------------------------------
// Graceful preparation, fences, and lifecycle triggers
// ---------------------------------------------------------------------------------------

#[tokio::test]
async fn quiesce_fences_capture_and_stage_follow_the_declared_order() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let backend = GatedBackend::new(&inner, &log, BackendFlags::default());
    let root_participant: Arc<dyn CheckpointParticipant> =
        Arc::new(RecordingParticipant::new("__root__", 1, b"root-payload", &log));
    let engine = EngineBuilder::new()
        .with_root_checkpoint_participation(CheckpointParticipation::Participant(root_participant))
        .register(FenceExtension::new("a", &log))
        .unwrap()
        .register(FenceExtension::new("b", &log).requires(&["a"]))
        .unwrap()
        .register(FenceExtension::new("c", &log).requires(&["b"]))
        .unwrap()
        .build()
        .unwrap();
    let engine = attach_backend(engine, backend.clone());

    engine.run_lifecycle().await.unwrap();

    let recorded = entries(&log);
    let fences: Vec<String> = recorded
        .iter()
        .filter(|entry| {
            entry.starts_with("quiesce:")
                || entry.starts_with("capture:")
                || entry.as_str() == "stage"
                || entry.as_str() == "commit"
                || entry.starts_with("shutdown:")
        })
        .cloned()
        .collect();
    assert_eq!(
        fences,
        vec![
            "quiesce:c:StopIngress:work_cancelled=false",
            "quiesce:b:StopIngress:work_cancelled=false",
            "quiesce:a:StopIngress:work_cancelled=false",
            "quiesce:c:DrainProducers:work_cancelled=false",
            "quiesce:b:DrainProducers:work_cancelled=false",
            "quiesce:a:DrainProducers:work_cancelled=false",
            "quiesce:a:DrainObservers:work_cancelled=false",
            "quiesce:b:DrainObservers:work_cancelled=false",
            "quiesce:c:DrainObservers:work_cancelled=false",
            "capture:__root__:work_cancelled=false",
            "stage",
            "commit",
            "shutdown:c",
            "shutdown:b",
            "shutdown:a",
        ]
    );
    assert_eq!(backend.expected_participants(), vec![ROOT_PARTICIPANT_ID]);
    assert_eq!(inner.latest_generation(), Some(1));
}

// CORE-ACC-12(j): a producer admitted before StopIngress publishes while its
// DrainProducers callback runs; the still-open consumer gate drains it exactly once.
#[tokio::test]
async fn drain_delivers_delayed_pre_admitted_publication_exactly_once() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let consumer = Arc::new(DrainConsumerExtension::new(
        "consumer",
        &log,
        1,
        SealAction::NoSeal,
    ));
    let consumer_started = Arc::clone(&consumer.started);
    let consumer_extension = Arc::clone(&consumer);
    let consumer_extension: Arc<dyn Extension> = consumer_extension;
    let producer = Arc::new(DelayedProducerExtension::new("producer", &log));
    let producer_run_ready = Arc::clone(&producer.run_ready);
    let producer_publish_ready = Arc::clone(&producer.publish_ready);
    let producer_extension = Arc::clone(&producer);
    let producer_extension: Arc<dyn Extension> = producer_extension;

    let engine = base_builder()
        .register_arc(consumer_extension)
        .unwrap()
        .register_arc(producer_extension)
        .unwrap()
        .build()
        .unwrap();
    let engine = attach_backend(engine, inner.clone());
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });

    consumer_started.notified().await;
    producer_run_ready.notified().await;
    producer_publish_ready.notified().await;
    root.request_shutdown();
    run.await.unwrap().unwrap();

    let recorded = entries(&log);
    assert_eq!(inner.latest_generation(), Some(1));
    let data = inner.load_latest().await.unwrap().unwrap();
    assert_eq!(checkpoint_payload(&data, "consumer"), "derived=1;last=7");
    let received = prefixed(
        &recorded,
        "quiesce:consumer:DrainProducers:received",
    );
    assert_eq!(received.len(), 1, "{recorded:?}");
    let publish_ok = prefixed(&recorded, "producer:publish-ok:");
    assert_eq!(publish_ok.len(), 1, "{recorded:?}");

    assert!(
        index_of(&recorded, "producer:publish-future-created")
            < index_of(&recorded, "quiesce:producer:StopIngress")
    );
    assert!(
        index_of(&recorded, "quiesce:producer:StopIngress")
            < index_of(&recorded, "quiesce:consumer:StopIngress")
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:StopIngress")
            < index_of(&recorded, "quiesce:producer:DrainProducers:release")
    );
    assert!(
        index_of(&recorded, "quiesce:producer:DrainProducers:release")
            < index_of(&recorded, &publish_ok[0])
    );
    assert!(
        index_of(&recorded, &publish_ok[0])
            < index_of(&recorded, "quiesce:producer:DrainProducers:joined")
    );
    assert!(
        index_of(&recorded, "quiesce:producer:DrainProducers:joined")
            < index_of(
                &recorded,
                "quiesce:consumer:DrainProducers:received:0:7"
            )
    );
    assert!(
        recorded.contains(
            &"quiesce:consumer:DrainProducers:gate-open=true".to_string()
        )
    );
    assert!(
        index_of(
            &recorded,
            "quiesce:consumer:DrainProducers:internal-admitted=true"
        ) < index_of(
            &recorded,
            "quiesce:consumer:DrainProducers:received:0:7"
        )
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:DrainProducers:drained")
            < index_of(&recorded, "quiesce:consumer:DrainObservers:sealed")
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:DrainObservers:complete")
            < index_of(&recorded, "capture:consumer:derived=1:last=7")
    );
}

// CORE-ACC-12(k): the DrainObservers seal closes internal admission; after the
// final fence, later publications remain Ok but are never drained or captured.
// The contract permits either routed or lost for a publication in the seal-to-fence
// race, so this test intentionally publishes only after the fence completes.
#[tokio::test]
async fn drain_observers_seal_refuses_late_internal_calls_and_publications() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let consumer = Arc::new(DrainConsumerExtension::new(
        "consumer",
        &log,
        0,
        SealAction::PublishSelf,
    ));
    let consumer_started = Arc::clone(&consumer.started);
    let consumer_extension = Arc::clone(&consumer);
    let consumer_extension: Arc<dyn Extension> = consumer_extension;

    let engine = base_builder()
        .register_arc(consumer_extension)
        .unwrap()
        .build()
        .unwrap();
    let engine = attach_backend(engine, inner.clone());
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });

    consumer_started.notified().await;
    root.request_shutdown();
    run.await.unwrap().unwrap();

    let recorded = entries(&log);
    assert_eq!(inner.latest_generation(), Some(1));
    let data = inner.load_latest().await.unwrap().unwrap();
    assert_eq!(checkpoint_payload(&data, "consumer"), "derived=0;last=0");
    assert!(prefixed(
        &recorded,
        "quiesce:consumer:DrainProducers:received"
    )
    .is_empty());
    assert!(
        recorded.contains(
            &"quiesce:consumer:DrainProducers:gate-open=true".to_string()
        )
    );
    assert!(
        index_of(
            &recorded,
            "quiesce:consumer:DrainProducers:internal-admitted=true"
        ) < index_of(
            &recorded,
            "quiesce:consumer:DrainProducers:drained"
        )
    );

    assert!(
        prefixed(
            &recorded,
            "quiesce:consumer:DrainObservers:post-seal-publish:",
        )
        .is_empty(),
        "the seal-to-fence race must not be pinned by a live-receiver publication: {recorded:?}"
    );
    let post_fence = prefixed(
        &recorded,
        "quiesce:consumer:DrainObservers:post-fence-publish:",
    );
    assert_eq!(post_fence.len(), 1, "{recorded:?}");
    assert!(post_fence[0].contains("Ok("), "{post_fence:?}");
    let post_fence_zero = prefixed(
        &recorded,
        "quiesce:consumer:DrainObservers:post-fence-zero-subscriber-publish:",
    );
    assert_eq!(post_fence_zero.len(), 1, "{recorded:?}");
    assert!(post_fence_zero[0].contains("Ok("), "{post_fence_zero:?}");

    assert!(
        index_of(&recorded, "quiesce:consumer:DrainObservers:sealed")
            < index_of(
                &recorded,
                "quiesce:consumer:DrainObservers:internal-admitted=false"
            )
    );
    assert!(
        index_of(
            &recorded,
            "quiesce:consumer:DrainObservers:internal-admitted=false"
        ) < index_of(&recorded, "quiesce:consumer:DrainObservers:fence-complete")
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:DrainObservers:fence-complete")
            < index_of(&recorded, &post_fence[0])
    );
    assert!(
        index_of(&recorded, &post_fence[0])
            < index_of(&recorded, &post_fence_zero[0])
    );
    assert!(
        index_of(&recorded, &post_fence_zero[0])
            < index_of(&recorded, "quiesce:consumer:DrainObservers:complete")
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:DrainObservers:complete")
            < index_of(&recorded, "capture:consumer:derived=0:last=0")
    );
}

// CORE-ACC-12(l): a root-owned publisher joined before request_shutdown is captured;
// the root is not an extension participant, and an event published only after the
// consumer's final fence neither reaches a drain nor changes captured derived state.
#[tokio::test]
async fn root_producer_pre_stop_publication_is_captured_and_post_seal_is_ignored() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let consumer = Arc::new(DrainConsumerExtension::new(
        "consumer",
        &log,
        1,
        SealAction::AwaitRootPublish,
    ));
    let consumer_started = Arc::clone(&consumer.started);
    let post_seal_release = Arc::clone(&consumer.post_seal_release);
    let post_seal_done = Arc::clone(&consumer.post_seal_done);
    let consumer_extension = Arc::clone(&consumer);
    let consumer_extension: Arc<dyn Extension> = consumer_extension;
    let root_participant = Arc::new(RecordingParticipant::new(
        "__root__",
        1,
        b"root-payload",
        &log,
    ));
    let root_participant: Arc<dyn CheckpointParticipant> = root_participant;

    let engine = EngineBuilder::new()
        .with_root_checkpoint_participation(CheckpointParticipation::Participant(root_participant))
        .register_arc(consumer_extension)
        .unwrap()
        .build()
        .unwrap();
    let engine = attach_backend(engine, inner.clone());
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });

    consumer_started.notified().await;

    let post_scope = root.clone();
    let post_bus = root.event_bus().clone();
    let post_log = Arc::clone(&log);
    let post_handle: tokio::task::JoinHandle<CoreResult<u64>> = tokio::spawn(async move {
        post_seal_release.notified().await;
        let topic = drain_topic();
        let published = post_bus
            .publish(&topic, &post_scope, "root-post-seal", None, 22)
            .await;
        record(
            &post_log,
            format!("root-post-seal-publish:{published:?}"),
        );
        post_seal_done.notify_one();
        published
    });

    let pre_scope = root.clone();
    let pre_bus = root.event_bus().clone();
    let pre_handle: tokio::task::JoinHandle<CoreResult<u64>> = tokio::spawn(async move {
        let topic = drain_topic();
        pre_bus
            .publish(&topic, &pre_scope, "root-pre-stop", None, 11)
            .await
    });
    let pre_id = pre_handle.await.unwrap().unwrap();
    record(&log, format!("root-pre-stop-publish:{pre_id}"));
    root.request_shutdown();
    run.await.unwrap().unwrap();
    let post_id = post_handle.await.unwrap().unwrap();

    let recorded = entries(&log);
    assert_eq!(inner.latest_generation(), Some(1));
    assert!(post_id > pre_id);
    let data = inner.load_latest().await.unwrap().unwrap();
    assert_eq!(checkpoint_payload(&data, "consumer"), "derived=1;last=11");
    assert_eq!(
        checkpoint_payload(&data, ROOT_PARTICIPANT_ID),
        "root-payload"
    );

    let received = prefixed(
        &recorded,
        "quiesce:consumer:DrainProducers:received",
    );
    assert_eq!(received.len(), 1, "{recorded:?}");
    assert_eq!(received[0], "quiesce:consumer:DrainProducers:received:0:11");
    let pre_publish = prefixed(&recorded, "root-pre-stop-publish:");
    assert_eq!(pre_publish.len(), 1, "{recorded:?}");
    let post_publish = prefixed(&recorded, "root-post-seal-publish:");
    assert_eq!(post_publish.len(), 1, "{recorded:?}");
    assert!(post_publish[0].contains("Ok("), "{post_publish:?}");

    assert!(
        index_of(&recorded, &pre_publish[0])
            < index_of(&recorded, "quiesce:consumer:StopIngress")
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:DrainProducers:drained")
            < index_of(&recorded, "quiesce:consumer:DrainObservers:sealed")
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:DrainObservers:sealed")
            < index_of(&recorded, "quiesce:consumer:DrainObservers:fence-complete")
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:DrainObservers:fence-complete")
            < index_of(&recorded, &post_publish[0])
    );
    assert!(
        index_of(&recorded, &post_publish[0])
            < index_of(
                &recorded,
                "quiesce:consumer:DrainObservers:post-seal-root-publish-ack"
            )
    );
    assert!(
        index_of(
            &recorded,
            "quiesce:consumer:DrainObservers:post-seal-root-publish-ack"
        ) < index_of(&recorded, "quiesce:consumer:DrainObservers:complete")
    );
    assert!(
        index_of(&recorded, "quiesce:consumer:DrainObservers:complete")
            < index_of(&recorded, "capture:consumer:derived=1:last=11")
    );
    assert!(
        index_of(&recorded, "capture:consumer:derived=1:last=11")
            < index_of(&recorded, "capture:__root__:work_cancelled=false")
    );
    assert!(
        prefixed(&recorded, "quiesce:")
            .iter()
            .all(|entry| entry.starts_with("quiesce:consumer")),
        "the root participant must not receive a quiesce callback: {recorded:?}"
    );
}

#[tokio::test]
async fn graceful_request_fires_only_intent_and_commit_sees_a_live_work_token() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let backend = GatedBackend::new(
        &inner,
        &log,
        BackendFlags {
            commit_gated: true,
            ..BackendFlags::default()
        },
    );
    let started = Arc::new(Notify::new());
    let engine = attach_backend(
        base_builder()
            .register(SignalExtension::new(
                "graceful",
                &log,
                &started,
                SignalMode::ShutdownThenWork,
            ))
            .unwrap()
            .build()
            .unwrap(),
        backend.clone(),
    );
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });

    started.notified().await;
    root.request_shutdown();
    assert!(root.shutdown_signal().is_cancelled());
    assert!(
        !root.cancellation().is_cancelled(),
        "a graceful request must not cancel in-flight work"
    );

    backend.state.commit_entered.notified().await;
    assert!(
        !root.cancellation().is_cancelled(),
        "the work token must stay live until the staged commit returns"
    );
    assert!(
        backend.stage_deadline().is_none(),
        "an absent preparation timeout must pass None to stage"
    );
    backend.state.commit_release.notify_one();

    run.await.unwrap().unwrap();
    assert_eq!(inner.latest_generation(), Some(1));
    assert_eq!(backend.commit_calls(), 1);
    assert_eq!(backend.abort_calls(), 0);

    let recorded = entries(&log);
    assert!(
        recorded.contains(&"run:graceful:shutdown_intent:work_cancelled=false".to_string()),
        "{recorded:?}"
    );
    let commit = recorded.iter().position(|entry| entry == "commit").unwrap();
    let cancelled = recorded
        .iter()
        .position(|entry| entry == "run:graceful:cancelled")
        .unwrap();
    assert!(commit < cancelled, "commit must complete before work cancellation");
}

#[tokio::test]
async fn forced_cancellation_before_preparation_skips_checkpointing() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let backend = GatedBackend::new(&inner, &log, BackendFlags::default());
    let started = Arc::new(Notify::new());
    let engine = attach_backend(
        base_builder()
            .register(SignalExtension::new(
                "forced",
                &log,
                &started,
                SignalMode::WorkOnly,
            ))
            .unwrap()
            .build()
            .unwrap(),
        backend.clone(),
    );
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });

    started.notified().await;
    root.request_forced_shutdown();
    run.await.unwrap().unwrap();

    assert!(root.cancellation().is_cancelled());
    assert!(!root.shutdown_signal().is_cancelled());
    assert_eq!(inner.latest_generation(), None);
    assert_eq!(backend.commit_calls(), 0);
    assert!(prefixed(&entries(&log), "stage").is_empty());
    assert!(entries(&log).contains(&"run:forced:cancelled".to_string()));
}

#[tokio::test]
async fn forced_cancellation_during_preparation_aborts_staging_without_publishing() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let started = Arc::new(Notify::new());
    let engine = base_builder()
        .register(SignalExtension::new(
            "signal",
            &log,
            &started,
            SignalMode::ShutdownThenWork,
        ))
        .unwrap()
        .build()
        .unwrap();
    let root = engine.root_scope();
    let backend = GatedBackend::new(&inner, &log, BackendFlags::default());
    let root_for_cancel = root.clone();
    backend.set_cancel_before_stage_return(Arc::new(move || {
        root_for_cancel.request_forced_shutdown();
    }));
    let engine = attach_backend(engine, backend.clone());
    engine.init().await.unwrap();
    let run = tokio::spawn(async move { engine.run().await });

    started.notified().await;
    root.request_shutdown();
    run.await.unwrap().unwrap();

    assert!(root.cancellation().is_cancelled());
    assert_eq!(
        backend.abort_calls(),
        1,
        "a staging handle completed as the forced cancellation was observed must be aborted"
    );
    assert_eq!(backend.commit_calls(), 0);
    assert_eq!(inner.latest_generation(), None);
    let recorded = entries(&log);
    assert!(recorded.contains(&"abort".to_string()), "{recorded:?}");
    assert!(!recorded.contains(&"commit".to_string()));
}

#[tokio::test]
async fn forced_cancellation_with_failed_run_task_propagates_the_error() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let backend = GatedBackend::new(&inner, &log, BackendFlags::default());
    let started = Arc::new(Notify::new());
    let failure_release = Arc::new(Notify::new());
    let engine = attach_backend(
        base_builder()
            .register(LateRunExtension::new(
                "late",
                &log,
                &started,
                &failure_release,
                FailureMode::Error,
            ))
            .unwrap()
            .with_shutdown_timeout(Duration::from_secs(5))
            .build()
            .unwrap(),
        backend.clone(),
    );
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });

    started.notified().await;
    root.request_forced_shutdown();
    assert!(root.cancellation().is_cancelled());
    assert!(!root.shutdown_signal().is_cancelled());
    failure_release.notify_one();

    match run.await.unwrap() {
        Err(CoreError::External { extension, message }) => {
            assert_eq!(extension, "late");
            assert_eq!(message, "run failed");
        }
        other => panic!("expected the failed run task to win over Ok, got {other:?}"),
    }
    assert_eq!(inner.latest_generation(), None);
    assert_eq!(backend.commit_calls(), 0);
    assert!(prefixed(&entries(&log), "stage").is_empty());
}

#[tokio::test]
async fn preparation_timeout_aborts_and_preserves_the_previous_generation() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    inner
        .stage(staged_data(Vec::new()), &[], None)
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    let backend = GatedBackend::new(
        &inner,
        &log,
        BackendFlags {
            ignore_deadline: true,
            ..BackendFlags::default()
        },
    );
    let engine = attach_backend(
        base_builder()
            .with_checkpoint_preparation_timeout(Duration::ZERO)
            .with_shutdown_timeout(Duration::from_secs(5))
            .register(SelfShutdownExtension::new("self", &log))
            .unwrap()
            .build()
            .unwrap(),
        backend.clone(),
    );
    engine.init().await.unwrap();

    let error = engine.run().await.unwrap_err();
    match error {
        CoreError::Timeout { operation, timeout_ms } => {
            assert_eq!(operation, "checkpoint preparation");
            assert_eq!(timeout_ms, 0);
        }
        other => panic!("expected checkpoint preparation timeout, got {other}"),
    }
    assert!(backend.stage_deadline().is_some());
    assert_eq!(
        backend.abort_calls(),
        1,
        "a staging handle returned as the deadline elapsed must be aborted"
    );
    assert_eq!(backend.commit_calls(), 0);
    assert_eq!(
        inner.latest_generation(),
        Some(1),
        "a failed preparation must preserve the previously committed generation"
    );
    let reclaimed = inner
        .stage(staged_data(Vec::new()), &[], None)
        .await
        .expect("aborting the timed-out staging handle must release the slot");
    reclaimed.abort().await.unwrap();

    let recorded = entries(&log);
    assert!(
        recorded.contains(&"run:self:requested:work_cancelled=false:intent=true".to_string()),
        "{recorded:?}"
    );
    assert!(
        recorded.contains(&"run:self:cancelled".to_string()),
        "ordinary run tasks must still be drained after a preparation timeout: {recorded:?}"
    );
}

#[tokio::test]
async fn preparation_timeout_aborts_gated_quiesce() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let backend = GatedBackend::new(&inner, &log, BackendFlags::default());
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let engine = attach_backend(
        base_builder()
            .with_checkpoint_preparation_timeout(Duration::ZERO)
            .with_shutdown_timeout(Duration::from_secs(5))
            .register(SelfShutdownExtension::new("self", &log))
            .unwrap()
            .register(GatedQuiesceExtension::new(
                "gate", &log, &entered, &release,
            ))
            .unwrap()
            .build()
            .unwrap(),
        backend.clone(),
    );
    engine.init().await.unwrap();

    let error = engine.run().await.unwrap_err();
    match error {
        CoreError::Timeout { operation, timeout_ms } => {
            assert_eq!(operation, "checkpoint preparation");
            assert_eq!(timeout_ms, 0);
        }
        other => panic!("expected checkpoint preparation timeout, got {other}"),
    }
    let recorded = entries(&log);
    assert!(
        recorded
            .iter()
            .any(|entry| entry == "quiesce-gate:gate:StopIngress"),
        "the preparation deadline must expire while quiesce is still gated: {recorded:?}"
    );
    assert!(prefixed(&recorded, "stage").is_empty());
    assert!(!recorded.contains(&"commit".to_string()));
    assert_eq!(inner.latest_generation(), None);
    assert_eq!(backend.commit_calls(), 0);
    assert_eq!(backend.abort_calls(), 0);
    assert!(recorded.contains(&"run:self:cancelled".to_string()));
}

#[tokio::test]
async fn preparation_timeout_aborts_gated_capture() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let backend = GatedBackend::new(&inner, &log, BackendFlags::default());
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let participant = Arc::new(
        RecordingParticipant::new("__root__", 1, b"capture-payload", &log)
            .with_capture_gate(&entered, &release),
    );
    let participant: Arc<dyn CheckpointParticipant> = participant;
    let engine = attach_backend(
        EngineBuilder::new()
            .with_root_checkpoint_participation(CheckpointParticipation::Participant(participant))
            .with_checkpoint_preparation_timeout(Duration::ZERO)
            .with_shutdown_timeout(Duration::from_secs(5))
            .register(SelfShutdownExtension::new("self", &log))
            .unwrap()
            .build()
            .unwrap(),
        backend.clone(),
    );
    engine.init().await.unwrap();

    let error = engine.run().await.unwrap_err();
    match error {
        CoreError::Timeout { operation, timeout_ms } => {
            assert_eq!(operation, "checkpoint preparation");
            assert_eq!(timeout_ms, 0);
        }
        other => panic!("expected checkpoint preparation timeout, got {other}"),
    }
    let recorded = entries(&log);
    assert!(
        recorded
            .iter()
            .any(|entry| entry == "capture:__root__:work_cancelled=false"),
        "the preparation deadline must expire while capture is still gated: {recorded:?}"
    );
    assert!(prefixed(&recorded, "stage").is_empty());
    assert!(!recorded.contains(&"commit".to_string()));
    assert_eq!(inner.latest_generation(), None);
    assert_eq!(backend.commit_calls(), 0);
    assert_eq!(backend.abort_calls(), 0);
    assert!(recorded.contains(&"run:self:cancelled".to_string()));
}

#[tokio::test]
async fn commit_once_started_is_not_cancelled_by_forced_shutdown() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let backend = GatedBackend::new(
        &inner,
        &log,
        BackendFlags {
            commit_gated: true,
            ..BackendFlags::default()
        },
    );
    let engine = attach_backend(base_builder().build().unwrap(), backend.clone());
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });

    root.request_shutdown();
    backend.state.commit_entered.notified().await;
    assert!(!root.cancellation().is_cancelled());
    root.request_forced_shutdown();
    backend.state.commit_release.notify_one();

    run.await.unwrap().unwrap();
    assert_eq!(
        inner.latest_generation(),
        Some(1),
        "the final commit must publish even if a forced cancellation is observed while it runs"
    );
    assert_eq!(backend.commit_calls(), 1);
    assert_eq!(backend.abort_calls(), 0);
}

#[tokio::test(start_paused = true)]
async fn commit_pending_beyond_preparation_deadline_still_publishes() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let backend = GatedBackend::new(
        &inner,
        &log,
        BackendFlags {
            commit_gated: true,
            // Isolate the engine's commit from the backend's own deadline check; the
            // virtual clock is advanced only after this backend has accepted staging.
            ignore_deadline: true,
            ..BackendFlags::default()
        },
    );
    let engine = attach_backend(
        base_builder()
            .with_checkpoint_preparation_timeout(Duration::from_secs(30))
            .build()
            .unwrap(),
        backend.clone(),
    );
    engine.init().await.unwrap();
    let run = tokio::spawn(async move { engine.run().await });

    backend.state.commit_entered.notified().await;
    assert!(backend.stage_deadline().is_some());
    assert_eq!(inner.latest_generation(), None);

    // Move the paused clock past the preparation deadline while commit is still pending.
    tokio::time::advance(Duration::from_secs(31)).await;
    tokio::task::yield_now().await;
    assert!(
        !run.is_finished(),
        "the final commit must not be wrapped in the preparation deadline"
    );
    assert_eq!(inner.latest_generation(), None);
    assert_eq!(backend.abort_calls(), 0);

    backend.state.commit_release.notify_one();
    run.await.unwrap().unwrap();
    assert_eq!(inner.latest_generation(), Some(1));
    assert_eq!(backend.commit_calls(), 1);
    assert_eq!(backend.abort_calls(), 0);
}

#[tokio::test]
async fn fatal_run_error_after_commit_begins_does_not_cancel_the_commit() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let backend = GatedBackend::new(
        &inner,
        &log,
        BackendFlags {
            commit_gated: true,
            ..BackendFlags::default()
        },
    );
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let engine = attach_backend(
        base_builder()
            .register(LateRunExtension::new(
                "late",
                &log,
                &started,
                &release,
                FailureMode::Error,
            ))
            .unwrap()
            .with_shutdown_timeout(Duration::from_secs(5))
            .build()
            .unwrap(),
        backend.clone(),
    );
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });

    started.notified().await;
    root.request_shutdown();
    backend.state.commit_entered.notified().await;
    release.notify_one();
    backend.state.commit_release.notify_one();

    match run.await.unwrap() {
        Err(CoreError::External { extension, message }) => {
            assert_eq!(extension, "late");
            assert_eq!(message, "run failed");
        }
        other => panic!("expected late run failure, got {other:?}"),
    }
    assert_eq!(
        inner.latest_generation(),
        Some(1),
        "a failure after commit begins must not roll back the committed generation"
    );
}

#[tokio::test]
async fn panicking_run_task_after_commit_begins_does_not_cancel_the_commit() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let backend = GatedBackend::new(
        &inner,
        &log,
        BackendFlags {
            commit_gated: true,
            ..BackendFlags::default()
        },
    );
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let engine = attach_backend(
        base_builder()
            .register(LateRunExtension::new(
                "late",
                &log,
                &started,
                &release,
                FailureMode::Panic,
            ))
            .unwrap()
            .with_shutdown_timeout(Duration::from_secs(5))
            .build()
            .unwrap(),
        backend.clone(),
    );
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });

    started.notified().await;
    root.request_shutdown();
    backend.state.commit_entered.notified().await;
    release.notify_one();
    backend.state.commit_release.notify_one();

    match run.await.unwrap() {
        Err(CoreError::External { extension, message }) => {
            assert_eq!(extension, "<unknown>");
            assert!(message.contains("panic"), "unexpected message: {message}");
        }
        other => panic!("expected a propagated join error, got {other:?}"),
    }
    assert_eq!(
        inner.latest_generation(),
        Some(1),
        "a panic after commit begins must not cancel the committed generation"
    );
}

#[tokio::test]
async fn run_failure_during_stage_aborts_preparation_and_skips_commit() {
    for mode in [FailureMode::Error, FailureMode::Panic] {
        let log = log();
        let inner = Arc::new(InMemoryCheckpointBackend::new());
        let backend = GatedBackend::new(
            &inner,
            &log,
            BackendFlags {
                stage_gated: true,
                ..BackendFlags::default()
            },
        );
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let engine = attach_backend(
            base_builder()
                .register(LateRunExtension::new("late", &log, &started, &release, mode))
                .unwrap()
                .with_shutdown_timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            backend.clone(),
        );
        engine.init().await.unwrap();
        let root = engine.root_scope();
        let run = tokio::spawn(async move { engine.run().await });

        started.notified().await;
        root.request_shutdown();
        backend.state.stage_entered.notified().await;
        release.notify_one();

        match (mode, run.await.unwrap()) {
            (FailureMode::Error, Err(CoreError::External { extension, message })) => {
                assert_eq!(extension, "late");
                assert_eq!(message, "run failed");
            }
            (FailureMode::Panic, Err(CoreError::External { extension, message })) => {
                assert_eq!(extension, "<unknown>");
                assert!(message.contains("panic"), "unexpected message: {message}");
            }
            (_, other) => panic!("expected propagated run failure, got {other:?}"),
        }
        assert_eq!(inner.latest_generation(), None);
        assert_eq!(backend.commit_calls(), 0);
        assert_eq!(backend.abort_calls(), 0);
    }
}

#[tokio::test]
async fn run_failure_while_quiesce_gated_aborts_preparation() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let backend = GatedBackend::new(&inner, &log, BackendFlags::default());
    let started = Arc::new(Notify::new());
    let failure_release = Arc::new(Notify::new());
    let quiesce_entered = Arc::new(Notify::new());
    let quiesce_release = Arc::new(Notify::new());
    let engine = attach_backend(
        base_builder()
            .register(LateRunExtension::new(
                "late",
                &log,
                &started,
                &failure_release,
                FailureMode::Error,
            ))
            .unwrap()
            .register(GatedQuiesceExtension::new(
                "gate",
                &log,
                &quiesce_entered,
                &quiesce_release,
            ))
            .unwrap()
            .with_shutdown_timeout(Duration::from_secs(5))
            .build()
            .unwrap(),
        backend.clone(),
    );
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });

    started.notified().await;
    root.request_shutdown();
    quiesce_entered.notified().await;
    failure_release.notify_one();

    match run.await.unwrap() {
        Err(CoreError::External { extension, message }) => {
            assert_eq!(extension, "late");
            assert_eq!(message, "run failed");
        }
        other => panic!("expected quiesce-time run failure, got {other:?}"),
    }
    let recorded = entries(&log);
    assert!(
        recorded
            .iter()
            .any(|entry| entry == "quiesce-gate:gate:StopIngress"),
        "the run failure must be observed while quiesce is still gated: {recorded:?}"
    );
    assert!(prefixed(&recorded, "stage").is_empty());
    assert!(!recorded.contains(&"commit".to_string()));
    assert_eq!(inner.latest_generation(), None);
    assert_eq!(backend.commit_calls(), 0);
    assert_eq!(backend.abort_calls(), 0);
}

#[tokio::test]
async fn run_failure_while_capture_gated_aborts_preparation() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let backend = GatedBackend::new(&inner, &log, BackendFlags::default());
    let started = Arc::new(Notify::new());
    let failure_release = Arc::new(Notify::new());
    let capture_entered = Arc::new(Notify::new());
    let capture_release = Arc::new(Notify::new());
    let participant = Arc::new(
        RecordingParticipant::new("__root__", 1, b"capture-payload", &log)
            .with_capture_gate(&capture_entered, &capture_release),
    );
    let participant: Arc<dyn CheckpointParticipant> = participant;
    let engine = attach_backend(
        EngineBuilder::new()
            .with_root_checkpoint_participation(CheckpointParticipation::Participant(participant))
            .register(LateRunExtension::new(
                "late",
                &log,
                &started,
                &failure_release,
                FailureMode::Error,
            ))
            .unwrap()
            .with_shutdown_timeout(Duration::from_secs(5))
            .build()
            .unwrap(),
        backend.clone(),
    );
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let run = tokio::spawn(async move { engine.run().await });

    started.notified().await;
    root.request_shutdown();
    capture_entered.notified().await;
    failure_release.notify_one();

    match run.await.unwrap() {
        Err(CoreError::External { extension, message }) => {
            assert_eq!(extension, "late");
            assert_eq!(message, "run failed");
        }
        other => panic!("expected capture-time run failure, got {other:?}"),
    }
    let recorded = entries(&log);
    assert!(
        recorded
            .iter()
            .any(|entry| entry == "capture:__root__:work_cancelled=false"),
        "the run failure must be observed while capture is still gated: {recorded:?}"
    );
    assert!(prefixed(&recorded, "stage").is_empty());
    assert!(!recorded.contains(&"commit".to_string()));
    assert_eq!(inner.latest_generation(), None);
    assert_eq!(backend.commit_calls(), 0);
    assert_eq!(backend.abort_calls(), 0);
}

#[tokio::test]
async fn run_failure_before_preparation_skips_checkpointing() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let engine = attach_backend(
        base_builder()
            .register(FailingRunExtension::new("boom", &log, FailureMode::Error))
            .unwrap()
            .build()
            .unwrap(),
        inner.clone(),
    );
    engine.init().await.unwrap();

    match engine.run().await {
        Err(CoreError::External { extension, message }) => {
            assert_eq!(extension, "boom");
            assert_eq!(message, "run failed");
        }
        other => panic!("expected propagated run failure, got {other:?}"),
    }
    assert_eq!(inner.latest_generation(), None);
    assert_eq!(prefixed(&entries(&log), "shutdown:"), vec!["shutdown:boom"]);
}

#[tokio::test]
async fn run_panic_before_preparation_skips_checkpointing() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let engine = attach_backend(
        base_builder()
            .register(FailingRunExtension::new("boom", &log, FailureMode::Panic))
            .unwrap()
            .build()
            .unwrap(),
        inner.clone(),
    );
    engine.init().await.unwrap();

    match engine.run().await {
        Err(CoreError::External { extension, message }) => {
            assert_eq!(extension, "<unknown>");
            assert!(message.contains("panic"), "unexpected message: {message}");
        }
        other => panic!("expected a propagated join error, got {other:?}"),
    }
    assert_eq!(inner.latest_generation(), None);
    assert_eq!(prefixed(&entries(&log), "shutdown:"), vec!["shutdown:boom"]);
}

#[tokio::test]
async fn panicking_config_observer_force_cancels_work_and_skips_checkpointing() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let backend = GatedBackend::new(&inner, &log, BackendFlags::default());
    let engine = attach_backend(
        base_builder()
            .register(ObserverPanicExtension::new("observer", &log))
            .unwrap()
            .with_config_source_coordinator("observer")
            .build()
            .unwrap(),
        backend.clone(),
    );
    engine.init().await.unwrap();
    let root = engine.root_scope();

    match engine.run().await {
        Err(CoreError::ConfigObserverPanicked { observer_id, version }) => {
            assert_eq!(observer_id, "test.panicking_observer");
            assert_eq!(version, 2);
        }
        other => panic!("expected ConfigObserverPanicked, got {other:?}"),
    }
    assert!(root.cancellation().is_cancelled());
    assert!(
        !root.shutdown_signal().is_cancelled(),
        "an observer panic uses forced cancellation, never the shutdown-intent token"
    );
    assert_eq!(inner.latest_generation(), None);
    assert_eq!(backend.commit_calls(), 0);
    let recorded = entries(&log);
    assert!(
        recorded.contains(&"run:observer:reload:panicked:test.panicking_observer:2".to_string()),
        "{recorded:?}"
    );
    assert_eq!(prefixed(&recorded, "shutdown:"), vec!["shutdown:observer"]);
}

#[tokio::test]
async fn child_scope_cancel_does_not_fire_root_signals_or_skip_checkpointing() {
    let log = log();
    let inner = Arc::new(InMemoryCheckpointBackend::new());
    let engine = attach_backend(
        base_builder()
            .register(FenceExtension::new("solo", &log))
            .unwrap()
            .build()
            .unwrap(),
        inner.clone(),
    );
    engine.init().await.unwrap();
    let root = engine.root_scope();
    let child = root.fork();
    child.cancel();

    assert!(child.cancellation().is_cancelled());
    assert!(!root.cancellation().is_cancelled());
    assert!(!root.shutdown_signal().is_cancelled());

    engine.run().await.unwrap();
    assert_eq!(inner.latest_generation(), Some(1));
    assert!(root.cancellation().is_cancelled());
}
