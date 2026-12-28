//! Focused acceptance tests for `rcode-frontend-cli` (`CLI-ACC-01..12`).
//!
//! CTR-INV-07: terminal I/O is injected as in-memory duplex/streams, scopes own all state,
//! temporary directories are unique, and async synchronization never sleeps.

use async_trait::async_trait;
use rcode_core::{
    BoxFuture, CheckpointBackend, CheckpointData, CheckpointParticipant,
    CheckpointParticipation, ConfigDiagnostic, ConfigDocument, ConfigPath, ConfigReloadOutcome,
    ConfigReloadStatus,
    ConfigSourceAuthority, CoreError, CoreResult, Engine, EngineBuilder, EventTopic, Extension,
    HookOutcome, InMemoryCheckpointBackend, InterruptSignalPayload, ParticipantSnapshot,
    QuiescePhase, Scope, ScopeFilter, CHECKPOINT_FORMAT_VERSION, HOOK_CONFIG_VALIDATE,
    HOOK_SIGNAL_INTERRUPT,
};
use rcode_frontend_cli::{
    create_extension, CliConfig, CliIo, FrontendCliExtension, ToolResultMode,
};
#[cfg(feature = "tui")]
use rcode_frontend_cli::TuiKeybindings;
use rcode_protocol::hooks;
use rcode_protocol::topics;
use rcode_protocol::{
    keys, operation_message_kinds, session_metadata_keys, ActivityStatus, AgentContextState,
    AgentId, CallerCommand, CallerCommandResult,
    CommandArgCardinality, CommandArgKind, CommandArgSpec, CommandAlternative,
    CommandCandidateSource, CommandCaller, CommandContext, CommandFeedback, CommandGrammar,
    CommandHistory, CommandInputPolicy, CommandInputSource, CommandInvocation, CommandOutput,
    CommandRegistry, CommandSpec, CommandTerminal, ContextMode, FrontendOutputDisplayEvent,
    FrontendOutputHookPayload, ModelFieldPatch, ModelSpec, OperationContext, OperationId,
    OperationIdIssuer, LlmErrorEvent, LlmEventStream, LlmProvider, LlmRequest, LlmResponse,
    LiveSessionStatus, ModelCatalogProducer, ModelCatalogSnapshot, ModelCatalogStatus,
    ModelCatalogUpdatedEvent, ProviderModelCatalog, ProviderModelInfo, ProviderRegistry,
    parse_command, SegmentedCandidate,

    OperationMessage, OperationResult, OperationReloader, OperationSource, ReloadTerminalStatus,
    SafeReloadFailure, SessionCloseOutcome, SessionClosedEvent, SessionController,
    SessionCreatedEvent, SessionDeleteOutcome, SessionDeleteStatus, SessionDeletedEvent,
    SessionId, SessionLease, SessionMeta, SessionMetadataUpdatedEvent, SessionModelPatch,
    SessionStore, SharedCommand, StatusBarUpdatedEvent, StoreDeleteOutcome,
    StoreModelPatchOutcome, SubagentSpawnedEvent, TokenUsage, ToolPresentation,
    ToolPresentationDetail, ToolPresentationMode, ToolPresentationPage, ToolPresentationStatus,
    ToolPreview, ToolPreviewKind, TurnCancelOutcome, TurnCompletedEvent, TurnCompletionStatus,
    TurnId, TurnStartedEvent, InjectionRequest, InjectionRole, InjectionTarget, PendingInjection,
    TurnInjectionUpdatedEvent, TurnInjectionStatus, UserInjectionCommittedEvent,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncWriteExt, BufReader, DuplexStream};
use tokio::sync::{mpsc, Notify};
use tokio::task::JoinHandle;
use uuid::{Uuid, Variant};

const PROMPT: &str = "rcode> ";
const WAIT: Duration = Duration::from_secs(5);
const NO_CONTROLLER_SESSION_CREATION_FAILURE: &str =
    "[you · cli] session creation failed: session controller unavailable";

// --- Injectable terminal streams ---

struct ChannelWriter {
    sender: mpsc::UnboundedSender<Vec<u8>>,
}

impl tokio::io::AsyncWrite for ChannelWriter {
    fn poll_write(
        self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        let _ = self.sender.send(bytes.to_vec());
        Poll::Ready(Ok(bytes.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

struct TerminalHarness {
    output: String,
    receiver: mpsc::UnboundedReceiver<Vec<u8>>,
    input: DuplexStream,
}

impl TerminalHarness {
    fn new() -> (CliIo, Self) {
        let (input_read, input) = tokio::io::duplex(16 * 1024);
        let (sender, receiver) = mpsc::unbounded_channel();
        let io = CliIo {
            input: Box::new(BufReader::new(input_read)),
            output: Box::new(ChannelWriter { sender }),
        };
        (io, Self { output: String::new(), receiver, input })
    }

    async fn send_line(&mut self, line: &str) {
        self.input
            .write_all(format!("{line}\n").as_bytes())
            .await
            .expect("input stream accepts writes");
        self.input.flush().await.expect("input stream flushes");
    }

    async fn wait_for(&mut self, needle: &str) {
        self.pump(needle, None).await;
    }

    async fn wait_for_occurrences(&mut self, needle: &str, count: usize) {
        self.pump(needle, Some(count)).await;
    }

    async fn pump(&mut self, needle: &str, occurrences: Option<usize>) {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            let ready = match occurrences {
                Some(count) => self.output.matches(needle).count() >= count,
                None => self.output.contains(needle),
            };
            if ready {
                return;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match tokio::time::timeout(remaining, self.receiver.recv()).await {
                Ok(Some(chunk)) => {
                    self.output
                        .push_str(&String::from_utf8_lossy(&chunk));
                }
                Ok(None) => panic!(
                    "terminal closed while waiting for {needle:?}; output:\n{}",
                    self.output
                ),
                Err(_) => panic!(
                    "timed out waiting for {needle:?}; output:\n{}",
                    self.output
                ),
            }
        }
    }

    fn occurrences(&self, needle: &str) -> usize {
        self.output.matches(needle).count()
    }

    /// Drains terminal output already written by the CLI without waiting for more.
    fn drain_available(&mut self) {
        while let Ok(chunk) = self.receiver.try_recv() {
            self.output.push_str(&String::from_utf8_lossy(&chunk));
        }
    }

    async fn drain(mut self) -> String {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match tokio::time::timeout(remaining, self.receiver.recv()).await {
                Ok(Some(chunk)) => self.output.push_str(&String::from_utf8_lossy(&chunk)),
                Ok(None) => break,
                Err(_) => panic!("timed out draining CLI output:\n{}", self.output),
            }
        }
        self.output
    }
}

// --- Mock services ---

fn test_operation(scope: &Scope) -> OperationContext {
    let issuer = scope.get_or_init_service(|| Arc::new(OperationIdIssuer::new()));
    OperationContext::new(issuer.issue().expect("operation ID issues"))
}

async fn complete_test_operation(
    scope: &Scope,
    operation: OperationContext,
    kind: &str,
    message_kind: Option<&'static str>,
    status: ActivityStatus,
    session_id: Option<SessionId>,
) -> CoreResult<()> {
    if let Some(permit) = operation.take_completion() {
        let summary = match kind {
            "session.create" if status == ActivityStatus::Failed => {
                Some("session creation failed".to_string())
            }
            "session.create" => Some(format!(
                "created session {}",
                session_id.as_ref().map_or("session", |id| id.0.as_str())
            )),
            "session.close" => Some("session closed".to_string()),
            "session.delete" if status == ActivityStatus::Partial => {
                Some("session closed, but stored data could not be deleted".to_string())
            }
            "session.delete" if status == ActivityStatus::NoOp => {
                Some("session was not found".to_string())
            }
            "session.delete" if status == ActivityStatus::Failed => {
                Some("session deletion failed".to_string())
            }
            "session.delete" => Some("session deleted".to_string()),
            "session.update_model" if status == ActivityStatus::Failed => {
                Some("model settings could not be updated".to_string())
            }
            "session.update_model" => Some("model settings updated".to_string()),
            "config.reload" if status == ActivityStatus::Partial => {
                Some("configuration reload partially applied".to_string())
            }
            "config.reload" if status == ActivityStatus::NoOp => {
                Some("configuration already current".to_string())
            }
            "config.reload" if status == ActivityStatus::Failed => {
                Some("configuration reload failed".to_string())
            }
            "config.reload" => Some("configuration reloaded".to_string()),
            "config.set" => Some("configuration value updated".to_string()),
            "config.unset" => Some("configuration override removed".to_string()),
            "config.save" => Some("configuration saved".to_string()),
            _ => None,
        };
        if let Some(summary) = summary {
            let message_kind =
                message_kind.expect("message-worthy test operations need an explicit kind");
            let (message, event) =
                permit.into_message_and_event(
                    kind.to_string(),
                    status,
                    session_id,
                    message_kind,
                    summary,
                );
            message.publish(scope).await?;
            scope
                .event_bus()
                .publish(
                    &topics::ACTIVITY_COMPLETED,
                    scope,
                    "frontend_cli_test",
                    None,
                    event,
                )
                .await?;
        } else {
            debug_assert!(message_kind.is_none());
            scope
                .event_bus()
                .publish(
                    &topics::ACTIVITY_COMPLETED,
                    scope,
                    "frontend_cli_test",
                    None,
                    permit.into_event(kind.to_string(), status, session_id),
                )
                .await?;
        }
    }
    Ok(())
}

fn apply_model_patch(
    metadata: &mut BTreeMap<String, String>,
    patch: SessionModelPatch,
) -> CoreResult<bool> {
    let mut changed = false;
    match patch.primary {
        ModelFieldPatch::Preserve => {}
        ModelFieldPatch::Clear => {
            changed |= metadata.remove(session_metadata_keys::MODEL).is_some();
        }
        ModelFieldPatch::Set(model) => {
            let matches = metadata
                .get(session_metadata_keys::MODEL)
                .is_some_and(|raw| {
                    ModelSpec::parse(raw).map_or(false, |current| current == model)
                });
            if !matches {
                metadata.insert(session_metadata_keys::MODEL.to_string(), model.to_string());
                changed = true;
            }
        }
        ModelFieldPatch::SetIfAbsent(model) => {
            if !metadata.contains_key(session_metadata_keys::MODEL) {
                metadata.insert(session_metadata_keys::MODEL.to_string(), model.to_string());
                changed = true;
            }
        }
    }
    match patch.fallbacks {
        ModelFieldPatch::Preserve => {}
        ModelFieldPatch::Clear => {
            changed |= metadata
                .remove(session_metadata_keys::MODEL_FALLBACKS)
                .is_some();
        }
        ModelFieldPatch::Set(fallbacks) => {
            let matches = metadata
                .get(session_metadata_keys::MODEL_FALLBACKS)
                .is_some_and(|raw| {
                    ModelSpec::parse_list(raw).map_or(false, |current| current == fallbacks)
                });
            if !matches {
                metadata.insert(
                    session_metadata_keys::MODEL_FALLBACKS.to_string(),
                    ModelSpec::format_list(&fallbacks),
                );
                changed = true;
            }
        }
        ModelFieldPatch::SetIfAbsent(fallbacks) => {
            if !metadata.contains_key(session_metadata_keys::MODEL_FALLBACKS) {
                metadata.insert(
                    session_metadata_keys::MODEL_FALLBACKS.to_string(),
                    ModelSpec::format_list(&fallbacks),
                );
                changed = true;
            }
        }
    }
    Ok(changed)
}

fn apply_metadata_patch(
    metadata: &mut BTreeMap<String, String>,
    patch: BTreeMap<String, Option<String>>,
) {
    for (key, value) in patch {
        match value {
            Some(value) => {
                metadata.insert(key, value);
            }
            None => {
                metadata.remove(&key);
            }
        }
    }
}

const DEFAULT_PRIMARY_MODEL: &str = "openai/gpt-4o-mini:default";

fn resolve_controller_model_patch(patch: SessionModelPatch) -> SessionModelPatch {
    SessionModelPatch {
        primary: match patch.primary {
            ModelFieldPatch::Clear => ModelFieldPatch::Set(
                ModelSpec::parse(DEFAULT_PRIMARY_MODEL).expect("default primary model spec parses"),
            ),
            other => other,
        },
        fallbacks: match patch.fallbacks {
            ModelFieldPatch::Clear => ModelFieldPatch::Set(Vec::new()),
            other => other,
        },
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct RetryCall {
    operation_id: OperationId,
    operation_source: OperationSource,
    session_id: SessionId,
    turn_id: TurnId,
    source_frontend: String,
}

struct LiveStatusControl {
    busy: AtomicBool,
    reads: AtomicUsize,
    read_notify: Notify,
}

impl LiveStatusControl {
    fn new() -> Self {
        Self {
            busy: AtomicBool::new(false),
            reads: AtomicUsize::new(0),
            read_notify: Notify::new(),
        }
    }

    fn set_busy(&self, busy: bool) {
        self.busy.store(busy, Ordering::SeqCst);
    }

    async fn wait_for_reads(&self, count: usize) {
        loop {
            let notified = self.read_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.reads.load(Ordering::SeqCst) >= count {
                return;
            }
            notified.await;
        }
    }
}

#[derive(Default)]
struct ControllerState {
    sessions: Vec<SessionMeta>,
    stored_sessions: Vec<SessionMeta>,
    tool_presentations: Vec<ToolPresentation>,
    attached: Vec<SessionId>,
    next_session: u64,
    created_operation_ids: Vec<OperationId>,
    created_directories: Vec<Option<PathBuf>>,
    created_roles: Vec<Option<String>>,
    cancelled: Vec<(SessionId, Option<TurnId>)>,
    closed: Vec<SessionId>,
    deleted_calls: Vec<(OperationId, SessionId)>,
    retried: Vec<RetryCall>,
    retry_failure: Option<String>,
    retry_gate: Option<(Arc<Notify>, Arc<Notify>)>,
    retry_reservation_gate: Option<(Arc<Notify>, Arc<Notify>)>,
    retry_require_reservation: bool,
    retry_complete_before_release: bool,
    retry_reserved: Option<(SessionId, TurnId)>,
    retry_cancelled: Option<TurnId>,
    retries_completed: usize,
    live_status: Option<Arc<LiveStatusControl>>,
    injection_targets: Vec<InjectionTarget>,
    pending_injections: Vec<PendingInjection>,
    injection_enqueues: Vec<(OperationSource, InjectionTarget, InjectionRequest)>,
    next_injection_id: u64,
}

struct MockController {
    scope: Scope,
    state: Mutex<ControllerState>,
}

impl MockController {
    fn new(scope: Scope) -> Self {
        Self {
            scope,
            state: Mutex::new(ControllerState::default()),
        }
    }

    fn add_stored_session(&self, meta: SessionMeta) {
        self.state
            .lock()
            .expect("controller lock")
            .stored_sessions
            .push(meta);
    }

    fn set_tool_presentations(&self, presentations: Vec<ToolPresentation>) {
        self.state.lock().expect("controller lock").tool_presentations = presentations;
    }

    fn attached_calls(&self) -> Vec<SessionId> {
        self.state.lock().expect("controller lock").attached.clone()
    }

    fn cancelled_calls(&self) -> Vec<(SessionId, Option<TurnId>)> {
        self.state.lock().expect("controller lock").cancelled.clone()
    }

    fn closed_calls(&self) -> Vec<SessionId> {
        self.state.lock().expect("controller lock").closed.clone()
    }

    fn created_operation_ids(&self) -> Vec<OperationId> {
        self.state
            .lock()
            .expect("controller lock")
            .created_operation_ids
            .clone()
    }
    fn created_directories(&self) -> Vec<Option<PathBuf>> {
        self.state
            .lock()
            .expect("controller lock")
            .created_directories
            .clone()
    }

    fn created_roles(&self) -> Vec<Option<String>> {
        self.state
            .lock()
            .expect("controller lock")
            .created_roles
            .clone()
    }

    fn deleted_calls(&self) -> Vec<(OperationId, SessionId)> {
        self.state
            .lock()
            .expect("controller lock")
            .deleted_calls
            .clone()
    }

    fn retry_calls(&self) -> Vec<RetryCall> {
        self.state.lock().expect("controller lock").retried.clone()
    }

    fn fail_retry(&self, message: &str) {
        self.state
            .lock()
            .expect("controller lock")
            .retry_failure = Some(message.to_string());
    }

    fn gate_retry(&self, entered: Arc<Notify>, release: Arc<Notify>) {
        self.state
            .lock()
            .expect("controller lock")
            .retry_gate = Some((entered, release));
    }

    fn gate_retry_reservation(&self, entered: Arc<Notify>, release: Arc<Notify>) {
        self.state
            .lock()
            .expect("controller lock")
            .retry_reservation_gate = Some((entered, release));
    }

    fn enable_retry_reservation(&self, complete_before_release: bool) {
        let mut state = self.state.lock().expect("controller lock");
        state.retry_require_reservation = true;
        state.retry_complete_before_release = complete_before_release;
        state.retry_reserved = None;
        state.retry_cancelled = None;
    }

    fn retry_completed_count(&self) -> usize {
        self.state.lock().expect("controller lock").retries_completed
    }

    fn enable_live_status(&self) -> Arc<LiveStatusControl> {
        let control = Arc::new(LiveStatusControl::new());
        self.state.lock().expect("controller lock").live_status = Some(Arc::clone(&control));
        control
    }

    fn set_injection_targets(&self, targets: Vec<InjectionTarget>) {
        self.state
            .lock()
            .expect("controller lock")
            .injection_targets = targets;
    }

    fn injection_enqueues(&self) -> Vec<(OperationSource, InjectionTarget, InjectionRequest)> {
        self.state
            .lock()
            .expect("controller lock")
            .injection_enqueues
            .clone()
    }
}

#[async_trait]
impl SessionController for MockController {
    async fn create_session(
        &self,
        operation: OperationContext,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
        directory: Option<PathBuf>,
        role: Option<String>,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        let operation_id = operation.operation_id().clone();
        let provided_directory = directory.clone();
        let directory = directory
            .unwrap_or_else(|| std::env::current_dir().expect("working directory exists"));
        let directory = directory.canonicalize().unwrap_or(directory);
        let meta = {
            let mut state = self.state.lock().expect("controller lock");
            state.next_session += 1;
            state.created_directories.push(provided_directory);
            state.created_roles.push(role.clone());
            let mut extra = serde_json::Map::new();
            if let Some(role) = role.as_deref() {
                extra.insert(
                    "session_settings_v1".to_string(),
                    serde_json::json!({
                        "agent_runtime.roles": {
                            "name": role,
                            "config": {}
                        }
                    }),
                );
            }
            let meta = SessionMeta {
                session_id: SessionId::new(format!("s-{}", state.next_session)),
                title,
                directory: Some(directory),
                created_at_ms: 1,
                tags,
                metadata,
                extra,
            };
            state.sessions.push(meta.clone());
            state.created_operation_ids.push(operation_id.clone());
            meta
        };

        if let Ok(store) = self.scope.require_service::<dyn SessionStore>() {
            store.create_session(meta.clone()).await?;
        }
        self.scope
            .event_bus()
            .publish(
                &topics::SESSION_CREATED,
                &self.scope,
                "frontend_cli_test",
                None,
                SessionCreatedEvent {
                    meta: meta.clone(),
                    scope_id: self.scope.id(),
                    operation_id: Some(operation_id.clone()),
                },
            )
            .await?;
        complete_test_operation(
            &self.scope,
            operation,
            "session.create",
            Some(operation_message_kinds::SESSION_CREATE),
            ActivityStatus::Succeeded,
            Some(meta.session_id.clone()),
        )
        .await?;
        Ok(OperationResult {
            operation_id,
            outcome: meta,
        })
    }

    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(self.state.lock().expect("controller lock").sessions.clone())
    }

    async fn list_stored_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(self
            .state
            .lock()
            .expect("controller lock")
            .stored_sessions
            .clone())
    }

    async fn attach_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        let operation_id = operation.operation_id().clone();
        let attached = {
            let mut state = self.state.lock().expect("controller lock");
            state.attached.push(session_id.clone());
            if let Some(meta) = state
                .sessions
                .iter()
                .find(|meta| &meta.session_id == session_id)
                .cloned()
            {
                Ok(meta)
            } else if let Some(index) = state
                .stored_sessions
                .iter()
                .position(|meta| &meta.session_id == session_id)
            {
                let meta = state.stored_sessions.remove(index);
                state.sessions.push(meta.clone());
                Ok(meta)
            } else {
                Err(CoreError::External {
                    extension: "frontend_cli_test".to_string(),
                    message: format!("session not found: {}", session_id.0),
                })
            }
        };
        match attached {
            Ok(meta) => {
                complete_test_operation(
                    &self.scope,
                    operation,
                    "session.attach",
                    None,
                    ActivityStatus::Succeeded,
                    Some(session_id.clone()),
                )
                .await?;
                Ok(OperationResult {
                    operation_id,
                    outcome: meta,
                })
            }
            Err(error) => {
                complete_test_operation(
                    &self.scope,
                    operation,
                    "session.attach",
                    None,
                    ActivityStatus::Failed,
                    Some(session_id.clone()),
                )
                .await?;
                Err(error)
            }
        }
    }

    async fn close_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        reason: String,
    ) -> CoreResult<OperationResult<SessionCloseOutcome>> {
        let operation_id = operation.operation_id().clone();
        let closed = {
            let mut state = self.state.lock().expect("controller lock");
            let previous_len = state.sessions.len();
            state.sessions.retain(|meta| &meta.session_id != session_id);
            let closed = state.sessions.len() != previous_len;
            if closed {
                state.closed.push(session_id.clone());
            }
            closed
        };
        if closed {
            self.scope
                .event_bus()
                .publish(
                    &topics::SESSION_CLOSED,
                    &self.scope,
                    "frontend_cli_test",
                    None,
                    SessionClosedEvent {
                        session_id: session_id.clone(),
                        reason,
                        operation_id: Some(operation_id.clone()),
                    },
                )
                .await?;
        }
        complete_test_operation(
            &self.scope,
            operation,
            "session.close",
            Some(operation_message_kinds::SESSION_CLOSE),
            if closed {
                ActivityStatus::Succeeded
            } else {
                ActivityStatus::NoOp
            },
            Some(session_id.clone()),
        )
        .await?;
        Ok(OperationResult {
            operation_id,
            outcome: SessionCloseOutcome { closed },
        })
    }

    async fn delete_session_confirmed(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionDeleteOutcome>> {
        let operation_id = operation.operation_id().clone();
        let was_live = {
            let mut state = self.state.lock().expect("controller lock");
            state
                .deleted_calls
                .push((operation_id.clone(), session_id.clone()));
            state
                .sessions
                .iter()
                .any(|meta| &meta.session_id == session_id)
        };
        if was_live {
            self.close_session(
                operation.nested(),
                session_id,
                "confirmed delete".to_string(),
            )
            .await?;
        }
        let store = self.scope.require_service::<dyn SessionStore>()?;
        let status = match store.delete_session(session_id).await? {
            StoreDeleteOutcome::Deleted => {
                self.scope
                    .event_bus()
                    .publish(
                        &topics::SESSION_DELETED,
                        &self.scope,
                        "frontend_cli_test",
                        None,
                        SessionDeletedEvent {
                            session_id: session_id.clone(),
                            operation_id: Some(operation_id.clone()),
                        },
                    )
                    .await?;
                SessionDeleteStatus::Deleted
            }
            StoreDeleteOutcome::NotFound if was_live => SessionDeleteStatus::ClosedButNotDeleted,
            StoreDeleteOutcome::NotFound => SessionDeleteStatus::NotFound,
        };
        complete_test_operation(
            &self.scope,
            operation,
            "session.delete",
            Some(operation_message_kinds::SESSION_DELETE),
            match status {
                SessionDeleteStatus::Deleted => ActivityStatus::Succeeded,
                SessionDeleteStatus::NotFound => ActivityStatus::NoOp,
                SessionDeleteStatus::ClosedButNotDeleted => ActivityStatus::Partial,
            },
            Some(session_id.clone()),
        )
        .await?;
        Ok(OperationResult {
            operation_id,
            outcome: SessionDeleteOutcome {
                session_id: session_id.clone(),
                status,
                was_live,
            },
        })
    }

    async fn update_session_metadata(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        let operation_id = operation.operation_id().clone();
        let store = self.scope.require_service::<dyn SessionStore>()?;
        let updated = store.update_session_metadata(session_id, metadata).await?;
        let changed = {
            let mut state = self.state.lock().expect("controller lock");
            if let Some(meta) = state
                .sessions
                .iter_mut()
                .find(|meta| &meta.session_id == session_id)
            {
                let changed = meta.metadata != updated.metadata;
                *meta = updated.clone();
                changed
            } else {
                true
            }
        };
        if changed {
            self.scope
                .event_bus()
                .publish(
                    &topics::SESSION_METADATA_UPDATED,
                    &self.scope,
                    "frontend_cli_test",
                    None,
                    SessionMetadataUpdatedEvent {
                        meta: updated.clone(),
                        operation_id: Some(operation_id.clone()),
                    },
                )
                .await?;
        }
        complete_test_operation(
            &self.scope,
            operation,
            "session.update_model",
            Some(operation_message_kinds::SESSION_MODEL_UPDATE),
            if changed {
                ActivityStatus::Succeeded
            } else {
                ActivityStatus::NoOp
            },
            Some(session_id.clone()),
        )
        .await?;
        Ok(OperationResult {
            operation_id,
            outcome: updated,
        })
    }

    async fn patch_session_model(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<OperationResult<StoreModelPatchOutcome>> {
        let operation_id = operation.operation_id().clone();
        let patch = resolve_controller_model_patch(patch);
        let patch_result = if let Some(store) = self.scope.service::<dyn SessionStore>() {
            let result = store.patch_session_model(session_id, patch).await;
            if let Ok(outcome) = &result {
                let mut state = self.state.lock().expect("controller lock");
                if let Some(meta) = state
                    .sessions
                    .iter_mut()
                    .find(|meta| &meta.session_id == session_id)
                {
                    *meta = outcome.meta.clone();
                }
            }
            result
        } else {
            let mut state = self.state.lock().expect("controller lock");
            match state
                .sessions
                .iter_mut()
                .find(|meta| &meta.session_id == session_id)
            {
                Some(meta) => apply_model_patch(&mut meta.metadata, patch).map(|changed| {
                    StoreModelPatchOutcome {
                        meta: meta.clone(),
                        changed,
                    }
                }),
                None => Err(CoreError::External {
                    extension: "frontend_cli_test".to_string(),
                    message: format!("session not found: {}", session_id.0),
                }),
            }
        };
        let outcome = match patch_result {
            Ok(outcome) => outcome,
            Err(error) => {
                let status = if matches!(&error, CoreError::Cancelled) {
                    ActivityStatus::Cancelled
                } else {
                    ActivityStatus::Failed
                };
                complete_test_operation(
                    &self.scope,
                    operation,
                    "session.update_model",
                    Some(operation_message_kinds::SESSION_MODEL_UPDATE),
                    status,
                    Some(session_id.clone()),
                )
                .await?;
                return Err(error);
            }
        };
        if outcome.changed {
            self.scope
                .event_bus()
                .publish(
                    &topics::SESSION_METADATA_UPDATED,
                    &self.scope,
                    "frontend_cli_test",
                    None,
                    SessionMetadataUpdatedEvent {
                        meta: outcome.meta.clone(),
                        operation_id: Some(operation_id.clone()),
                    },
                )
                .await?;
        }
        complete_test_operation(
            &self.scope,
            operation,
            "session.update_model",
            Some(operation_message_kinds::SESSION_MODEL_UPDATE),
            if outcome.changed {
                ActivityStatus::Succeeded
            } else {
                ActivityStatus::NoOp
            },
            Some(session_id.clone()),
        )
        .await?;
        Ok(OperationResult {
            operation_id,
            outcome,
        })
    }

    async fn cancel_turn(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: Option<&TurnId>,
    ) -> CoreResult<OperationResult<TurnCancelOutcome>> {
        let operation_id = operation.operation_id().clone();
        let accepted = {
            let mut state = self.state.lock().expect("controller lock");
            if state.retry_require_reservation {
                let matches = match (&state.retry_reserved, turn_id) {
                    (Some((reserved_session, reserved_turn)), Some(wanted)) => {
                        reserved_session == session_id && reserved_turn == wanted
                    }
                    _ => false,
                };
                if matches && state.retry_cancelled.is_none() {
                    state.retry_cancelled = turn_id.cloned();
                    true
                } else {
                    false
                }
            } else {
                true
            }
        };
        if accepted {
            self.state
                .lock()
                .expect("controller lock")
                .cancelled
                .push((session_id.clone(), turn_id.cloned()));
        }
        complete_test_operation(
            &self.scope,
            operation,
            "turn.cancel",
            None,
            if accepted {
                ActivityStatus::Succeeded
            } else {
                ActivityStatus::NoOp
            },
            Some(session_id.clone()),
        )
        .await?;
        Ok(OperationResult {
            operation_id,
            outcome: TurnCancelOutcome { accepted },
        })
    }

    async fn read_live_session_status(
        &self,
        session_id: &SessionId,
        _include_background_busy: bool,
    ) -> CoreResult<Option<LiveSessionStatus>> {
        let (live, control) = {
            let state = self.state.lock().expect("controller lock");
            let Some(control) = state.live_status.as_ref() else {
                return Err(CoreError::External {
                    extension: "session_controller".to_string(),
                    message: "read_live_session_status is unsupported".to_string(),
                });
            };
            let live = state
                .sessions
                .iter()
                .any(|meta| &meta.session_id == session_id);
            (live, Arc::clone(control))
        };
        control.reads.fetch_add(1, Ordering::SeqCst);
        control.read_notify.notify_waiters();
        if !live {
            return Ok(None);
        }
        let busy = control.busy.load(Ordering::SeqCst);
        Ok(Some(LiveSessionStatus {
            scope_id: self.scope.id(),
            title: None,
            role: None,
            created_at_ms: 1,
            busy,
            turn_active: busy,
            primary_model: None,
            background_busy_count: None,
        }))
    }

    async fn list_injection_targets(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Vec<InjectionTarget>> {
        Ok(self
            .state
            .lock()
            .expect("controller lock")
            .injection_targets
            .iter()
            .filter(|target| &target.session_id == session_id)
            .cloned()
            .collect())
    }

    async fn list_injections(
        &self,
        _target: &InjectionTarget,
    ) -> CoreResult<Vec<PendingInjection>> {
        Ok(self
            .state
            .lock()
            .expect("controller lock")
            .pending_injections
            .clone())
    }

    async fn enqueue_injection(
        &self,
        operation: OperationContext,
        target: &InjectionTarget,
        request: InjectionRequest,
    ) -> CoreResult<OperationResult<PendingInjection>> {
        let operation_id = operation.operation_id().clone();
        let source = operation.source();
        let entry = {
            let mut state = self.state.lock().expect("controller lock");
            state.next_injection_id += 1;
            let sequence = state.next_injection_id;
            let entry = PendingInjection {
                id: format!("injection-{sequence}"),
                sequence,
                role: request.role,
                content: request.content.clone(),
                timeout_ms: request.timeout_ms,
                created_at_ms: 1,
                source_id: source.to_string(),
            };
            state.injection_enqueues.push((
                source,
                target.clone(),
                request.clone(),
            ));
            state.pending_injections.push(entry.clone());
            entry
        };
        complete_test_operation(
            &self.scope,
            operation,
            "injection.enqueue",
            None,
            ActivityStatus::Succeeded,
            Some(target.session_id.clone()),
        )
        .await?;
        Ok(OperationResult {
            operation_id,
            outcome: entry,
        })
    }

    async fn submit_turn_and_wait(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: TurnId,
        input: String,
        _source_frontend: String,
    ) -> CoreResult<OperationResult<TurnCompletedEvent>> {
        let operation_id = operation.operation_id().clone();
        let terminal = TurnCompletedEvent {
            session_id: session_id.clone(),
            agent_id: AgentId::new("root"),
            turn_id,
            status: TurnCompletionStatus::Completed,
            final_content: Some(input),
            error: None,
            total_usage: TokenUsage::default(),
            turn_metrics: None,
            operation_id: Some(operation_id.clone()),
        };
        self.scope
            .event_bus()
            .publish(
                &topics::SESSION_TURN_COMPLETED,
                &self.scope,
                "frontend_cli_test",
                None,
                terminal.clone(),
            )
            .await?;
        complete_test_operation(
            &self.scope,
            operation,
            "turn.submit",
            None,
            ActivityStatus::Succeeded,
            Some(session_id.clone()),
        )
        .await?;
        Ok(OperationResult {
            operation_id,
            outcome: terminal,
        })
    }

    async fn retry_turn(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: TurnId,
        source_frontend: String,
    ) -> CoreResult<OperationResult<TurnCompletedEvent>> {
        let operation_id = operation.operation_id().clone();
        let operation_source = operation.source();
        let (
            failure,
            gate,
            reservation_gate,
            require_reservation,
            complete_before_release,
        ) = {
            let mut state = self.state.lock().expect("controller lock");
            state.retried.push(RetryCall {
                operation_id: operation_id.clone(),
                operation_source,
                session_id: session_id.clone(),
                turn_id: turn_id.clone(),
                source_frontend,
            });
            (
                state.retry_failure.clone(),
                state.retry_gate.clone(),
                state.retry_reservation_gate.clone(),
                state.retry_require_reservation,
                state.retry_complete_before_release,
            )
        };
        if let Some((entered, release)) = reservation_gate {
            entered.notify_one();
            release.notified().await;
        }
        if require_reservation {
            {
                let mut state = self.state.lock().expect("controller lock");
                state.retry_reserved = Some((session_id.clone(), turn_id.clone()));
                if let Some(status) = state.live_status.as_ref() {
                    status.set_busy(true);
                }
            }
            self.scope
                .event_bus()
                .publish(
                    &topics::STATUS_BAR_UPDATED,
                    &self.scope,
                    "frontend_cli_test",
                    None,
                    StatusBarUpdatedEvent {
                        session_id: Some(session_id.clone()),
                        key: Some("session_state".to_string()),
                    },
                )
                .await?;
        }
        if require_reservation && complete_before_release {
            let terminal = TurnCompletedEvent {
                session_id: session_id.clone(),
                agent_id: AgentId::new("root"),
                turn_id: turn_id.clone(),
                status: TurnCompletionStatus::Completed,
                final_content: Some("retry-done".to_string()),
                error: None,
                total_usage: TokenUsage::default(),
                turn_metrics: None,
                operation_id: Some(operation_id.clone()),
            };
            self.scope
                .event_bus()
                .publish(
                    &topics::SESSION_TURN_COMPLETED,
                    &self.scope,
                    "frontend_cli_test",
                    None,
                    terminal.clone(),
                )
                .await?;
            if let Some((entered, release)) = gate {
                entered.notify_one();
                release.notified().await;
            }
            {
                let mut state = self.state.lock().expect("controller lock");
                state.retry_reserved = None;
                state.retries_completed += 1;
                if let Some(status) = state.live_status.as_ref() {
                    status.set_busy(false);
                }
            }
            complete_test_operation(
                &self.scope,
                operation,
                "turn.submit",
                None,
                ActivityStatus::Succeeded,
                Some(session_id.clone()),
            )
            .await?;
            return Ok(OperationResult {
                operation_id,
                outcome: terminal,
            });
        }
        if let Some((entered, release)) = gate {
            entered.notify_one();
            release.notified().await;
        }
        if require_reservation {
            let cancelled = {
                let mut state = self.state.lock().expect("controller lock");
                let cancelled = state.retry_cancelled.take().as_ref() == Some(&turn_id);
                if cancelled {
                    state.retry_reserved = None;
                    if let Some(status) = state.live_status.as_ref() {
                        status.set_busy(false);
                    }
                }
                cancelled
            };
            if cancelled {
                self.scope
                    .event_bus()
                    .publish(
                        &topics::STATUS_BAR_UPDATED,
                        &self.scope,
                        "frontend_cli_test",
                        None,
                        StatusBarUpdatedEvent {
                            session_id: Some(session_id.clone()),
                            key: Some("session_state".to_string()),
                        },
                    )
                    .await?;
                complete_test_operation(
                    &self.scope,
                    operation,
                    "turn.submit",
                    None,
                    ActivityStatus::Cancelled,
                    Some(session_id.clone()),
                )
                .await?;
                self.state.lock().expect("controller lock").retries_completed += 1;
                return Err(CoreError::Cancelled);
            }
        }
        if let Some(message) = failure {
            complete_test_operation(
                &self.scope,
                operation,
                "turn.submit",
                None,
                ActivityStatus::Failed,
                Some(session_id.clone()),
            )
            .await?;
            self.state.lock().expect("controller lock").retries_completed += 1;
            return Err(CoreError::Config(message));
        }
        let terminal = TurnCompletedEvent {
            session_id: session_id.clone(),
            agent_id: AgentId::new("root"),
            turn_id,
            status: TurnCompletionStatus::Completed,
            final_content: None,
            error: None,
            total_usage: TokenUsage::default(),
            turn_metrics: None,
            operation_id: Some(operation_id.clone()),
        };
        self.scope
            .event_bus()
            .publish(
                &topics::SESSION_TURN_COMPLETED,
                &self.scope,
                "frontend_cli_test",
                None,
                terminal.clone(),
            )
            .await?;
        complete_test_operation(
            &self.scope,
            operation,
            "turn.submit",
            None,
            ActivityStatus::Succeeded,
            Some(session_id.clone()),
        )
        .await?;
        {
            let mut state = self.state.lock().expect("controller lock");
            state.retries_completed += 1;
            state.retry_reserved = None;
        }
        Ok(OperationResult {
            operation_id,
            outcome: terminal,
        })
    }

    async fn list_tool_presentations(
        &self,
        session_id: &SessionId,
        cursor: Option<&str>,
        limit: usize,
    ) -> CoreResult<Option<ToolPresentationPage>> {
        let rows = self
            .state
            .lock()
            .expect("controller lock")
            .tool_presentations
            .iter()
            .filter(|presentation| &presentation.session_id == session_id)
            .cloned()
            .collect::<Vec<_>>();
        Ok(Some(rcode_protocol::tool_presentation_page(
            &rows, cursor, limit,
        )?))
    }

    async fn view_tool_presentation(
        &self,
        session_id: &SessionId,
        execution_id: &str,
        offset: usize,
        limit: usize,
    ) -> CoreResult<Option<ToolPresentationDetail>> {
        let presentation = self
            .state
            .lock()
            .expect("controller lock")
            .tool_presentations
            .iter()
            .find(|presentation| {
                &presentation.session_id == session_id
                    && presentation.execution_id == execution_id
            })
            .cloned();
        let Some(presentation) = presentation else {
            return Ok(None);
        };
        Ok(Some(rcode_protocol::tool_presentation_detail(
            &presentation,
            offset,
            limit,
        )?))
    }
}

#[derive(Default)]
struct MockStoreState {
    sessions: Vec<SessionMeta>,
    list_calls: usize,
    list_failure: bool,
}

#[derive(Default)]
struct MockSessionStore {
    state: Mutex<MockStoreState>,
}

impl MockSessionStore {
    fn new(sessions: Vec<SessionMeta>) -> Self {
        Self {
            state: Mutex::new(MockStoreState {
                sessions,
                list_calls: 0,
                list_failure: false,
            }),
        }
    }

    fn list_calls(&self) -> usize {
        self.state.lock().expect("store lock").list_calls
    }

    fn fail_listing(&self) {
        self.state.lock().expect("store lock").list_failure = true;
    }
}

#[async_trait]
impl SessionStore for MockSessionStore {
    async fn create_session(&self, meta: SessionMeta) -> CoreResult<()> {
        self.state.lock().expect("store lock").sessions.push(meta);
        Ok(())
    }

    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        let mut state = self.state.lock().expect("store lock");
        state.list_calls += 1;
        if state.list_failure {
            return Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "session discovery failed".to_string(),
            });
        }
        Ok(state.sessions.clone())
    }

    async fn load_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        self.state
            .lock()
            .expect("store lock")
            .sessions
            .iter()
            .find(|meta| &meta.session_id == session_id)
            .cloned()
            .ok_or_else(|| CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: format!("session not found: {}", session_id.0),
            })
    }

    async fn update_session_metadata(
        &self,
        session_id: &SessionId,
        metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<SessionMeta> {
        let mut state = self.state.lock().expect("store lock");
        let meta = state
            .sessions
            .iter_mut()
            .find(|meta| &meta.session_id == session_id)
            .ok_or_else(|| CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: format!("session not found: {}", session_id.0),
            })?;
        apply_metadata_patch(&mut meta.metadata, metadata);
        Ok(meta.clone())
    }

    async fn patch_session_model(
        &self,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        let mut state = self.state.lock().expect("store lock");
        let meta = state
            .sessions
            .iter_mut()
            .find(|meta| &meta.session_id == session_id)
            .ok_or_else(|| CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: format!("session not found: {}", session_id.0),
            })?;
        let changed = apply_model_patch(&mut meta.metadata, patch)?;
        Ok(StoreModelPatchOutcome {
            meta: meta.clone(),
            changed,
        })
    }

    async fn delete_session(&self, session_id: &SessionId) -> CoreResult<StoreDeleteOutcome> {
        let mut state = self.state.lock().expect("store lock");
        let previous_len = state.sessions.len();
        state.sessions.retain(|meta| &meta.session_id != session_id);
        Ok(if state.sessions.len() == previous_len {
            StoreDeleteOutcome::NotFound
        } else {
            StoreDeleteOutcome::Deleted
        })
    }

    async fn lease_session(
        &self,
        _session_id: &SessionId,
    ) -> CoreResult<Arc<dyn SessionLease>> {
        Err(CoreError::External {
            extension: "frontend_cli_test".to_string(),
            message: "session lease is not used by CLI integration tests".to_string(),
        })
    }
}


struct NewSessionCommand {
    spec: CommandSpec,
    fail: bool,
}

#[async_trait]
impl SharedCommand for NewSessionCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, _invocation: &CommandInvocation) -> rcode_protocol::CommandKind {
        rcode_protocol::CommandKind::Action
    }

    fn feedback(&self) -> CommandFeedback {
        CommandFeedback::OperationMessage
    }

    async fn execute(
        &self,
        scope: &Scope,
        operation: Option<OperationContext>,
        _context: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        let operation = operation.ok_or_else(|| CoreError::External {
            extension: "frontend_cli_test".to_string(),
            message: "action operation context is missing".to_string(),
        })?;
        if self.fail {
            complete_test_operation(
                scope,
                operation,
                "session.create",
                Some(operation_message_kinds::SESSION_CREATE),
                ActivityStatus::Failed,
                None,
            )
            .await?;
            return Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "session creation failed".to_string(),
            });
        }
        let (title, directory, role) =
            rcode_command_contract::new_session_arguments(invocation);
        let controller = scope.require_service::<dyn SessionController>()?;
        let created = match controller
            .create_session(
                operation.nested(),
                title,
                Vec::new(),
                BTreeMap::new(),
                directory,
                role,
            )
            .await
        {
            Ok(created) => {
                complete_test_operation(
                    scope,
                    operation,
                    "session.create",
                    Some(operation_message_kinds::SESSION_CREATE),
                    ActivityStatus::Succeeded,
                    Some(created.outcome.session_id.clone()),
                )
                .await?;
                created.outcome
            }
            Err(error) => {
                complete_test_operation(
                    scope,
                    operation,
                    "session.create",
                    Some(operation_message_kinds::SESSION_CREATE),
                    ActivityStatus::Failed,
                    None,
                )
                .await?;
                return Err(error);
            }
        };
        let mut extra = serde_json::Map::new();
        extra.insert(
            "created_session_id".to_string(),
            serde_json::Value::String(created.session_id.0.clone()),
        );
        Ok(CommandOutput {
            content: format!("registered new session {}", created.session_id.0),
            is_error: false,
            extra,
            presentation: None,
        })
    }
}
fn config_reload_invocation(invocation: &CommandInvocation) -> bool {
    invocation
        .arguments
        .iter()
        .any(|argument| argument.name == "action" && argument.value == "reload")
}

struct RegisteredReloadCommand {
    spec: CommandSpec,
}

impl RegisteredReloadCommand {
    fn new() -> Self {
        Self {
            spec: rcode_command_contract::config_command_spec(),
        }
    }
}

#[async_trait]
impl CallerCommand for RegisteredReloadCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn terminal(&self, invocation: &CommandInvocation) -> CommandTerminal {
        if config_reload_invocation(invocation) {
            CommandTerminal::Reload
        } else {
            CommandTerminal::None
        }
    }

    async fn execute(
        &self,
        scope: &Scope,
        _caller: &mut CommandCaller,
        operation: Option<OperationContext>,
        _context: &CommandContext,
        _invocation: &CommandInvocation,
    ) -> CoreResult<CallerCommandResult> {
        let operation = operation.ok_or_else(|| CoreError::External {
            extension: "frontend_cli_test".to_string(),
            message: "reload operation context is missing".to_string(),
        })?;
        let operation_id = operation.operation_id().clone();
        let result = scope
            .require_service::<dyn OperationReloader>()?
            .reload_operation(operation)
            .await;
        let (operation_id, output) = match result {
            Ok(result) => {
                let status = match result.outcome.status {
                    ConfigReloadStatus::Applied => "Applied",
                    ConfigReloadStatus::Partial => "Partial",
                    ConfigReloadStatus::Unchanged => "Unchanged",
                };
                (
                    Some(result.operation_id),
                    CommandOutput {
                        content: format!(
                            "config reloaded: {status} (version {})",
                            result.outcome.version
                        ),
                        is_error: false,
                        extra: serde_json::Map::new(),
                        presentation: None,
                    },
                )
            }
            Err(error) => (
                Some(operation_id),
                CommandOutput::presented(
                    rcode_protocol::Presentation::message(error.to_string()),
                    true,
                ),
            ),
        };
        Ok(CallerCommandResult {
            operation_id,
            output,
        })
    }
}

struct RegisteredDirectReloadCommand {
    spec: CommandSpec,
}

impl RegisteredDirectReloadCommand {
    fn new() -> Self {
        Self {
            spec: rcode_command_contract::config_command_spec(),
        }
    }
}

#[async_trait]
impl CallerCommand for RegisteredDirectReloadCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _caller: &mut CommandCaller,
        operation: Option<OperationContext>,
        _context: &CommandContext,
        _invocation: &CommandInvocation,
    ) -> CoreResult<CallerCommandResult> {
        if operation.is_some() {
            return Err(CoreError::External {
                extension: "frontend_cli_test".to_string(),
                message: "direct reload must not receive an operation context".to_string(),
            });
        }
        Ok(CallerCommandResult {
            operation_id: None,
            output: CommandOutput {
                content: "registered direct reload completed".to_string(),
                is_error: false,
                extra: serde_json::Map::new(),
                presentation: None,
            },
        })
    }
}



enum ReloadResponse {
    Outcome(ConfigReloadOutcome),
    Config(ConfigDocument),
    Error(ConfigDiagnostic),
}

struct MockReloader {
    scope: Scope,
    config_source: ConfigSourceAuthority,
    responses: Mutex<VecDeque<ReloadResponse>>,
}

impl MockReloader {
    fn new(
        scope: Scope,
        config_source: ConfigSourceAuthority,
        responses: impl IntoIterator<Item = ReloadResponse>,
    ) -> Self {
        Self {
            scope,
            config_source,
            responses: Mutex::new(responses.into_iter().collect()),
        }
    }
}

#[async_trait]
impl OperationReloader for MockReloader {
    async fn reload_operation(
        &self,
        operation: OperationContext,
    ) -> CoreResult<OperationResult<ConfigReloadOutcome>> {
        let operation_id = operation.operation_id().clone();
        let response = self
            .responses
            .lock()
            .expect("reloader lock")
            .pop_front()
            .expect("reload calls match configured responses");
        let outcome = match response {
            ReloadResponse::Outcome(outcome) => outcome,
            ReloadResponse::Config(document) => {
                self.config_source
                    .propose_reload(&self.scope, document)
                    .await?
            }
            ReloadResponse::Error(reason) => {
                operation.notify_reload_terminal(
                    ReloadTerminalStatus::Failed(SafeReloadFailure::Rejected),
                    None,
                );
                complete_test_operation(
                    &self.scope,
                    operation,
                    "config.reload",
                    Some(operation_message_kinds::CONFIG_RELOAD),
                    ActivityStatus::Failed,
                    None,
                )
                .await?;
                return Err(CoreError::ConfigReloadRejected { reason });
            }
        };
        let (terminal, activity) = match outcome.status {
            ConfigReloadStatus::Applied => {
                (ReloadTerminalStatus::Applied, ActivityStatus::Succeeded)
            }
            ConfigReloadStatus::Partial => {
                (ReloadTerminalStatus::Partial, ActivityStatus::Partial)
            }
            ConfigReloadStatus::Unchanged => {
                (ReloadTerminalStatus::Unchanged, ActivityStatus::NoOp)
            }
        };
        operation.notify_reload_terminal(terminal, Some(outcome.version));
        complete_test_operation(
            &self.scope,
            operation,
            "config.reload",
            Some(operation_message_kinds::CONFIG_RELOAD),
            activity,
            None,
        )
        .await?;
        Ok(OperationResult {
            operation_id,
            outcome,
        })
    }
}

fn reload_outcome(
    status: ConfigReloadStatus,
    version: u64,
    pending_paths: Vec<ConfigPath>,
) -> ConfigReloadOutcome {
    ConfigReloadOutcome {
        status,
        version,
        pending_paths,
    }
}


fn config_document(config: &CliConfig) -> ConfigDocument {
    config_document_with_shared(
        config,
        serde_json::to_value(rcode_protocol::DEFAULT_TOP_STATUS_TEMPLATE)
            .expect("default top template serializes"),
        serde_json::to_value(rcode_protocol::DEFAULT_BOTTOM_STATUS_TEMPLATE)
            .expect("default status template serializes"),
        serde_json::to_value(rcode_protocol::DEFAULT_TURN_FOOTER_TEMPLATE)
            .expect("default footer template serializes"),
    )
}

fn config_document_with_shared(
    config: &CliConfig,
    top_status_bar: serde_json::Value,
    status_bar: serde_json::Value,
    turn_footer: serde_json::Value,
) -> ConfigDocument {
    let mut frontend = serde_json::Map::new();
    frontend.insert(
        "cli".to_string(),
        serde_json::to_value(config).expect("CLI config serializes"),
    );
    frontend.insert("top_status_bar".to_string(), top_status_bar);
    frontend.insert("status_bar".to_string(), status_bar);
    frontend.insert("turn_footer".to_string(), turn_footer);
    let mut document = ConfigDocument::new();
    document.insert("frontend".to_string(), serde_json::Value::Object(frontend));
    document
}

#[cfg(feature = "tui")]
fn keybindings_document(keybindings: serde_json::Value) -> ConfigDocument {
    let mut document = ConfigDocument::new();
    document.insert(
        "frontend".to_string(),
        serde_json::json!({ "cli": { "keybindings": keybindings } }),
    );
    document
}

#[cfg(feature = "tui")]
fn active_cli_config(scope: &Scope) -> CliConfig {
    let cli = scope
        .config()
        .raw_section("frontend")
        .and_then(|frontend| frontend.get("cli"))
        .cloned()
        .expect("frontend.cli config exists");
    serde_json::from_value(cli).expect("active CLI config deserializes")
}

fn scope_with(config: &CliConfig) -> Scope {
    Scope::new_root(config_document(config))
}

fn scope_with_authority(config: &CliConfig) -> (Scope, ConfigSourceAuthority) {
    Scope::new_root_with_config_source(config_document(config))
}


fn install_controller(scope: &Scope) -> Arc<MockController> {
    let controller = Arc::new(MockController::new(scope.clone()));
    let service: Arc<dyn SessionController> = controller.clone();
    scope
        .register_service::<dyn SessionController>(service)
        .expect("controller service registers once");
    controller
}
fn install_session_store(scope: &Scope, sessions: Vec<SessionMeta>) -> Arc<MockSessionStore> {
    let store = Arc::new(MockSessionStore::new(sessions));
    let service: Arc<dyn SessionStore> = store.clone();
    scope
        .register_service::<dyn SessionStore>(service)
        .expect("session store service registers once");
    store
}


fn install_new_session_registry(scope: &Scope, fail: bool) {
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register(Arc::new(NewSessionCommand {
            spec: rcode_command_contract::new_command_spec(),
            fail,
        }))
        .expect("new command registers");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("command registry service registers once");
}
fn install_reload_registry(scope: &Scope) {
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register_caller(Arc::new(RegisteredReloadCommand::new()))
        .expect("reload command registers");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("command registry service registers once");
}

fn install_new_and_reload_registry(scope: &Scope) {
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register(Arc::new(NewSessionCommand {
            spec: rcode_command_contract::new_command_spec(),
            fail: false,
        }))
        .expect("new command registers");
    registry
        .register_caller(Arc::new(RegisteredReloadCommand::new()))
        .expect("reload command registers");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("command registry service registers once");
}

fn install_direct_reload_registry(scope: &Scope) {
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register_caller(Arc::new(RegisteredDirectReloadCommand::new()))
        .expect("direct reload command registers");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("command registry service registers once");
}




fn install_reloader(
    scope: &Scope,
    authority: &ConfigSourceAuthority,
    responses: impl IntoIterator<Item = ReloadResponse>,
) {
    let reloader: Arc<dyn OperationReloader> = Arc::new(MockReloader::new(
        scope.clone(),
        authority.clone(),
        responses,
    ));
    scope
        .register_service::<dyn OperationReloader>(reloader)
        .expect("reloader service registers once");
}

fn install_outcome_reloader(
    scope: &Scope,
    authority: &ConfigSourceAuthority,
    outcome: ConfigReloadOutcome,
) {
    install_reloader(scope, authority, [ReloadResponse::Outcome(outcome)]);
}

fn install_failing_reloader(
    scope: &Scope,
    authority: &ConfigSourceAuthority,
    guidance: &'static str,
) {
    install_reloader(
        scope,
        authority,
        [ReloadResponse::Error(ConfigDiagnostic::new(
            "frontend_cli",
            "",
            "injected_failure",
            guidance,
        ))],
    );
}

fn freeze_reload(scope: &Scope) {
    scope
        .config_store()
        .freeze_startup()
        .expect("standalone config store freezes");
}

async fn start(
    scope: &Scope,
    io: CliIo,
) -> (Arc<dyn Extension>, JoinHandle<CoreResult<()>>) {
    let extension: Arc<dyn Extension> = Arc::new(FrontendCliExtension::with_io(io));
    extension.init(scope).await.expect("frontend_cli init");
    let run_scope = scope.clone();
    let runner = Arc::clone(&extension);
    let handle = tokio::spawn(async move { runner.run(run_scope).await });
    (extension, handle)
}

async fn finish_run(handle: JoinHandle<CoreResult<()>>) {
    tokio::time::timeout(WAIT, handle)
        .await
        .expect("CLI run completes")
        .expect("CLI run task succeeds")
        .expect("CLI run returns Ok");
}

async fn publish<T: Send + Sync + 'static>(
    scope: &Scope,
    topic: &EventTopic<T>,
    payload: T,
) {
    scope
        .event_bus()
        .publish(topic, scope, "test", None, payload)
        .await
        .expect("event publishes");
}

fn root_agent_id(session_id: &SessionId) -> AgentId {
    AgentId::new(format!("{}.agent-0", session_id.0))
}

fn install_agent_context(
    scope: &Scope,
    session_id: &SessionId,
    agent_id: &AgentId,
    parent_agent_id: Option<AgentId>,
    depth: u32,
) {
    scope.set_local(
        &keys::AGENT_CONTEXT,
        AgentContextState {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            parent_agent_id,
            depth,
            context_mode: ContextMode::Isolated,
            allowed_tools: None,
            role: None,
        },
    );
}

fn root_tool_publisher_scope(scope: &Scope, session_id: &SessionId) -> Scope {
    let session_scope = scope.fork();
    let agent_scope = session_scope.fork();
    install_agent_context(&agent_scope, session_id, &root_agent_id(session_id), None, 0);
    let turn_scope = agent_scope.fork();
    turn_scope.fork()
}

fn child_tool_publisher_scope(
    scope: &Scope,
    session_id: &SessionId,
    child_agent_id: &AgentId,
) -> Scope {
    let session_scope = scope.fork();
    let agent_scope = session_scope.fork();
    let root_agent = root_agent_id(session_id);
    install_agent_context(&agent_scope, session_id, &root_agent, None, 0);
    let child_scope = agent_scope.fork();
    install_agent_context(
        &child_scope,
        session_id,
        child_agent_id,
        Some(root_agent),
        1,
    );
    child_scope.fork()
}

fn forged_child_root_publisher_scope(
    scope: &Scope,
    session_id: &SessionId,
    child_agent_id: &AgentId,
) -> Scope {
    let child_scope = scope.fork();
    install_agent_context(
        &child_scope,
        session_id,
        child_agent_id,
        Some(root_agent_id(session_id)),
        1,
    );
    child_scope
}

fn tool_presentation_fixture(
    session_id: &SessionId,
    agent_id: &AgentId,
    turn_id: &TurnId,
    execution_id: &str,
    call_id: &str,
    name: &str,
) -> ToolPresentation {
    ToolPresentation {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        execution_id: execution_id.to_string(),
        call_id: call_id.to_string(),
        name: name.to_string(),
        title: name.replace('_', " "),
        summary: "running".to_string(),
        is_root: true,
        truncated: false,
        revision: 0,
        mode: ToolPresentationMode::Collapsible,
        status: ToolPresentationStatus::Running,
        references: Vec::new(),
        parent_execution_id: None,
        content: None,
        preview: None,
        result_markdown: None,
        result_max_lines: None,
        result_header_suffix: None,
        hook_rewritten: false,
        consumed_report_execution_ids: Vec::new(),
        duration_ms: None,
        turn_interval: None,
    }
}

async fn publish_output_barrier(
    scope: &Scope,
    terminal: &mut TerminalHarness,
    marker: &str,
) {
    terminal.drain_available();
    let next_occurrence = terminal.occurrences(marker) + 1;
    publish(
        scope,
        &topics::FRONTEND_OUTPUT_DISPLAY,
        FrontendOutputDisplayEvent {
            session_id: None,
            content: marker.to_string(),
            is_stream_chunk: false,
        },
    )
    .await;
    terminal
        .wait_for_occurrences(marker, next_occurrence)
        .await;
}

async fn drain_display_events(
    displayed: &mut rcode_core::EventReceiver<FrontendOutputDisplayEvent>,
) -> Vec<Arc<FrontendOutputDisplayEvent>> {
    let mut events = Vec::new();
    loop {
        let event = tokio::select! {
            biased;
            event = displayed.recv() => event,
            _ = tokio::task::yield_now() => break,
        };
        let Some(event) = event else {
            break;
        };
        events.push(event.payload);
    }
    events
}

fn assert_display_sequences(
    events: &[Arc<FrontendOutputDisplayEvent>],
    expected_diagnostics: &[&str],
    expected_setup: &[&str],
) {
    let mut diagnostics = Vec::new();
    let mut setup = Vec::new();
    for event in events {
        if event.content.starts_with("llm error: ") || event.content.starts_with("turn failed: ") {
            diagnostics.push(event.content.as_str());
        } else {
            setup.push(event.content.as_str());
        }
    }
    assert_eq!(diagnostics, expected_diagnostics);
    assert_eq!(setup, expected_setup);
}

fn completion(
    session_id: &SessionId,
    turn_id: &TurnId,
    status: TurnCompletionStatus,
    final_content: Option<&str>,
    error: Option<&str>,
) -> TurnCompletedEvent {
    TurnCompletedEvent {
        session_id: session_id.clone(),
        agent_id: AgentId::new("agent-1"),
        turn_id: turn_id.clone(),
        status,
        final_content: final_content.map(str::to_string),
        error: error.map(str::to_string),
        total_usage: TokenUsage::default(),
        turn_metrics: None,
        operation_id: None,
    }
}

fn llm_error(
    session_id: &SessionId,
    agent_id: &AgentId,
    turn_id: &TurnId,
    message: &str,
    retryable: bool,
) -> LlmErrorEvent {
    LlmErrorEvent {
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        provider: "test-provider".to_string(),
        message: message.to_string(),
        retryable,
    }
}

/// Asserts the `turn-<uuid>` (UUIDv4) shape without pinning any random value (`CLI-API-03`).
fn assert_prefixed_uuid_v4(turn_id: &TurnId) -> Uuid {
    let suffix = turn_id
        .0
        .strip_prefix("turn-")
        .unwrap_or_else(|| panic!("turn id lacks the 'turn-' prefix: {}", turn_id.0));
    let uuid = Uuid::parse_str(suffix)
        .unwrap_or_else(|error| panic!("turn id suffix is not a UUID: {error}"));
    assert_eq!(
        uuid.get_version_num(),
        4,
        "turn id must be UUIDv4: {}",
        turn_id.0
    );
    assert_eq!(
        uuid.get_variant(),
        Variant::RFC4122,
        "turn id must use the RFC 4122 variant: {}",
        turn_id.0
    );
    assert_eq!(
        suffix,
        uuid.hyphenated().to_string(),
        "turn id must use canonical hyphenated UUID text: {}",
        turn_id.0
    );
    uuid
}

fn write_history(path: &Path, contents: &str) {
    std::fs::write(path, contents).expect("history fixture is writable");
}

fn read_history(path: &Path) -> String {
    std::fs::read_to_string(path).expect("history file is readable")
}

fn assert_no_temporary_history_files(directory: &Path) {
    let leftovers = std::fs::read_dir(directory)
        .expect("history directory is readable")
        .map(|entry| {
            entry
                .expect("history directory entry")
                .file_name()
                .to_string_lossy()
                .into_owned()
        })
        .filter(|name| name.contains(".tmp."))
        .collect::<Vec<_>>();
    assert!(leftovers.is_empty(), "temporary history files remain: {leftovers:?}");
}

async fn commit_history_change(
    scope: &Scope,
    authority: &ConfigSourceAuthority,
    terminal: &mut TerminalHarness,
    config: &CliConfig,
    expected_prompt: &str,
) {
    authority
        .propose_reload(scope, config_document(config))
        .await
        .expect("valid frontend_cli history reload");
    let barrier = format!("history-change-barrier-{}", expected_prompt.trim());
    publish_output_barrier(scope, terminal, &barrier).await;
}

// --- CLI-ACC-01: local command handling ---

#[tokio::test]
async fn builtin_commands_use_registered_services_without_panicking() {
    let config = CliConfig::default();
    let (scope, authority) = scope_with_authority(&config);
    let controller = install_controller(&scope);
    install_new_and_reload_registry(&scope);
    install_outcome_reloader(
        &scope,
        &authority,
        reload_outcome(ConfigReloadStatus::Applied, 9, Vec::new()),
    );

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;

    for line in [
        "/new alpha",
        "/session ls",
        "/session sw s-1",
        "/config reload",
        "/session rm",
        "/session ls",
        "/help",
        "/q",
    ] {
        terminal.send_line(line).await;
    }

    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");

    assert!(output.contains("[you · cli] created session s-1"), "{output}");
    assert!(output.contains("Sessions"), "{output}");
    assert!(output.contains("s-1"), "{output}");
    assert!(output.contains("alpha"), "{output}");
    assert!(output.contains("focused session s-1"), "{output}");
    assert!(
        output.contains("[you · cli] configuration reloaded"),
        "{output}"
    );
    assert!(output.contains("warning: /session rm"), "{output}");
    assert!(controller.closed_calls().is_empty());
    assert!(controller.deleted_calls().is_empty());
    assert!(output.contains("commands:"), "{output}");
    assert!(output.contains("/exit (aliases: /q)"), "{output}");
    let config_spec = rcode_command_contract::config_command_spec();
    let config_usage = config_spec
        .usage()
        .lines()
        .map(|line| format!("    {line}"))
        .collect::<Vec<_>>()
        .join("\n");
    let config_help = format!("  {} — {}\n{config_usage}", config_spec.name, config_spec.summary);
    assert!(output.contains(&config_help), "{output}");
    assert!(!output.contains("/reload"), "{output}");
    assert!(
        output.contains(
            "  /session — switch, list, or delete sessions\n    /session sw <session_id>\n    /session ls\n"
        ),
        "{output}"
    );
    assert!(
        output.contains("/retry — retry the focused session's latest interrupted request"),
        "{output}"
    );
    assert!(!output.contains("/sessions"), "{output}");
    assert!(!output.contains("/switch"), "{output}");
    assert!(!output.contains("/close"), "{output}");
    assert!(!output.contains("/thinking"), "{output}");
    assert!(!output.contains("/toolresult"), "{output}");

    assert!(scope.shutdown_signal().is_cancelled());
    assert!(controller.cancelled_calls().is_empty());
}

struct CliCatalogProvider;

#[async_trait]
impl LlmProvider for CliCatalogProvider {
    fn id(&self) -> &str {
        "test-provider"
    }

    async fn complete(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmResponse> {
        Err(CoreError::External {
            extension: "frontend_cli_test".to_string(),
            message: "catalog fixture does not complete requests".to_string(),
        })
    }

    async fn stream(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmEventStream> {
        Err(CoreError::External {
            extension: "frontend_cli_test".to_string(),
            message: "catalog fixture does not stream requests".to_string(),
        })
    }
}

fn cli_catalog_snapshot(model_id: &str, generation: u64) -> ModelCatalogSnapshot {
    ModelCatalogSnapshot {
        providers: vec![ProviderModelCatalog {
            provider_id: "test-provider".to_string(),
            status: ModelCatalogStatus::Available,
            generation: Some(generation),
            models: vec![ProviderModelInfo {
                id: model_id.to_string(),
                display_name: Some(model_id.to_string()),
                context_window: Some(8_192),
                max_output_tokens: None,
                thinking_levels: None,
                vision: None,
                tool_calling: None,
            }],
            refreshed_at_ms: Some(generation),
        }],
    }
}

struct CliCatalogProducer {
    snapshot: Mutex<ModelCatalogSnapshot>,
    entered: Arc<Notify>,
    release: Arc<Notify>,
    cancel_refresh: bool,
    registry: Arc<ProviderRegistry>,
}

#[async_trait]
impl ModelCatalogProducer for CliCatalogProducer {
    fn snapshot(&self) -> ModelCatalogSnapshot {
        self.snapshot.lock().expect("catalog snapshot lock").clone()
    }

    async fn refresh(
        &self,
        scope: &Scope,
        provider_id: Option<&str>,
    ) -> CoreResult<ModelCatalogSnapshot> {
        assert_eq!(provider_id, Some("test-provider"));
        self.entered.notify_one();
        self.release.notified().await;
        if self.cancel_refresh {
            return Err(CoreError::Cancelled);
        }

        let snapshot = cli_catalog_snapshot("updated-model", 2);
        *self.snapshot.lock().expect("catalog snapshot lock") = snapshot.clone();
        scope
            .event_bus()
            .publish(
                &topics::MODELS_UPDATED,
                scope,
                "frontend_cli_test",
                None,
                ModelCatalogUpdatedEvent {
                    provider_id: "test-provider".to_string(),
                    generation: 2,
                    count: 1,
                },
            )
            .await?;
        self.registry.notify_model_catalog_changed();
        Ok(snapshot)
    }
}

fn install_cli_catalog_fixture(scope: &Scope, cancel_refresh: bool) -> Arc<CliCatalogProducer> {
    let registry = scope.get_or_init_service::<ProviderRegistry, _>(|| {
        Arc::new(ProviderRegistry::new(scope))
    });
    let owner = registry
        .claim_owner("cli_catalog_test", rcode_protocol::ProviderDeclaration::physical(|_| {
            Ok(vec![("test-provider".to_string(), "test-provider".to_string())])
        }))
        .expect("claim catalog fixture provider owner");
    let provider: Arc<dyn LlmProvider> = Arc::new(CliCatalogProvider);
    registry.publish_initial().expect("publish provider declarations");
    owner
        .replace_all(registry.generation(), vec![provider])
        .expect("install catalog fixture provider");
    let producer = Arc::new(CliCatalogProducer {
        snapshot: Mutex::new(cli_catalog_snapshot("listed-model", 1)),
        entered: Arc::new(Notify::new()),
        release: Arc::new(Notify::new()),
        cancel_refresh,
        registry: Arc::clone(&registry),
    });
    let producer_handle: Arc<dyn ModelCatalogProducer> = producer.clone();
    owner
        .install_catalog(Arc::downgrade(&producer_handle))
        .expect("install catalog fixture producer");
    producer
}

#[tokio::test]
async fn plain_model_catalog_fallback_lists_and_refreshes_without_focus() {
    let scope = scope_with(&CliConfig::default());
    let producer = install_cli_catalog_fixture(&scope, false);
    let mut messages = scope
        .event_bus()
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("operation message topic subscribes");
    let mut activities = scope
        .event_bus()
        .subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::All)
        .expect("activity completion topic subscribes");
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;

    terminal.send_line("/model ls --all").await;
    terminal.wait_for("listed-model").await;
    assert!(terminal.output.contains("test-provider"), "{}", terminal.output);

    terminal
        .send_line("/model refresh unknown-provider")
        .await;
    terminal
        .wait_for("No enabled model provider matches the requested name.")
        .await;
    for _ in 0..3 {
        tokio::select! {
            biased;
            _ = messages.recv() => panic!("invalid provider refresh published an operation message"),
            _ = activities.recv() => panic!("invalid provider refresh published an activity"),
            _ = tokio::task::yield_now() => {}
        }
    }

    terminal.send_line("/model refresh test-provider").await;
    tokio::time::timeout(WAIT, producer.entered.notified())
        .await
        .expect("catalog refresh reaches its gate");
    tokio::time::timeout(WAIT, extension.quiesce(&scope, QuiescePhase::StopIngress))
        .await
        .expect("StopIngress does not wait for an admitted catalog refresh")
        .expect("StopIngress succeeds");
    let mut drain = Box::pin(extension.quiesce(&scope, QuiescePhase::DrainProducers));
    assert_future_pending(&mut drain, "DrainProducers").await;
    producer.release.notify_one();
    tokio::time::timeout(WAIT, drain)
        .await
        .expect("DrainProducers joins the catalog refresh")
        .expect("DrainProducers succeeds");

    let summary = "Model catalog refresh: 1 succeeded, 0 failed, 0 stale, 0 unsupported, 0 manual-only, 0 loading; model rows: 1.";
    terminal
        .wait_for(&format!("[you · cli] {summary}"))
        .await;
    let message = tokio::time::timeout(WAIT, messages.recv())
        .await
        .expect("catalog operation message publishes")
        .expect("operation message subscriber stays open");
    let activity = tokio::time::timeout(WAIT, activities.recv())
        .await
        .expect("catalog activity publishes")
        .expect("activity subscriber stays open");
    assert_eq!(message.payload.kind, operation_message_kinds::MODEL_CATALOG_REFRESH);
    assert_eq!(message.payload.status, ActivityStatus::Succeeded);
    assert_eq!(message.payload.content, summary);
    assert_eq!(message.payload.source.kind(), "plain");
    assert_eq!(
        activity.payload.operation_id,
        message
            .payload
            .operation_id
            .clone()
            .expect("catalog message carries its operation ID")
    );
    assert_eq!(activity.payload.kind, "model.catalog.refresh");
    assert_eq!(activity.payload.status, ActivityStatus::Succeeded);
    assert!(activity.payload.session_id.is_none());
    for _ in 0..3 {
        tokio::select! {
            biased;
            _ = messages.recv() => panic!("catalog refresh published more than one operation message"),
            _ = activities.recv() => panic!("catalog refresh published more than one activity"),
            _ = tokio::task::yield_now() => {}
        }
    }
    assert_eq!(
        terminal
            .output
            .matches("[you · cli] Model catalog refresh:")
            .count(),
        1,
        "{}",
        terminal.output
    );

    scope.cancel();
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn plain_model_catalog_fallback_reports_cancelled_refresh_safely() {
    let scope = scope_with(&CliConfig::default());
    let producer = install_cli_catalog_fixture(&scope, true);
    let mut messages = scope
        .event_bus()
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("operation message topic subscribes");
    let mut activities = scope
        .event_bus()
        .subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::All)
        .expect("activity completion topic subscribes");
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;

    terminal.send_line("/model refresh test-provider").await;
    tokio::time::timeout(WAIT, producer.entered.notified())
        .await
        .expect("catalog refresh reaches its gate");
    producer.release.notify_one();

    let summary = "Model catalog refresh cancelled.";
    terminal
        .wait_for(&format!("[you · cli] {summary}"))
        .await;
    let message = tokio::time::timeout(WAIT, messages.recv())
        .await
        .expect("cancelled catalog operation message publishes")
        .expect("operation message subscriber stays open");
    let activity = tokio::time::timeout(WAIT, activities.recv())
        .await
        .expect("cancelled catalog activity publishes")
        .expect("activity subscriber stays open");
    assert_eq!(message.payload.kind, operation_message_kinds::MODEL_CATALOG_REFRESH);
    assert_eq!(message.payload.status, ActivityStatus::Cancelled);
    assert_eq!(message.payload.content, summary);
    assert_eq!(message.payload.source.kind(), "plain");
    assert_eq!(
        activity.payload.operation_id,
        message
            .payload
            .operation_id
            .clone()
            .expect("catalog message carries its operation ID")
    );
    assert_eq!(activity.payload.kind, "model.catalog.refresh");
    assert_eq!(activity.payload.status, ActivityStatus::Cancelled);
    assert!(activity.payload.session_id.is_none());

    scope.cancel();
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn fallback_new_publishes_the_matching_operation_id_and_directory() {
    let scope = scope_with(&CliConfig::default());
    let controller = install_controller(&scope);
    let mut messages = scope
        .event_bus()
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("operation message topic subscribes");
    let mut created = scope
        .event_bus()
        .subscribe(&topics::SESSION_CREATED, ScopeFilter::All)
        .expect("session creation topic subscribes");
    let directory = tempfile::tempdir().expect("session directory");
    let requested_directory = directory.path().to_path_buf();

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal
        .send_line(&format!(
            "/new alpha --dir {} --role reviewer",
            requested_directory.display()
        ))
        .await;
    terminal.wait_for("[you · cli] created session s-1").await;
    let message = tokio::time::timeout(WAIT, messages.recv())
        .await
        .expect("fallback operation message publishes")
        .expect("operation message subscriber stays open");
    let event = tokio::time::timeout(WAIT, created.recv())
        .await
        .expect("fallback creation event publishes")
        .expect("creation subscriber stays open");
    let operation_id = event
        .payload
        .operation_id
        .clone()
        .expect("fallback creation carries its operation ID");
    assert_eq!(message.payload.operation_id.as_ref(), Some(&operation_id));
    assert_eq!(message.payload.status, ActivityStatus::Succeeded);
    assert_eq!(message.payload.kind, operation_message_kinds::SESSION_CREATE);
    assert_eq!(message.payload.content, "created session s-1");
    assert_eq!(message.payload.source.kind(), "plain");
    assert_eq!(controller.created_operation_ids(), vec![operation_id]);
    assert_eq!(
        controller.created_directories(),
        vec![Some(requested_directory.clone())]
    );
    assert_eq!(controller.created_roles(), vec![Some("reviewer".to_string())]);
    assert_eq!(event.payload.meta.main_role(), Some("reviewer"));
    terminal.drain_available();
    let output = terminal.output.clone();
    assert_eq!(output.matches("[you · cli] created session s-1").count(), 1, "{output}");
    assert!(!output.contains("(alpha)"), "{output}");
    assert!(!output.contains(requested_directory.display().to_string().as_str()), "{output}");
    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn operation_messages_format_client_and_automated_sources_without_deduplicating() {
    let scope = scope_with(&CliConfig::default());
    install_controller(&scope);
    let mut messages = scope
        .event_bus()
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("operation message topic subscribes");
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/new alpha").await;
    terminal.wait_for("[you · cli] created session s-1").await;

    let own_message = tokio::time::timeout(WAIT, messages.recv())
        .await
        .expect("creation message publishes")
        .expect("operation message subscriber stays open");
    assert_eq!(own_message.payload.status, ActivityStatus::Succeeded);
    assert_eq!(own_message.payload.kind, operation_message_kinds::SESSION_CREATE);
    assert_eq!(own_message.payload.content, "created session s-1");
    assert_eq!(own_message.payload.source.kind(), "plain");

    let sources = [
        OperationSource::cli(false),
        OperationSource::cli(false),
        OperationSource::rpc(),
        OperationSource::Watcher,
    ];
    assert_ne!(sources[0], sources[1]);
    let content = [
        "same external result",
        "same external result",
        "safe RPC result",
        "safe watcher result",
    ];
    for (source, content) in sources.into_iter().zip(content) {
        OperationMessage::background(
            source,
            ActivityStatus::Succeeded,
            operation_message_kinds::CONFIG_RELOAD,
            content.to_string(),
        )
            .publish(&scope)
            .await
            .expect("background operation message publishes");
    }

    terminal.wait_for_occurrences("same external result", 2).await;
    terminal.wait_for("safe RPC result").await;
    terminal.wait_for("safe watcher result").await;
    terminal.wait_for("[cli #").await;
    terminal.wait_for("[rpc #").await;
    terminal.wait_for("[file watcher]").await;
    for (source, content) in sources.into_iter().zip(content) {
        let event = tokio::time::timeout(WAIT, messages.recv())
            .await
            .expect("background operation message publishes")
            .expect("operation message subscriber stays open");
        assert_eq!(event.payload.source, source);
        assert_eq!(event.payload.operation_id, None);
        assert_eq!(event.payload.status, ActivityStatus::Succeeded);
        assert_eq!(event.payload.kind, operation_message_kinds::CONFIG_RELOAD);
        assert_eq!(event.payload.content, content);
    }

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert_eq!(output.matches("same external result").count(), 2, "{output}");
    assert!(output.contains("[you · cli] created session s-1"), "{output}");
}


// Spec: CLI-API-02, CLI-ACC-01
#[tokio::test]
async fn registered_help_merges_local_commands_on_the_plain_surface() {
    let scope = scope_with(&CliConfig::default());
    install_reload_registry(&scope);

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/help").await;
    terminal.wait_for("commands:").await;
    terminal.send_line("/exit").await;

    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");

    assert!(
        output.contains(
            "  /session — switch, list, or delete sessions\n    /session sw <session_id>\n    /session ls\n"
        ),
        "{output}"
    );
    for local_command in [
        "/retry — retry the focused session's latest interrupted request",
        "/exit (aliases: /q)",
    ] {
        assert!(output.contains(local_command), "{output}");
    }
    let config_spec = rcode_command_contract::config_command_spec();
    let config_usage = config_spec
        .usage()
        .lines()
        .map(|line| format!("    {line}"))
        .collect::<Vec<_>>()
        .join("\n");
    let config_help = format!("  {} — {}\n{config_usage}", config_spec.name, config_spec.summary);
    assert!(output.contains(&config_help), "{output}");
    assert!(!output.contains("/reload"), "{output}");
    assert!(!output.contains("/sessions"), "{output}");
    assert!(!output.contains("/switch"), "{output}");
    assert!(!output.contains("/close"), "{output}");
    assert!(!output.contains("/thinking"), "{output}");
    assert!(!output.contains("/toolresult"), "{output}");
}


#[tokio::test]
async fn builtin_commands_degrade_gracefully_without_services() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;

    for line in [
        "/help",
        "/new",
        "/session ls",
        "/session sw nowhere",
        "/session rm",
        "/retry",
        "/config status",
    ] {
        send_line_with_prompt(&mut terminal, line).await;
    }
    send_line_with_prompt(&mut terminal, "/config reload").await;
    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");

    assert!(output.contains("session controller unavailable"), "{output}");
    assert!(
        output.contains("no sessions in the preferred directory"),
        "{output}"
    );
    assert!(output.contains("unknown session: nowhere"), "{output}");
    assert!(output.contains("warning: /session rm"), "{output}");
    assert!(output.contains("no focused session"), "{output}");
    assert!(!output.contains("configuration reload failed"), "{output}");
    assert!(!output.contains("extension 'protocol' error"), "{output}");
    assert!(output.matches("unknown command").count() >= 2, "{output}");
    assert!(!output.contains("inspect or edit configuration"), "{output}");
    assert!(!output.contains("/reload"), "{output}");
    for fallback in ["/new", "/session", "/model"] {
        assert!(output.contains(fallback), "{output}");
    }
    assert!(!output.contains("/sessions"), "{output}");
    assert!(!output.contains("/switch"), "{output}");
    assert!(!output.contains("/close"), "{output}");
}
async fn send_line_with_prompt(terminal: &mut TerminalHarness, line: &str) {
    send_line_with_prompt_text(terminal, line, PROMPT).await;
}

async fn send_line_with_prompt_text(
    terminal: &mut TerminalHarness,
    line: &str,
    prompt: &str,
) {
    terminal.drain_available();
    let next_prompt = terminal.occurrences(prompt) + 1;
    terminal.send_line(line).await;
    terminal.wait_for_occurrences(prompt, next_prompt).await;
}



#[tokio::test]
async fn config_reload_operation_message_is_not_repeated_by_lifecycle_events() {
    let (scope, authority) = scope_with_authority(&CliConfig::default());
    install_reload_registry(&scope);
    install_outcome_reloader(
        &scope,
        &authority,
        reload_outcome(ConfigReloadStatus::Applied, 9, Vec::new()),
    );
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    freeze_reload(&scope);

    send_line_with_prompt(&mut terminal, "/config reload").await;
    terminal.wait_for("[you · cli] configuration reloaded").await;

    for prompt in ["auto-one> ", "auto-two> "] {
        let config = CliConfig {
            prompt: prompt.to_string(),
            ..CliConfig::default()
        };
        authority
            .propose_reload(&scope, config_document(&config))
            .await
            .expect("automatic config change succeeds");
        let barrier = format!("auto-reload-barrier-{}", prompt.trim());
        publish_output_barrier(&scope, &mut terminal, &barrier).await;
    }

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");

    assert_eq!(output.matches("[you · cli] configuration reloaded").count(), 1, "{output}");
    assert!(!output.contains("Configuration overrides are present."), "{output}");
    assert!(!output.contains("config reloaded: Applied"), "{output}");
}

#[tokio::test]
async fn local_session_delete_requires_confirmation_and_uses_root_operation() {
    for with_registry in [false, true] {
        let scope = scope_with(&CliConfig::default());
        let controller = install_controller(&scope);
        let _store = install_session_store(&scope, Vec::new());
        let session = controller
            .create_session(
                test_operation(&scope),
                Some("existing".to_string()),
                Vec::new(),
                BTreeMap::new(),
                None,
                None,
            )
            .await
            .expect("session exists")
            .outcome;
        if with_registry {
            scope
                .register_service::<CommandRegistry>(Arc::new(CommandRegistry::new()))
                .expect("empty command registry registers");
        }
        let mut deleted = scope
            .event_bus()
            .subscribe(&topics::SESSION_DELETED, ScopeFilter::All)
            .expect("session deletion topic subscribes");
        let mut messages = scope
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("operation message topic subscribes");

        let (io, mut terminal) = TerminalHarness::new();
        let (extension, handle) = start(&scope, io).await;
        terminal.wait_for(PROMPT).await;
        send_line_with_prompt(&mut terminal, "/session rm").await;
        send_line_with_prompt(&mut terminal, "/session rm s-1").await;
        send_line_with_prompt(&mut terminal, "/session rm s-1 confirm extra").await;
        assert!(controller.deleted_calls().is_empty());
        assert!(controller.closed_calls().is_empty());

        terminal.drain_available();
        terminal.send_line("/session rm s-1 confirm").await;
        let event = tokio::time::timeout(WAIT, deleted.recv())
            .await
            .expect("confirmed deletion event publishes")
            .expect("deletion subscriber stays open");
        let operation_id = event
            .payload
            .operation_id
            .clone()
            .expect("deletion event retains its controller operation");
        let message = tokio::time::timeout(WAIT, messages.recv())
            .await
            .expect("delete operation message publishes")
            .expect("operation message subscriber stays open");
        assert_eq!(message.payload.operation_id.as_ref(), Some(&operation_id));
        assert_eq!(message.payload.status, ActivityStatus::Succeeded);
        assert_eq!(message.payload.kind, operation_message_kinds::SESSION_DELETE);
        assert_eq!(message.payload.content, "session deleted");
        assert_eq!(message.payload.source.kind(), "plain");
        assert_eq!(
            controller.deleted_calls(),
            vec![(operation_id.clone(), session.session_id.clone())]
        );
        assert_eq!(controller.closed_calls(), vec![session.session_id.clone()]);
        terminal.send_line("/help").await;
        terminal.wait_for("commands:").await;
        terminal.send_line("/exit").await;

        finish_run(handle).await;
        let output = terminal.drain().await;
        extension.shutdown(&scope).await.expect("shutdown");
        assert!(output.contains("warning: /session rm"), "{output}");
        assert_eq!(output.matches("[you · cli] session deleted").count(), 1, "{output}");
        assert!(
        output.contains(
            "  /session — switch, list, or delete sessions\n    /session sw <session_id>\n    /session ls\n"
        ),
        "{output}"
    );
        assert!(!output.contains("/sessions"), "{output}");
        assert!(!output.contains("/switch"), "{output}");
        assert!(!output.contains("/close"), "{output}");
    }
}

#[tokio::test]
async fn known_session_delete_skips_unrelated_store_listing_failure() {
    let scope = scope_with(&CliConfig::default());
    let controller = install_controller(&scope);
    let session = controller
        .create_session(
            test_operation(&scope),
            Some("known".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        )
        .await
        .expect("known session creates")
        .outcome;
    let unrelated = SessionMeta {
        session_id: SessionId::new("unrelated-b"),
        title: Some("unrelated".to_string()),
        created_at_ms: 1,
        directory: None,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: serde_json::Map::new(),
    };
    let store = install_session_store(&scope, vec![session.clone(), unrelated]);
    let mut deleted = scope
        .event_bus()
        .subscribe(&topics::SESSION_DELETED, ScopeFilter::All)
        .expect("session deletion topic subscribes");
    let mut messages = scope
        .event_bus()
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("operation message topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    store.fail_listing();
    let command = format!("/session rm {} confirm", session.session_id.0);
    send_line_with_prompt(&mut terminal, &command).await;

    let event = tokio::time::timeout(WAIT, deleted.recv())
        .await
        .expect("confirmed deletion event publishes")
        .expect("deletion subscriber stays open");
    let operation_id = event
        .payload
        .operation_id
        .clone()
        .expect("deletion event retains its controller operation");
    let message = tokio::time::timeout(WAIT, messages.recv())
        .await
        .expect("delete operation message publishes")
        .expect("operation message subscriber stays open");
    assert_eq!(message.payload.operation_id.as_ref(), Some(&operation_id));
    assert_eq!(message.payload.status, ActivityStatus::Succeeded);
    assert_eq!(message.payload.kind, operation_message_kinds::SESSION_DELETE);
    assert_eq!(message.payload.content, "session deleted");
    assert_eq!(message.payload.source.kind(), "plain");
    assert_eq!(event.payload.session_id, session.session_id.clone());
    assert_eq!(
        controller.deleted_calls(),
        vec![(operation_id.clone(), session.session_id.clone())]
    );

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert_eq!(output.matches("[you · cli] session deleted").count(), 1, "{output}");
}
#[tokio::test]
async fn quoted_switch_is_decoded_once_and_malformed_commands_do_not_submit_or_change_focus() {
    let scope = scope_with(&CliConfig::default());
    let controller = install_controller(&scope);
    controller
        .create_session(
            test_operation(&scope),
            Some("first".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        )
        .await
        .expect("first session creates");
    controller
        .create_session(
            test_operation(&scope),
            Some("second".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        )
        .await
        .expect("second session creates");
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/session sw \"s-2\"").await;
    terminal.wait_for("focused session s-2").await;
    terminal.send_line("/session sw s-").await;
    terminal.wait_for("failed to focus session s-").await;
    terminal.send_line("/session sw \"s-1").await;
    terminal.send_line("prompt after malformed command").await;

    let submitted = tokio::time::timeout(WAIT, submitted.recv())
        .await
        .expect("the valid prompt is submitted")
        .expect("submitted channel is open");
    assert_eq!(submitted.payload.session_id, SessionId::new("s-2"));
    assert_eq!(submitted.payload.input, "prompt after malformed command");
    assert!(controller.closed_calls().is_empty());

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert!(!output.contains("focused session s-1"), "{output}");
}

#[tokio::test]
async fn plain_mode_does_not_read_or_write_tui_focus_state() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("frontend-cli-state.json");
    let corrupt = "private malformed state";
    std::fs::write(&path, corrupt).expect("fixture writes");
    let config = CliConfig { local_state_dir: directory.path().to_path_buf(), ..CliConfig::default() };
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    controller
        .create_session(test_operation(&scope), None, Vec::new(), BTreeMap::new(), None, None)
        .await
        .expect("first session");
    controller
        .create_session(test_operation(&scope), None, Vec::new(), BTreeMap::new(), None, None)
        .await
        .expect("second session");
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/session sw s-2").await;
    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert!(output.contains("focused session s-2"), "{output}");
    assert!(!output.contains("local state"), "{output}");
    assert_eq!(std::fs::read_to_string(path).expect("fixture remains"), corrupt);
}

#[tokio::test]
async fn persisted_sessions_stay_unfocused_until_attached_by_switch() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    let meta = SessionMeta {
        session_id: SessionId::new("persisted-1"),
        title: Some("persisted".to_string()),
        created_at_ms: 1,
        directory: None,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: serde_json::Map::new(),
    };
    controller.add_stored_session(meta.clone());
    let store = install_session_store(&scope, vec![meta.clone()]);

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;

    terminal.send_line("/session ls all").await;
    terminal.wait_for(&meta.session_id.0).await;
    terminal.send_line("/session sw persisted-1").await;
    terminal.wait_for("focused session persisted-1").await;
    terminal.send_line("/exit").await;

    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");
    let directory_label = rcode_protocol::session_directory_label(None);
    assert!(output.contains(&directory_label), "{output}");
    assert!(output.contains(&meta.session_id.0), "{output}");
    assert_eq!(store.list_calls(), 2, "startup and /session ls read the store");
    assert_eq!(controller.attached_calls(), vec![SessionId::new("persisted-1")]);
}

#[tokio::test]
async fn local_session_listing_refreshes_persisted_state_without_attaching() {
    let scope = scope_with(&CliConfig::default());
    let controller = install_controller(&scope);
    let meta = SessionMeta {
        session_id: SessionId::new("persisted-2"),
        title: Some("persisted".to_string()),
        created_at_ms: 1,
        directory: None,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: serde_json::Map::new(),
    };
    let store = install_session_store(&scope, vec![meta.clone()]);

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    send_line_with_prompt(&mut terminal, "/session ls all").await;
    terminal.send_line("/exit").await;

    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");

    assert!(output.contains(&meta.session_id.0), "{output}");
    assert_eq!(store.list_calls(), 2, "startup and local listing refresh the store");
    assert!(controller.attached_calls().is_empty());
    assert!(controller.deleted_calls().is_empty());
}
#[tokio::test]
async fn local_session_listing_discovers_controller_private_store_without_session_store() {
    let scope = scope_with(&CliConfig::default());
    let controller = install_controller(&scope);
    let meta = SessionMeta {
        session_id: SessionId::new("private-session-123456789"),
        title: Some("private".to_string()),
        created_at_ms: 1,
        directory: None,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: serde_json::Map::new(),
    };
    controller.add_stored_session(meta.clone());

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/session ls all").await;
    terminal.wait_for(&meta.session_id.0).await;
    terminal.send_line("/exit").await;

    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");

    assert!(output.contains(&meta.session_id.0), "{output}");
    assert!(controller.attached_calls().is_empty());
}
#[tokio::test]
async fn session_listing_uses_preferred_directory_and_escaped_full_ids() {
    let root = tempfile::tempdir().expect("temporary directory");
    let directory_a = root.path().join("directory-a");
    let directory_b = root.path().join("directory-b");
    std::fs::create_dir_all(&directory_a).expect("first session directory");
    std::fs::create_dir_all(&directory_b).expect("second session directory");
    let directory_a = directory_a.canonicalize().expect("first directory canonicalizes");
    let directory_b = directory_b.canonicalize().expect("second directory canonicalizes");
    let scope = scope_with(&CliConfig::default());
    let controller = install_controller(&scope);
    let sessions = vec![
        SessionMeta {
            session_id: SessionId::new("session-alpha-123456789"),
            title: Some("alpha{bold}".to_string()),
            created_at_ms: 1,
            directory: Some(directory_a.clone()),
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        },
        SessionMeta {
            session_id: SessionId::new("session-beta-987654321"),
            title: Some("beta".to_string()),
            created_at_ms: 1,
            directory: Some(directory_b.clone()),
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        },
        SessionMeta {
            session_id: SessionId::new("session-unknown-192837465"),
            title: Some("unknown".to_string()),
            created_at_ms: 1,
            directory: None,
            tags: Vec::new(),
            metadata: BTreeMap::new(),
            extra: serde_json::Map::new(),
        },
    ];
    controller.state.lock().expect("controller lock").sessions = sessions.clone();
    let directory_a_label =
        rcode_protocol::session_directory_label(Some(directory_a.as_path()));
    let directory_b_label =
        rcode_protocol::session_directory_label(Some(directory_b.as_path()));
    let unknown_label = rcode_protocol::session_directory_label(None);
    let full_a = sessions[0].session_id.0.clone();
    let full_b = sessions[1].session_id.0.clone();
    let full_unknown = sessions[2].session_id.0.clone();

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    let before_current = terminal.output.len();
    send_line_with_prompt(&mut terminal, "/session ls").await;
    let current = terminal.output[before_current..].to_string();
    assert!(current.contains(&directory_a_label), "{current}");
    assert!(current.contains(&full_a), "{current}");
    assert!(current.contains("alpha{bold}"), "{current}");
    assert!(!current.contains(&directory_b_label), "{current}");
    assert!(!current.contains(&full_b), "{current}");
    assert!(!current.contains(&full_unknown), "{current}");

    let before_all = terminal.output.len();
    send_line_with_prompt(&mut terminal, "/session ls all").await;
    let all = terminal.output[before_all..].to_string();
    assert!(all.contains(&directory_a_label), "{all}");
    assert!(all.contains(&directory_b_label), "{all}");
    assert!(all.contains(&unknown_label), "{all}");
    assert!(all.contains(&full_a), "{all}");
    assert!(all.contains(&full_b), "{all}");
    assert!(all.contains(&full_unknown), "{all}");

    send_line_with_prompt(
        &mut terminal,
        "/session sw session-beta-987654321",
    )
    .await;
    let before_preferred = terminal.output.len();
    send_line_with_prompt(&mut terminal, "/session ls").await;
    let preferred = terminal.output[before_preferred..].to_string();
    assert!(preferred.contains(&directory_b_label), "{preferred}");
    assert!(preferred.contains(&full_b), "{preferred}");
    assert!(!preferred.contains(&directory_a_label), "{preferred}");
    assert!(!preferred.contains(&full_a), "{preferred}");
    assert!(!preferred.contains(&full_unknown), "{preferred}");
    assert!(controller.attached_calls().is_empty());

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn registered_new_focuses_and_submits_to_created_session() {
    let scope = scope_with(&CliConfig::default());
    let controller = install_controller(&scope);
    let a = controller
        .create_session(
            test_operation(&scope),
            Some("alpha".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        )
        .await
        .expect("initial session creates")
        .outcome;
    install_new_session_registry(&scope, false);
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");
    let mut creation_events = scope
        .event_bus()
        .subscribe(&topics::SESSION_CREATED, ScopeFilter::All)
        .expect("session creation topic subscribes");
    let mut messages = scope
        .event_bus()
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("operation message topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/new beta").await;
    terminal.wait_for("[you · cli] created session s-2").await;
    let event = tokio::time::timeout(WAIT, creation_events.recv())
        .await
        .expect("registered creation event publishes")
        .expect("creation subscriber stays open");
    let message = tokio::time::timeout(WAIT, messages.recv())
        .await
        .expect("registered creation message publishes")
        .expect("operation message subscriber stays open");
    assert_eq!(message.payload.operation_id, event.payload.operation_id);
    assert_eq!(message.payload.status, ActivityStatus::Succeeded);
    assert_eq!(message.payload.content, "created session s-2");
    assert_eq!(message.payload.source.kind(), "plain");
    terminal.send_line("target created session").await;

    let submitted = tokio::time::timeout(WAIT, submitted.recv())
        .await
        .expect("submission is published")
        .expect("submitted channel is open");
    assert_eq!(submitted.payload.session_id, SessionId::new("s-2"));
    assert_eq!(submitted.payload.input, "target created session");
    assert_ne!(a.session_id, submitted.payload.session_id);

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
    let output = terminal.drain().await;
    assert_eq!(output.matches("[you · cli] created session s-2").count(), 1, "{output}");
    assert!(!output.contains("registered new session s-2"), "{output}");
}

#[tokio::test]
async fn registered_new_creation_error_keeps_previous_focus() {
    let scope = scope_with(&CliConfig::default());
    let controller = install_controller(&scope);
    let a = controller
        .create_session(
            test_operation(&scope),
            Some("alpha".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        )
        .await
        .expect("initial session creates")
        .outcome;
    install_new_session_registry(&scope, true);
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");
    let mut messages = scope
        .event_bus()
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("operation message topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/new beta").await;
    terminal.wait_for("[you · cli] session creation failed").await;
    let message = tokio::time::timeout(WAIT, messages.recv())
        .await
        .expect("failed creation message publishes")
        .expect("operation message subscriber stays open");
    assert!(message.payload.operation_id.is_some());
    assert_eq!(message.payload.status, ActivityStatus::Failed);
    assert_eq!(message.payload.content, "session creation failed");
    assert_eq!(message.payload.source.kind(), "plain");
    terminal.send_line("still on previous session").await;

    let submitted = tokio::time::timeout(WAIT, submitted.recv())
        .await
        .expect("submission is published")
        .expect("submitted channel is open");
    assert_eq!(submitted.payload.session_id, a.session_id);
    assert_eq!(submitted.payload.input, "still on previous session");
    assert!(controller.attached_calls().is_empty());

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
    let output = terminal.drain().await;
    assert_eq!(output.matches("[you · cli] session creation failed").count(), 1, "{output}");
}

// --- CLI-API-06: session model updates ---

#[tokio::test]
async fn model_command_displays_and_updates_session_overrides() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;

    for line in [
        "/new model",
        "/model",
        "/model openai/gpt-4.1:high openai/o3:default anthropic/claude-sonnet-4:default",
        "/model",
        "/model fallbacks anthropic/claude-sonnet-4:default,openai/o3:default",
        "/model",
        "/model fallbacks clear",
        "/model",
        "/model fallbacks reset",
        "/model",
        "/model openai/gpt-4.1:default",
        "/model",
        "/model reset",
        "/model",
        "/exit",
    ] {
        terminal.send_line(line).await;
    }

    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");

    assert!(output.contains("model: (unset)"), "{output}");
    assert!(output.contains("model_fallbacks: (unset)"), "{output}");
    assert!(output.contains("model: openai/gpt-4.1:high"), "{output}");
    assert!(
        output.contains("model_fallbacks: openai/o3:default,anthropic/claude-sonnet-4:default"),
        "{output}"
    );
    assert!(
        output.contains("model_fallbacks: anthropic/claude-sonnet-4:default,openai/o3:default"),
        "{output}"
    );
    assert!(output.contains("model_fallbacks: (empty)"), "{output}");
    assert!(output.contains("model: openai/gpt-4o-mini:default"), "{output}");
    assert_eq!(output.matches("[you · cli] model settings updated").count(), 6, "{output}");
    let model_feedback_lines = output
        .lines()
        .filter(|line| line.contains("[you · cli] model settings updated"))
        .collect::<Vec<_>>();
    assert_eq!(model_feedback_lines.len(), 6, "{output}");
    assert!(
        model_feedback_lines
            .iter()
            .all(|line| line.trim_end().ends_with("[you · cli] model settings updated")),
        "{output}"
    );
    for command_result in [
        "updated model configuration",
        "updated model fallbacks",
        "cleared model fallbacks",
        "reset model overrides",
    ] {
        assert!(!output.contains(command_result), "{output}");
    }
    assert!(output.contains("usage: /model"), "{output}");
    let sessions = controller
        .list_active_sessions()
        .await
        .expect("controller lists sessions");
    assert_eq!(sessions.len(), 1);
    assert_eq!(
        sessions[0]
            .metadata
            .get(session_metadata_keys::MODEL)
            .map(String::as_str),
        Some("openai/gpt-4o-mini:default")
    );
    assert_eq!(
        sessions[0]
            .metadata
            .get(session_metadata_keys::MODEL_FALLBACKS)
            .map(String::as_str),
        Some("")
    );
}

#[tokio::test]
async fn model_command_rejects_invalid_specs_without_updating_metadata() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;

    for line in [
        "/new model",
        "/model not-a-model",
        "/model openai/gpt-4.1",
        "/model openai/gpt-4.1:default not-a-model",
        "/model fallbacks openai/o3:default,not-a-model",
        "/exit",
    ] {
        terminal.send_line(line).await;
    }

    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");

    assert!(output.matches("invalid model specification").count() >= 3, "{output}");
    let sessions = controller
        .list_active_sessions()
        .await
        .expect("controller lists sessions");
    assert_eq!(sessions.len(), 1);
    assert!(sessions[0].metadata.is_empty());
}

#[tokio::test]
async fn model_command_reports_missing_focus_and_controller() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    let mut operation_messages = scope
        .event_bus()
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("operation message topic subscribes");
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;

    terminal.send_line("/model").await;
    terminal.wait_for("no session is focused").await;

    let mut metadata = BTreeMap::new();
    metadata.insert(
        session_metadata_keys::MODEL.to_string(),
        "openai/gpt-4.1:default".to_string(),
    );
    publish(
        &scope,
        &topics::SESSION_CREATED,
        SessionCreatedEvent {
            meta: SessionMeta {
                session_id: SessionId::new("s-unmanaged"),
                title: Some("external".to_string()),
                directory: None,
                created_at_ms: 1,
                tags: Vec::new(),
                metadata,
                extra: serde_json::Map::new(),
            },
            scope_id: scope.id(),
            operation_id: None,
        },
    )
    .await;
    terminal.send_line("/session sw s-unmanaged").await;
    terminal.wait_for("focused session s-unmanaged").await;
    terminal.send_line("/model").await;
    terminal
        .wait_for("session s-unmanaged model: openai/gpt-4.1:default")
        .await;
    terminal.send_line("/model anthropic/claude-sonnet-4:default").await;
    terminal.wait_for("session controller unavailable").await;
    let message = tokio::time::timeout(WAIT, operation_messages.recv())
        .await
        .expect("model operation message publishes")
        .expect("operation message channel stays open");
    assert_eq!(
        message.payload.kind,
        operation_message_kinds::SESSION_MODEL_UPDATE
    );
    terminal.send_line("/exit").await;

    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

// Spec: CLI-API-03, CLI-API-06
#[tokio::test]
async fn metadata_update_events_refresh_the_focused_session_model() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    install_session_store(&scope, Vec::new());
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/new model").await;
    terminal.wait_for("[you · cli] created session s-1").await;

    let patch = SessionModelPatch {
        primary: ModelFieldPatch::Set(
            ModelSpec::parse("anthropic/claude-sonnet-4:low")
                .expect("primary model spec parses"),
        ),
        fallbacks: ModelFieldPatch::Set(
            ModelSpec::parse_list("openai/o3:default").expect("fallback model specs parse"),
        ),
    };
    let updated = controller
        .patch_session_model(test_operation(&scope), &SessionId::new("s-1"), patch)
        .await
        .expect("controller patches session model");
    assert!(updated.outcome.changed);
    terminal.send_line("/model").await;
    terminal
        .wait_for("model: anthropic/claude-sonnet-4:low")
        .await;
    terminal.wait_for("model_fallbacks: openai/o3:default").await;
    terminal.send_line("/exit").await;

    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn eof_exits_gracefully_and_requests_root_shutdown() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    let (io, terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    let mut terminal = terminal;
    terminal.wait_for(PROMPT).await;
    drop(terminal.input);
    finish_run(handle).await;
    assert!(scope.shutdown_signal().is_cancelled());
    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn root_cancellation_ends_the_interactive_loop() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    scope.cancel();
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

// --- CLI-ACC-02: turn synchronization and session isolation ---

#[tokio::test]
async fn submits_focused_turn_and_isolates_background_events() {
    let mut config = CliConfig::default();
    config.show_tool_output = true;
    config.show_subagent_tree = true;
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    // The controller inherits the default live-status method, so this discovered session has
    // no scope binding.
    controller
        .create_session(
            test_operation(&scope),
            Some("startup".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        )
        .await
        .expect("startup live session creates");
    let mut submissions = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;

    terminal.send_line("/new beta").await;
    terminal.wait_for("[you · cli] created session s-2").await;
    terminal.send_line("/session sw s-1").await;
    terminal.wait_for("focused session s-1").await;
    terminal.send_line("hello").await;

    let submitted = tokio::time::timeout(WAIT, submissions.recv())
        .await
        .expect("submission is published")
        .expect("submitted channel is open");
    let submitted = submitted.payload.clone();
    assert_eq!(submitted.session_id, SessionId::new("s-1"));
    assert_eq!(submitted.input, "hello");
    assert_eq!(submitted.source_frontend, "frontend_cli");
    let turn_id = submitted.turn_id.clone();
    terminal.drain_available();
    let prompts_before = terminal.occurrences(PROMPT);

    let session_one = SessionId::new("s-1");
    let session_two = SessionId::new("s-2");
    let session_one_root = root_agent_id(&session_one);
    let session_two_root = root_agent_id(&session_two);
    let root_tool_scope = root_tool_publisher_scope(&scope, &session_one);
    let background_tool_scope = root_tool_publisher_scope(&scope, &session_two);

    publish(
        &scope,
        &topics::LLM_RESPONSE_CHUNK,
        rcode_protocol::LlmResponseChunkEvent {
            session_id: session_two.clone(),
            agent_id: AgentId::new("agent-2"),
            llm_call_id: None,
            turn_id: TurnId::new("background-turn"),
            delta: "background-delta ".to_string(),
        },
    )
    .await;
    publish(
        &scope,
        &topics::LLM_RESPONSE_CHUNK,
        rcode_protocol::LlmResponseChunkEvent {
            session_id: session_one.clone(),
            agent_id: AgentId::new("agent-1"),
            turn_id: turn_id.clone(),
            llm_call_id: None,
            delta: "focused-delta ".to_string(),
        },
    )
    .await;
    terminal.wait_for("focused-delta").await;
    assert_eq!(
        terminal.occurrences(PROMPT),
        prompts_before,
        "no prompt is rendered while the turn is running"
    );

    let root_agent = session_one_root.clone();
    let mut first_started = tool_presentation_fixture(
        &session_one,
        &root_agent,
        &turn_id,
        "execution-read-first",
        "repeated-call-id",
        "read",
    );
    first_started.mode = ToolPresentationMode::Inline;
    first_started.summary = "reading first result".to_string();
    first_started.preview = Some(ToolPreview {
        title: "Read".to_string(),
        message: "first-preview-body".to_string(),
        max_lines: 2,
        kind: ToolPreviewKind::Tool,
    });
    publish(
        &root_tool_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        first_started.clone(),
    )
    .await;

    let mut second_started = tool_presentation_fixture(
        &session_one,
        &root_agent,
        &turn_id,
        "execution-read-second",
        "repeated-call-id",
        "read",
    );
    second_started.mode = ToolPresentationMode::Inline;
    second_started.summary = "reading second result".to_string();
    second_started.preview = Some(ToolPreview {
        title: "Read".to_string(),
        message: "second-preview-body".to_string(),
        max_lines: 2,
        kind: ToolPreviewKind::Tool,
    });
    publish(
        &root_tool_scope,
        &topics::TOOL_PRESENTATION_STARTED,
        second_started.clone(),
    )
    .await;

    let mut second_completed = second_started;
    second_completed.revision = 1;
    second_completed.status = ToolPresentationStatus::Succeeded;
    second_completed.summary = "second result".to_string();
    second_completed.content = Some("second-tool-data".to_string());
    second_completed.preview = None;
    second_completed.result_markdown = Some("**second-result-markdown**".to_string());
    second_completed.duration_ms = Some(7);
    publish(
        &root_tool_scope,
        &topics::TOOL_PRESENTATION_COMPLETED,
        second_completed,
    )
    .await;

    let mut first_completed = first_started;
    first_completed.revision = 1;
    first_completed.status = ToolPresentationStatus::Succeeded;
    first_completed.summary = "first result".to_string();
    first_completed.content = Some("first-tool-data".to_string());
    first_completed.preview = None;
    first_completed.result_markdown = Some("**first-result-markdown**".to_string());
    first_completed.duration_ms = Some(3);
    publish(
        &root_tool_scope,
        &topics::TOOL_PRESENTATION_COMPLETED,
        first_completed,
    )
    .await;


    let child_agent = AgentId::new("child-1");
    publish(
        &scope,
        &topics::AGENT_SUBAGENT_SPAWNED,
        SubagentSpawnedEvent {
            session_id: session_one.clone(),
            parent_agent_id: root_agent.clone(),
            child_agent_id: child_agent.clone(),
            depth: 0,
            context_mode: ContextMode::Isolated,
            task_summary: "inspect".to_string(),
            operation_id: None,
        },
    )
    .await;
    publish_output_barrier(&scope, &mut terminal, "child-registration-barrier").await;
    let mut child_tool = tool_presentation_fixture(
        &session_one,
        &child_agent,
        &turn_id,
        "execution-child-tool",
        "child-call",
        "child_secret_tool",
    );
    child_tool.is_root = false;
    child_tool.parent_execution_id = Some("execution-read-first".to_string());
    child_tool.mode = ToolPresentationMode::Inline;
    child_tool.revision = 1;
    child_tool.status = ToolPresentationStatus::Succeeded;
    child_tool.content = Some("child-private-tool-data".to_string());
    let child_tool_scope = child_tool_publisher_scope(&scope, &session_one, &child_agent);
    publish(
        &child_tool_scope,
        &topics::TOOL_PRESENTATION_COMPLETED,
        child_tool,
    )
    .await;
    let forged_root_scope =
        forged_child_root_publisher_scope(&scope, &session_one, &child_agent);
    let mut forged_root_tool = tool_presentation_fixture(
        &session_one,
        &root_agent,
        &turn_id,
        "execution-child-forged-root",
        "child-forged-call",
        "forged_root_tool",
    );
    forged_root_tool.is_root = true;
    forged_root_tool.mode = ToolPresentationMode::Inline;
    forged_root_tool.revision = 1;
    forged_root_tool.status = ToolPresentationStatus::Succeeded;
    forged_root_tool.summary = "forged root summary".to_string();
    forged_root_tool.content = Some("child-forged-root-data".to_string());
    publish(
        &forged_root_scope,
        &topics::TOOL_PRESENTATION_COMPLETED,
        forged_root_tool,
    )
    .await;

    publish(
        &child_tool_scope,
        &topics::LLM_RESPONSE_CHUNK,
        rcode_protocol::LlmResponseChunkEvent {
            session_id: session_one.clone(),
            agent_id: child_agent,
            turn_id: turn_id.clone(),
            llm_call_id: None,
            delta: "child-private-answer".to_string(),
        },
    )
    .await;
    let mut background_tool = tool_presentation_fixture(
        &session_two,
        &session_two_root,
        &TurnId::new("background-turn"),
        "execution-background",
        "background-call",
        "background_tool",
    );
    background_tool.mode = ToolPresentationMode::Inline;
    background_tool.revision = 1;
    background_tool.status = ToolPresentationStatus::Succeeded;
    background_tool.content = Some("background-tool-data".to_string());
    publish(
        &background_tool_scope,
        &topics::TOOL_PRESENTATION_COMPLETED,
        background_tool,
    )
    .await;

    let mut failed_tool = tool_presentation_fixture(
        &session_one,
        &root_agent,
        &turn_id,
        "execution-failed-write",
        "failed-write-call",
        "write",
    );
    failed_tool.mode = ToolPresentationMode::Inline;
    failed_tool.revision = 1;
    failed_tool.status = ToolPresentationStatus::Failed;
    failed_tool.summary = "write rejected".to_string();
    failed_tool.content = Some("permission denied".to_string());
    failed_tool.duration_ms = Some(4);
    publish(
        &root_tool_scope,
        &topics::TOOL_PRESENTATION_COMPLETED,
        failed_tool,
    )
    .await;
    publish_output_barrier(&scope, &mut terminal, "tool-presentation-barrier").await;
    terminal
        .wait_for("[tool] read ok (7 ms) · second result")
        .await;
    terminal
        .wait_for("[tool] read ok (3 ms) · first result")
        .await;

    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(&session_one, &turn_id, TurnCompletionStatus::Completed, None, None),
    )
    .await;
    terminal
        .wait_for_occurrences(PROMPT, prompts_before + 1)
        .await;
    terminal.send_line("second prompt").await;
    let second_submission = tokio::time::timeout(WAIT, submissions.recv())
        .await
        .expect("the completed session accepts another prompt")
        .expect("submitted channel is open")
        .payload
        .clone();
    assert_eq!(second_submission.session_id, session_one);
    assert_eq!(second_submission.input, "second prompt");
    assert_ne!(second_submission.turn_id, turn_id);
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &session_one,
            &second_submission.turn_id,
            TurnCompletionStatus::Completed,
            None,
            None,
        ),
    )
    .await;
    terminal
        .wait_for_occurrences(PROMPT, prompts_before + 2)
        .await;


    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");

    assert!(output.contains("focused-delta"), "{output}");
    assert!(!output.contains("background-delta"), "{output}");
    assert_eq!(
        output.matches("[tool] read started").count(),
        2,
        "each root execution prints one start line: {output}"
    );
    assert!(
        output.contains("[tool] read ok (7 ms) · second result")
            && output.contains("[tool] read ok (3 ms) · first result"),
        "interleaved root executions retain their own terminal summaries: {output}"
    );
    for leaked in [
        "first-tool-data",
        "second-tool-data",
        "first-preview-body",
        "second-preview-body",
        "first-result-markdown",
        "second-result-markdown",
        "child-private-tool-data",
        "child-private-answer",
        "child secret tool",
        "child-forged-root-data",
        "forged root summary",
        "forged root tool",
        "background-tool-data",
        "background tool",
        "permission denied",
    ] {
        assert!(!output.contains(leaked), "{leaked} leaked into: {output}");
    }
    assert!(
        output.contains("[tool] write error · write rejected"),
        "failed tool presentations retain their concise failure notice: {output}"
    );
}


#[tokio::test]
async fn plain_tools_command_lists_body_free_presentations_and_inspects_details() {
    let config = CliConfig {
        show_tool_output: false,
        ..CliConfig::default()
    };
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    controller
        .create_session(
            test_operation(&scope),
            Some("tools".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        )
        .await
        .expect("tool-inspection session creates");

    let session_id = SessionId::new("s-1");
    let mut presentation = tool_presentation_fixture(
        &session_id,
        &root_agent_id(&session_id),
        &TurnId::new("tool-turn"),
        "execution-inspect",
        "call-inspect",
        "read",
    );
    presentation.title = "Read file".to_string();
    presentation.summary = "result captured".to_string();
    presentation.status = ToolPresentationStatus::Succeeded;
    presentation.revision = 1;
    presentation.content = Some("private tool result body".to_string());
    presentation.preview = Some(ToolPreview {
        title: "Inspecting".to_string(),
        message: "private preview body".to_string(),
        max_lines: 2,
        kind: ToolPreviewKind::Status,
    });
    presentation.result_markdown = Some("**private result markdown**".to_string());
    presentation.duration_ms = Some(9);
    let mut report = tool_presentation_fixture(
        &session_id,
        &root_agent_id(&session_id),
        &TurnId::new("tool-turn"),
        "bgtask-report:task-1@execution-report",
        "call-report",
        "spawn_subagent",
    );
    report.title = "Background task".to_string();
    report.summary = "succeeded".to_string();
    report.status = ToolPresentationStatus::Succeeded;
    report.revision = 1;
    report.content = Some("REPORT TRUE RESULT".to_string());
    report.duration_ms = Some(12);
    controller.set_tool_presentations(vec![presentation, report]);

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/tools").await;
    terminal.wait_for("execution-inspect").await;
    terminal.drain_available();
    assert!(terminal.output.contains("Read file · succeeded · collapsible"));
    assert!(
        terminal.output.contains(
            "bgtask-report:task-1@execution-report · Background task · succeeded · collapsible · 12 ms"
        ),
        "the /tools list includes report presentations: {}",
        terminal.output
    );
    for body_leak in [
        "private tool result body",
        "private preview body",
        "private result markdown",
        "REPORT TRUE RESULT",
        "bgtask_report",
    ] {
        assert!(
            !terminal.output.contains(body_leak),
            "the /tools list must not include presentation detail: {}",
            terminal.output
        );
    }

    terminal.send_line("/tools execution-inspect").await;
    terminal.wait_for("private tool result body").await;
    terminal
        .send_line("/tools bgtask-report:task-1@execution-report")
        .await;
    terminal.wait_for("REPORT TRUE RESULT").await;
    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert!(output.contains("content:\nprivate tool result body"), "{output}");
    assert!(
        output.contains("preview: Inspecting\npreview message:\nprivate preview body"),
        "explicit /tools inspection exposes live preview detail: {output}"
    );
    assert!(
        output.contains("result markdown:\n**private result markdown**"),
        "explicit /tools inspection exposes result Markdown: {output}"
    );
    assert!(
        output.contains("Background task") && output.contains("content:\nREPORT TRUE RESULT"),
        "explicit /tools inspection exposes the report presentation: {output}"
    );
    assert!(!output.contains("bgtask_report"), "{output}");
    assert!(!output.contains("{\"bgtask\""), "{output}");
}

#[tokio::test]
async fn plain_live_report_presentation_renders_once_without_private_body() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    install_controller(&scope);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/new alpha").await;
    terminal.wait_for("[you · cli] created session s-1").await;
    terminal.drain_available();

    let session_id = SessionId::new("s-1");
    let root_scope = root_tool_publisher_scope(&scope, &session_id);
    let mut report = tool_presentation_fixture(
        &session_id,
        &root_agent_id(&session_id),
        &TurnId::new("tool-turn"),
        "bgtask-report:task-1@exec-origin",
        "call-origin",
        "spawn_subagent",
    );
    report.title = "Background task".to_string();
    report.status = ToolPresentationStatus::Succeeded;
    report.revision = 1;
    report.summary = "succeeded".to_string();
    report.content = Some("REPORT TRUE RESULT".to_string());
    report.duration_ms = Some(12);
    publish(&root_scope, &topics::TOOL_PRESENTATION_COMPLETED, report).await;

    publish_output_barrier(&scope, &mut terminal, "live-report-barrier").await;
    terminal
        .wait_for("[tool] Background task ok (12 ms)")
        .await;
    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert_eq!(
        output.matches("[tool] Background task ok (12 ms)").count(),
        1,
        "live report renders one terminal summary: {output}"
    );
    assert_eq!(
        output.matches("[tool] Background task started").count(),
        0,
        "the terminal report does not replay a start row: {output}"
    );
    for leaked in ["REPORT TRUE RESULT", "bgtask_report"] {
        assert!(!output.contains(leaked), "{leaked} leaked into: {output}");
    }
}

#[tokio::test]
async fn plain_tool_presentations_suppress_repeated_starts_and_hide_failed_collapsible_body() {
    let mut config = CliConfig::default();
    config.show_tool_output = true;
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/new alpha").await;
    terminal.wait_for("[you · cli] created session s-1").await;
    terminal.drain_available();

    let session_id = SessionId::new("s-1");
    let agent_id = root_agent_id(&session_id);
    let turn_id = TurnId::new("tool-turn");
    let tool_scope = root_tool_publisher_scope(&scope, &session_id);
    let mut stream_tool = tool_presentation_fixture(
        &session_id,
        &agent_id,
        &turn_id,
        "execution-stream",
        "call-stream",
        "stream_tool",
    );
    stream_tool.mode = ToolPresentationMode::Stream;
    stream_tool.status = ToolPresentationStatus::Running;
    stream_tool.revision = 0;
    publish(&tool_scope, &topics::TOOL_PRESENTATION_STARTED, stream_tool.clone()).await;
    for revision in 1..3 {
        let mut update = stream_tool.clone();
        update.revision = revision;
        update.preview = Some(ToolPreview {
            title: "Stream".to_string(),
            message: "preview body should stay out of Plain output".to_string(),
            max_lines: 2,
            kind: ToolPreviewKind::Tool,
        });
        publish(&tool_scope, &topics::TOOL_PRESENTATION_UPDATED, update).await;
    }
    let mut completed = stream_tool;
    completed.revision = 3;
    completed.status = ToolPresentationStatus::Succeeded;
    completed.summary = "stream complete".to_string();
    completed.content = Some("stream final body".to_string());
    completed.preview = None;
    completed.result_markdown = Some("**stream result markdown**".to_string());
    completed.duration_ms = Some(12);
    publish(&tool_scope, &topics::TOOL_PRESENTATION_COMPLETED, completed).await;

    let mut failed_collapsible = tool_presentation_fixture(
        &session_id,
        &agent_id,
        &turn_id,
        "execution-failed-collapsible",
        "call-failed-collapsible",
        "write",
    );
    failed_collapsible.mode = ToolPresentationMode::Collapsible;
    failed_collapsible.revision = 1;
    failed_collapsible.status = ToolPresentationStatus::Failed;
    failed_collapsible.summary = "write rejected".to_string();
    failed_collapsible.content = Some("collapsible secret body".to_string());
    failed_collapsible.result_markdown = Some("**failed result markdown**".to_string());
    failed_collapsible.duration_ms = Some(4);
    controller.set_tool_presentations(vec![failed_collapsible.clone()]);
    publish(
        &tool_scope,
        &topics::TOOL_PRESENTATION_COMPLETED,
        failed_collapsible,
    )
    .await;

    let forged_child_agent = AgentId::new("child-forged-root");
    let forged_root_scope =
        forged_child_root_publisher_scope(&scope, &session_id, &forged_child_agent);
    let mut forged_root = tool_presentation_fixture(
        &session_id,
        &agent_id,
        &turn_id,
        "execution-forged-root",
        "call-forged-root",
        "forged_root_tool",
    );
    forged_root.is_root = true;
    forged_root.mode = ToolPresentationMode::Inline;
    forged_root.revision = 1;
    forged_root.status = ToolPresentationStatus::Succeeded;
    forged_root.summary = "forged root summary".to_string();
    forged_root.content = Some("child-forged-root-body".to_string());
    forged_root.duration_ms = Some(1);
    publish(
        &forged_root_scope,
        &topics::TOOL_PRESENTATION_COMPLETED,
        forged_root,
    )
    .await;

    publish_output_barrier(&scope, &mut terminal, "tool-presentation-regression-barrier").await;
    terminal
        .wait_for("[tool] stream tool ok (12 ms) · stream complete")
        .await;
    terminal.drain_available();
    assert_eq!(
        terminal.occurrences("[tool] stream tool started"),
        1,
        "repeated Plain starts collapse to one line: {}",
        terminal.output
    );
    assert!(
        terminal.output.contains("[tool] write error · write rejected"),
        "failed collapsible keeps its concise failure notice: {}",
        terminal.output
    );
    for leaked in [
        "stream final body",
        "preview body should stay out of Plain output",
        "stream result markdown",
        "collapsible secret body",
        "child-forged-root-body",
        "forged root summary",
        "forged root tool",
    ] {
        assert!(
            !terminal.output.contains(leaked),
            "{leaked} leaked into plain transcript: {}",
            terminal.output
        );
    }
    assert!(
        !terminal.output.contains("failed result markdown"),
        "failed collapsible markdown stays out of plain transcript: {}",
        terminal.output
    );

    terminal
        .send_line("/tools execution-failed-collapsible")
        .await;
    terminal.wait_for("collapsible secret body").await;
    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert!(
        output.contains("content:\ncollapsible secret body"),
        "explicit /tools inspection exposes the failed body: {output}"
    );
    assert!(
        output.contains("result markdown:\n**failed result markdown**"),
        "explicit /tools inspection exposes result Markdown: {output}"
    );
}
#[tokio::test]
async fn failed_turn_renders_the_error_and_restores_the_prompt() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    install_controller(&scope);
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/new alpha").await;
    terminal.wait_for("[you · cli] created session s-1").await;

    terminal.send_line("hello").await;
    let submitted = tokio::time::timeout(WAIT, submitted.recv())
        .await
        .expect("submission is published")
        .expect("submitted channel is open");
    let session_id = submitted.payload.session_id.clone();
    let turn_id = submitted.payload.turn_id.clone();
    terminal.drain_available();
    let prompts_before = terminal.occurrences(PROMPT);

    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &session_id,
            &turn_id,
            TurnCompletionStatus::Failed,
            None,
            Some("provider exploded"),
        ),
    )
    .await;
    terminal.wait_for("turn failed: provider exploded").await;
    terminal
        .wait_for_occurrences(PROMPT, prompts_before + 1)
        .await;

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn matching_llm_and_failed_turn_notices_deduplicate_in_both_orders() {
    let scope = scope_with(&CliConfig::default());
    install_controller(&scope);
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");
    let mut displayed = scope
        .event_bus()
        .subscribe(&topics::FRONTEND_OUTPUT_DISPLAY, ScopeFilter::All)
        .expect("display topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/new alpha").await;
    terminal.wait_for("[you · cli] created session s-1").await;

    terminal.send_line("llm first").await;
    let first_turn = tokio::time::timeout(WAIT, submitted.recv())
        .await
        .expect("first turn submits")
        .expect("submission channel stays open")
        .payload
        .clone();
    terminal.drain_available();
    let prompts_before_first = terminal.occurrences(PROMPT);
    publish(
        &scope,
        &topics::LLM_ERROR,
        llm_error(
            &first_turn.session_id,
            &AgentId::new("agent-1"),
            &first_turn.turn_id,
            "first failure",
            false,
        ),
    )
    .await;
    terminal.wait_for("llm error: first failure").await;
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &first_turn.session_id,
            &first_turn.turn_id,
            TurnCompletionStatus::Failed,
            None,
            Some("first failure"),
        ),
    )
    .await;
    terminal
        .wait_for_occurrences(PROMPT, prompts_before_first + 1)
        .await;

    terminal.send_line("completion first").await;
    let second_turn = tokio::time::timeout(WAIT, submitted.recv())
        .await
        .expect("second turn submits")
        .expect("submission channel stays open")
        .payload
        .clone();
    terminal.drain_available();
    let prompts_before_second = terminal.occurrences(PROMPT);
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &second_turn.session_id,
            &second_turn.turn_id,
            TurnCompletionStatus::Failed,
            None,
            Some("completion failure"),
        ),
    )
    .await;
    terminal.wait_for("turn failed: completion failure").await;
    terminal
        .wait_for_occurrences(PROMPT, prompts_before_second + 1)
        .await;
    publish(
        &scope,
        &topics::LLM_ERROR,
        llm_error(
            &second_turn.session_id,
            &AgentId::new("agent-1"),
            &second_turn.turn_id,
            "completion failure",
            false,
        ),
    )
    .await;
    let prompts_after_completion = terminal.occurrences(PROMPT);
    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let display_events = drain_display_events(&mut displayed).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");

    assert_eq!(output.matches("llm error: first failure").count(), 1, "{output}");
    assert_eq!(output.matches("turn failed: first failure").count(), 0, "{output}");
    assert_eq!(
        output.matches("turn failed: completion failure").count(),
        1,
        "{output}"
    );
    assert_eq!(output.matches("llm error: completion failure").count(), 0, "{output}");
    assert_eq!(output.matches(PROMPT).count(), prompts_after_completion, "{output}");

    assert_display_sequences(
        &display_events,
        &["llm error: first failure", "turn failed: completion failure"],
        &[],
    );
}

#[tokio::test]
async fn oversized_error_notice_deduplicates_and_relays_once() {
    let scope = scope_with(&CliConfig::default());
    install_controller(&scope);
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");
    let mut displayed = scope
        .event_bus()
        .subscribe(&topics::FRONTEND_OUTPUT_DISPLAY, ScopeFilter::All)
        .expect("display topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/new alpha").await;
    terminal.wait_for("[you · cli] created session s-1").await;
    terminal.send_line("large diagnostic").await;
    let turn = tokio::time::timeout(WAIT, submitted.recv())
        .await
        .expect("turn submits")
        .expect("submission channel stays open")
        .payload
        .clone();
    terminal.drain_available();

    let raw_error = format!("expanded provider diagnostic {}", "x".repeat(8 * 1024));
    let visible_error = format!("llm error: {raw_error}");
    let prompts_before = terminal.occurrences(PROMPT);
    publish(
        &scope,
        &topics::LLM_ERROR,
        llm_error(
            &turn.session_id,
            &AgentId::new("agent-1"),
            &turn.turn_id,
            &raw_error,
            false,
        ),
    )
    .await;
    terminal.wait_for(&visible_error).await;
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &turn.session_id,
            &turn.turn_id,
            TurnCompletionStatus::Failed,
            None,
            Some(&raw_error),
        ),
    )
    .await;
    terminal
        .wait_for_occurrences(PROMPT, prompts_before + 1)
        .await;

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let display_events = drain_display_events(&mut displayed).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");

    assert_eq!(output.matches(visible_error.as_str()).count(), 1, "{output}");
    let failed_error = format!("turn failed: {raw_error}");
    assert!(!output.contains(failed_error.as_str()), "{output}");
    assert_display_sequences(
        &display_events,
        &[visible_error.as_str()],
        &[],
    );
}


#[tokio::test]
async fn error_notice_deduplication_requires_matching_identity_raw_error_and_nonretryable_source() {
    let scope = scope_with(&CliConfig::default());
    install_controller(&scope);
    let mut displayed = scope
        .event_bus()
        .subscribe(&topics::FRONTEND_OUTPUT_DISPLAY, ScopeFilter::All)
        .expect("display topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/new alpha").await;
    terminal.wait_for("[you · cli] created session s-1").await;
    terminal.send_line("/new beta").await;
    terminal.wait_for("[you · cli] created session s-2").await;
    let alpha = SessionId::new("s-1");
    let beta = SessionId::new("s-2");
    let agent = AgentId::new("agent-1");

    publish(
        &scope,
        &topics::LLM_ERROR,
        llm_error(&beta, &agent, &TurnId::new("standalone"), "standalone", false),
    )
    .await;
    terminal.wait_for("llm error: standalone").await;

    let retry_turn = TurnId::new("retryable");
    publish(
        &scope,
        &topics::LLM_ERROR,
        llm_error(&beta, &agent, &retry_turn, "retryable failure", true),
    )
    .await;
    terminal.wait_for("llm error: retryable failure (retryable)").await;
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &beta,
            &retry_turn,
            TurnCompletionStatus::Failed,
            None,
            Some("retryable failure"),
        ),
    )
    .await;
    terminal.wait_for("turn failed: retryable failure").await;

    terminal.send_line("/session sw s-1").await;
    terminal.wait_for("focused session s-1").await;
    let shared_turn = TurnId::new("different-session");
    publish(
        &scope,
        &topics::LLM_ERROR,
        llm_error(&alpha, &agent, &shared_turn, "session mismatch", false),
    )
    .await;
    terminal.wait_for("llm error: session mismatch").await;
    terminal.send_line("/session sw s-2").await;
    terminal.wait_for("focused session s-2").await;
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &beta,
            &shared_turn,
            TurnCompletionStatus::Failed,
            None,
            Some("session mismatch"),
        ),
    )
    .await;
    terminal.wait_for("turn failed: session mismatch").await;

    publish(
        &scope,
        &topics::LLM_ERROR,
        llm_error(
            &beta,
            &agent,
            &TurnId::new("turn-before"),
            "turn mismatch",
            false,
        ),
    )
    .await;
    terminal.wait_for("llm error: turn mismatch").await;
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &beta,
            &TurnId::new("turn-after"),
            TurnCompletionStatus::Failed,
            None,
            Some("turn mismatch"),
        ),
    )
    .await;
    terminal.wait_for("turn failed: turn mismatch").await;

    let agent_turn = TurnId::new("agent-mismatch");
    publish(
        &scope,
        &topics::LLM_ERROR,
        llm_error(
            &beta,
            &AgentId::new("agent-2"),
            &agent_turn,
            "agent mismatch",
            false,
        ),
    )
    .await;
    terminal.wait_for("llm error: agent mismatch").await;
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &beta,
            &agent_turn,
            TurnCompletionStatus::Failed,
            None,
            Some("agent mismatch"),
        ),
    )
    .await;
    terminal.wait_for("turn failed: agent mismatch").await;

    let raw_turn = TurnId::new("raw-mismatch");
    publish(
        &scope,
        &topics::LLM_ERROR,
        llm_error(&beta, &agent, &raw_turn, "first raw error", false),
    )
    .await;
    terminal.wait_for("llm error: first raw error").await;
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &beta,
            &raw_turn,
            TurnCompletionStatus::Failed,
            None,
            Some("different raw error"),
        ),
    )
    .await;
    terminal.wait_for("turn failed: different raw error").await;

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let display_events = drain_display_events(&mut displayed).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");

    for notice in [
        "llm error: standalone",
        "llm error: retryable failure (retryable)",
        "turn failed: retryable failure",
        "llm error: session mismatch",
        "turn failed: session mismatch",
        "llm error: turn mismatch",
        "turn failed: turn mismatch",
        "llm error: agent mismatch",
        "turn failed: agent mismatch",
        "llm error: first raw error",
        "turn failed: different raw error",
    ] {
        assert_eq!(output.matches(notice).count(), 1, "{output}");
    }

    assert_display_sequences(
        &display_events,
        &[
            "llm error: standalone",
            "llm error: retryable failure (retryable)",
            "turn failed: retryable failure",
            "llm error: session mismatch",
            "turn failed: session mismatch",
            "llm error: turn mismatch",
            "turn failed: turn mismatch",
            "llm error: agent mismatch",
            "turn failed: agent mismatch",
            "llm error: first raw error",
            "turn failed: different raw error",
        ],
        &[
            "focused session s-1",
            "focused session s-2",
        ],
    );
}

#[tokio::test]
async fn error_notice_deduplication_compares_hook_text_and_destination() {
    let scope = scope_with(&CliConfig::default());
    install_controller(&scope);
    let hook_calls = Arc::new(AtomicUsize::new(0));
    let hook_calls_for_handler = Arc::clone(&hook_calls);
    scope
        .hooks()
        .register(&hooks::FRONTEND_ON_OUTPUT_DISPLAY, 0, move |_scope, payload| {
            let hook_calls = Arc::clone(&hook_calls_for_handler);
            Box::pin(async move {
                let action = if let Some(raw) = payload.content.strip_prefix("llm error: ") {
                    Some((
                        true,
                        match raw {
                            "equal rewrite" => 1,
                            "different rewrite" => 2,
                            "different destination" => 3,
                            _ => 0,
                        },
                    ))
                } else if let Some(raw) = payload.content.strip_prefix("turn failed: ") {
                    Some((
                        false,
                        match raw {
                            "equal rewrite" => 1,
                            "different rewrite" => 2,
                            "different destination" => 3,
                            _ => 0,
                        },
                    ))
                } else {
                    None
                };
                if let Some((is_llm_error, action)) = action {
                    hook_calls.fetch_add(1, Ordering::SeqCst);
                    match action {
                        1 => payload.content = "normalized notice".to_string(),
                        2 if is_llm_error => payload.content = "llm rewritten notice".to_string(),
                        2 => payload.content = "turn rewritten notice".to_string(),
                        3 => {
                            payload.content = "redirected notice".to_string();
                            payload.session_id = Some(SessionId::new(if is_llm_error {
                                "redirect-llm"
                            } else {
                                "redirect-turn"
                            }));
                        }
                        _ => {}
                    }
                }
                Ok(HookOutcome::Continue)
            })
        })
        .expect("output hook registers");
    let mut displayed = scope
        .event_bus()
        .subscribe(&topics::FRONTEND_OUTPUT_DISPLAY, ScopeFilter::All)
        .expect("display topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/new alpha").await;
    terminal.wait_for("[you · cli] created session s-1").await;
    let session_id = SessionId::new("s-1");
    let agent_id = AgentId::new("agent-1");

    let equal_turn = TurnId::new("equal-rewrite");
    let prompts = terminal.occurrences(PROMPT);
    publish(
        &scope,
        &topics::LLM_ERROR,
        llm_error(&session_id, &agent_id, &equal_turn, "equal rewrite", false),
    )
    .await;
    terminal.wait_for("normalized notice").await;
    terminal.wait_for_occurrences(PROMPT, prompts + 1).await;
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &session_id,
            &equal_turn,
            TurnCompletionStatus::Failed,
            None,
            Some("equal rewrite"),
        ),
    )
    .await;
    terminal.wait_for_occurrences(PROMPT, prompts + 2).await;

    let different_turn = TurnId::new("different-rewrite");
    let prompts = terminal.occurrences(PROMPT);
    publish(
        &scope,
        &topics::LLM_ERROR,
        llm_error(
            &session_id,
            &agent_id,
            &different_turn,
            "different rewrite",
            false,
        ),
    )
    .await;
    terminal.wait_for("llm rewritten notice").await;
    terminal.wait_for_occurrences(PROMPT, prompts + 1).await;
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &session_id,
            &different_turn,
            TurnCompletionStatus::Failed,
            None,
            Some("different rewrite"),
        ),
    )
    .await;
    terminal.wait_for("turn rewritten notice").await;
    terminal.wait_for_occurrences(PROMPT, prompts + 2).await;

    let destination_turn = TurnId::new("different-destination");
    let prompts = terminal.occurrences(PROMPT);
    publish(
        &scope,
        &topics::LLM_ERROR,
        llm_error(
            &session_id,
            &agent_id,
            &destination_turn,
            "different destination",
            false,
        ),
    )
    .await;
    terminal.wait_for_occurrences("redirected notice", 1).await;
    terminal.wait_for_occurrences(PROMPT, prompts + 1).await;
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &session_id,
            &destination_turn,
            TurnCompletionStatus::Failed,
            None,
            Some("different destination"),
        ),
    )
    .await;
    terminal.wait_for_occurrences("redirected notice", 2).await;
    terminal.wait_for_occurrences(PROMPT, prompts + 2).await;

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let display_events = drain_display_events(&mut displayed).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");

    assert_eq!(output.matches("normalized notice").count(), 1, "{output}");
    assert_eq!(output.matches("llm rewritten notice").count(), 1, "{output}");
    assert_eq!(output.matches("turn rewritten notice").count(), 1, "{output}");
    assert_eq!(output.matches("redirected notice").count(), 2, "{output}");
    assert_eq!(hook_calls.load(Ordering::SeqCst), 6);

    assert_eq!(
        display_events
            .iter()
            .map(|event| (event.content.clone(), event.session_id.clone()))
            .collect::<Vec<_>>(),
        [
            ("normalized notice".to_string(), Some(session_id.clone())),
            ("llm rewritten notice".to_string(), Some(session_id.clone())),
            ("turn rewritten notice".to_string(), Some(session_id.clone())),
            (
                "redirected notice".to_string(),
                Some(SessionId::new("redirect-llm")),
            ),
            (
                "redirected notice".to_string(),
                Some(SessionId::new("redirect-turn")),
            ),
        ]
    );
}


#[tokio::test]
async fn closed_session_error_notices_do_not_deduplicate_into_a_reused_session_id() {
    let scope = scope_with(&CliConfig::default());
    install_controller(&scope);
    let mut displayed = scope
        .event_bus()
        .subscribe(&topics::FRONTEND_OUTPUT_DISPLAY, ScopeFilter::All)
        .expect("display topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/new alpha").await;
    terminal.wait_for("[you · cli] created session s-1").await;
    let session_id = SessionId::new("s-1");
    let agent_id = AgentId::new("agent-1");
    let turn_id = TurnId::new("reused-turn");

    publish(
        &scope,
        &topics::LLM_ERROR,
        llm_error(&session_id, &agent_id, &turn_id, "old generation", false),
    )
    .await;
    terminal.wait_for("llm error: old generation").await;
    publish(
        &scope,
        &topics::SESSION_CLOSED,
        SessionClosedEvent {
            session_id: session_id.clone(),
            reason: "test close".to_string(),
            operation_id: None,
        },
        )
    .await;
    publish(
        &scope,
        &topics::SESSION_CREATED,
        SessionCreatedEvent {
            meta: SessionMeta {
                session_id: session_id.clone(),
                title: Some("new generation".to_string()),
                directory: None,
                created_at_ms: 2,
                tags: Vec::new(),
                metadata: BTreeMap::new(),
                extra: serde_json::Map::new(),
            },
            scope_id: scope.id(),
            operation_id: None,
        },
    )
    .await;
    terminal.send_line("/session sw s-1").await;
    terminal.wait_for("focused session s-1").await;
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &session_id,
            &turn_id,
            TurnCompletionStatus::Failed,
            None,
            Some("old generation"),
        ),
    )
    .await;
    terminal.wait_for("turn failed: old generation").await;

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let display_events = drain_display_events(&mut displayed).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");

    assert_display_sequences(
        &display_events,
        &["llm error: old generation", "turn failed: old generation"],
        &[
            "focused session s-1",
        ],
    );
    assert!(output.contains("turn failed: old generation"), "{output}");
}

#[tokio::test]
async fn switches_focus_while_a_turn_keeps_running_in_the_background() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    install_controller(&scope);
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/new alpha").await;
    terminal.wait_for("[you · cli] created session s-1").await;
    terminal.send_line("/new beta").await;
    terminal.wait_for("[you · cli] created session s-2").await;
    terminal.send_line("/session sw s-1").await;
    terminal.wait_for("focused session s-1").await;
    terminal.send_line("hello").await;

    let submitted = tokio::time::timeout(WAIT, submitted.recv())
        .await
        .expect("submission is published")
        .expect("submitted channel is open");
    let session_one = submitted.payload.session_id.clone();
    let turn_id = submitted.payload.turn_id.clone();
    let session_two = SessionId::new("s-2");

    terminal.drain_available();
    let prompts_before_switch = terminal.occurrences(PROMPT);
    terminal.send_line("/session sw s-2").await;
    terminal.wait_for("focused session s-2").await;
    terminal
        .wait_for_occurrences(PROMPT, prompts_before_switch + 1)
        .await;

    publish(
        &scope,
        &topics::LLM_RESPONSE_CHUNK,
        rcode_protocol::LlmResponseChunkEvent {
            session_id: session_one.clone(),
            agent_id: AgentId::new("agent-1"),
            llm_call_id: None,
            turn_id: turn_id.clone(),
            delta: "background-from-alpha ".to_string(),
        },
    )
    .await;
    publish(
        &scope,
        &topics::LLM_RESPONSE_CHUNK,
        rcode_protocol::LlmResponseChunkEvent {
            session_id: session_two.clone(),
            agent_id: AgentId::new("agent-3"),
            llm_call_id: None,
            turn_id: TurnId::new("beta-turn"),
            delta: "beta-delta ".to_string(),
        },
    )
    .await;
    terminal.wait_for("beta-delta").await;
    assert_eq!(terminal.occurrences("background-from-alpha"), 0);

    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &session_one,
            &turn_id,
            TurnCompletionStatus::Completed,
            Some("alpha done"),
            None,
        ),
    )
    .await;
    publish(
        &scope,
        &topics::FRONTEND_OUTPUT_DISPLAY,
        FrontendOutputDisplayEvent {
            session_id: Some(session_two.clone()),
            content: "after-alpha-completion".to_string(),
            is_stream_chunk: false,
        },
    )
    .await;
    terminal.wait_for("after-alpha-completion").await;
    terminal.drain_available();
    assert_eq!(
        terminal.occurrences("alpha done"),
        0,
        "completion of a now-background turn is not rendered"
    );

    // A's prompt becomes available only when focus returns to now-idle A.
    let prompts_before_return = terminal.occurrences(PROMPT);
    let focus_notices = terminal.occurrences("focused session s-1");
    terminal.send_line("/session sw s-1").await;
    terminal
        .wait_for_occurrences("focused session s-1", focus_notices + 1)
        .await;
    terminal
        .wait_for_occurrences(PROMPT, prompts_before_return + 1)
        .await;

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert!(output.contains("beta-delta"), "{output}");
    assert!(!output.contains("background-from-alpha"), "{output}");
    assert!(!output.contains("alpha done"), "{output}");
}

#[tokio::test]
async fn first_normal_prompt_creates_and_focuses_a_titleless_session() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("hello").await;
    terminal.wait_for("[you · cli] created session s-1").await;

    let submitted = tokio::time::timeout(WAIT, submitted.recv())
        .await
        .expect("submission is published")
        .expect("submitted channel is open");
    assert_eq!(submitted.payload.session_id, SessionId::new("s-1"));
    assert_eq!(submitted.payload.input, "hello");
    let sessions = controller
        .list_active_sessions()
        .await
        .expect("sessions list");
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].title, None);
    assert_eq!(controller.created_directories(), vec![None]);

    // No prompt appears until the submitted turn completes.
    terminal.drain_available();
    assert_eq!(terminal.occurrences(PROMPT), 1);

    let turn_id = submitted.payload.turn_id.clone();
    publish(
        &scope,
        &topics::LLM_RESPONSE_CHUNK,
        rcode_protocol::LlmResponseChunkEvent {
            session_id: SessionId::new("s-1"),
            agent_id: AgentId::new("agent-1"),
            llm_call_id: None,
            turn_id: turn_id.clone(),
            delta: "working".to_string(),
        },
    )
    .await;
    terminal.wait_for("working").await;
    assert_eq!(terminal.occurrences(PROMPT), 1);

    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &SessionId::new("s-1"),
            &turn_id,
            TurnCompletionStatus::Completed,
            None,
            None,
        ),
    )
    .await;
    terminal.wait_for_occurrences(PROMPT, 2).await;

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn new_turns_use_fresh_uuid_v4_ids_and_preserve_returned_ids() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;

    terminal.send_line("first").await;
    let first = tokio::time::timeout(WAIT, submitted.recv())
        .await
        .expect("first submission is published")
        .expect("submitted channel is open")
        .payload
        .clone();
    // The auto-created session ID returned by the controller is used verbatim.
    assert_eq!(first.session_id, SessionId::new("s-1"));
    assert_eq!(first.input, "first");
    assert_eq!(first.source_frontend, "frontend_cli");
    let first_uuid = assert_prefixed_uuid_v4(&first.turn_id);

    // An unrelated explicit TurnId must be observed verbatim and must not complete the
    // tracked turn; only the exact submitted TurnId restores the prompt (`CLI-API-03`).
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &first.session_id,
            &TurnId::new("turn-explicit"),
            TurnCompletionStatus::Completed,
            None,
            None,
        ),
    )
    .await;
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &first.session_id,
            &first.turn_id,
            TurnCompletionStatus::Completed,
            None,
            None,
        ),
    )
    .await;
    terminal.wait_for_occurrences(PROMPT, 2).await;
    terminal.drain_available();
    assert_eq!(
        terminal.occurrences(PROMPT),
        2,
        "only the matching submitted TurnId releases the prompt"
    );

    terminal.send_line("second").await;
    let second = tokio::time::timeout(WAIT, submitted.recv())
        .await
        .expect("second submission is published")
        .expect("submitted channel is open")
        .payload
        .clone();
    assert_eq!(second.session_id, first.session_id);
    assert_eq!(second.input, "second");
    let second_uuid = assert_prefixed_uuid_v4(&second.turn_id);
    assert_ne!(second.turn_id, first.turn_id);
    assert_ne!(second_uuid, first_uuid);

    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &second.session_id,
            &second.turn_id,
            TurnCompletionStatus::Completed,
            None,
            None,
        ),
    )
    .await;
    terminal.wait_for_occurrences(PROMPT, 3).await;

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");

    let sessions = controller
        .list_active_sessions()
        .await
        .expect("sessions list");
    assert_eq!(sessions.len(), 1);
    assert_eq!(sessions[0].session_id, SessionId::new("s-1"));
}

#[tokio::test]
async fn retry_command_rejects_no_focus_and_surplus_arguments_without_dispatch() {
    let scope = scope_with(&CliConfig::default());
    let controller = install_controller(&scope);
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");
    let mut completed = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
        .expect("completed topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;

    terminal.send_line("/retry").await;
    terminal.wait_for("no focused session").await;
    terminal.wait_for_occurrences(PROMPT, 2).await;
    terminal.send_line("/retry extra").await;
    terminal.wait_for("/retry").await;
    terminal.wait_for_occurrences(PROMPT, 3).await;
    terminal.drain_available();
    assert!(
        !terminal.output.contains("[session · turn]"),
        "Plain renders the rejection as plain text: {}",
        terminal.output
    );
    assert!(
        terminal.output.contains("no focused session"),
        "{}",
        terminal.output
    );

    assert!(controller.retry_calls().is_empty());
    assert!(controller
        .list_active_sessions()
        .await
        .expect("sessions list")
        .is_empty());
    let unexpected_submission = tokio::select! {
        biased;
        event = submitted.recv() => Some(event),
        _ = tokio::task::yield_now() => None,
    };
    assert!(unexpected_submission.is_none(), "/retry must not submit a prompt");
    let unexpected_completion = tokio::select! {
        biased;
        event = completed.recv() => Some(event),
        _ = tokio::task::yield_now() => None,
    };
    assert!(unexpected_completion.is_none(), "/retry must not fabricate a turn");

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn retry_command_surfaces_controller_rejection_and_restores_the_prompt() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let history_path = directory.path().join("history");
    let mut config = CliConfig::default();
    config.history_file = Some(history_path.clone());
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    controller.fail_retry("latest request is not retryable");
    controller
        .create_session(
            test_operation(&scope),
            Some("focus".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        )
        .await
        .expect("startup live session creates");
    let session_id = SessionId::new("s-1");
    let mut activities = scope
        .event_bus()
        .subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::All)
        .expect("activity topic subscribes");
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");
    let mut completed = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
        .expect("completed topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/retry").await;
    terminal
        .wait_for("failed to retry turn: latest request is not retryable")
        .await;
    terminal.wait_for_occurrences(PROMPT, 2).await;

    let calls = controller.retry_calls();
    assert_eq!(calls.len(), 1);
    let call = &calls[0];
    assert_eq!(call.session_id, session_id);
    assert_eq!(call.source_frontend, "frontend_cli");
    assert_eq!(call.operation_source.kind(), "plain");
    assert_prefixed_uuid_v4(&call.turn_id);
    let activity = tokio::time::timeout(WAIT, activities.recv())
        .await
        .expect("failed retry publishes activity")
        .expect("activity channel stays open");
    assert_eq!(activity.payload.operation_id, call.operation_id);
    assert_eq!(activity.payload.kind, "turn.submit");
    assert_eq!(activity.payload.status, ActivityStatus::Failed);
    assert_eq!(activity.payload.session_id, Some(session_id.clone()));
    let unexpected_submission = tokio::select! {
        biased;
        event = submitted.recv() => Some(event),
        _ = tokio::task::yield_now() => None,
    };
    assert!(unexpected_submission.is_none(), "/retry must not submit command text");
    let unexpected_completion = tokio::select! {
        biased;
        event = completed.recv() => Some(event),
        _ = tokio::task::yield_now() => None,
    };
    assert!(
        unexpected_completion.is_none(),
        "a rejected retry must not fabricate a terminal turn event"
    );

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert_eq!(
        controller
            .list_active_sessions()
            .await
            .expect("sessions list")
            .len(),
        1,
        "/retry must not create a session"
    );
    let history = read_history(&history_path);
    assert!(history.contains("/retry"), "/retry is recorded in history: {history}");
}

#[tokio::test]
async fn retry_rejection_after_focus_switch_respects_the_focused_plain_session() {
    let scope = scope_with(&CliConfig::default());
    let controller = install_controller(&scope);
    controller.fail_retry("agent retry rejected: unsafe phase");
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    controller.gate_retry(Arc::clone(&entered), Arc::clone(&release));
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");
    let mut completed = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
        .expect("completed topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    let prompts = terminal.occurrences(PROMPT);
    terminal.send_line("/new alpha").await;
    terminal.wait_for("[you · cli] created session s-1").await;
    terminal.wait_for_occurrences(PROMPT, prompts + 1).await;
    let prompts = terminal.occurrences(PROMPT);
    terminal.send_line("/new beta").await;
    terminal.wait_for("[you · cli] created session s-2").await;
    terminal.wait_for_occurrences(PROMPT, prompts + 1).await;
    let prompts = terminal.occurrences(PROMPT);
    terminal.send_line("/session sw s-1").await;
    terminal.wait_for("focused session s-1").await;
    terminal.wait_for_occurrences(PROMPT, prompts + 1).await;

    terminal.send_line("/retry").await;
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .expect("retry reaches its controller gate");
    let calls = controller.retry_calls();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].session_id, SessionId::new("s-1"));

    let prompts = terminal.occurrences(PROMPT);
    terminal.send_line("/session sw s-2").await;
    terminal.wait_for("focused session s-2").await;
    terminal.wait_for_occurrences(PROMPT, prompts + 1).await;

    let prompts = terminal.occurrences(PROMPT);
    release.notify_one();
    terminal.wait_for_occurrences(PROMPT, prompts + 1).await;
    terminal.drain_available();
    assert!(
        !terminal.output.contains("failed to retry turn"),
        "background retry rejection must not leak into the focused Plain session: {}",
        terminal.output
    );
    assert!(
        !terminal.output.contains("unsafe phase"),
        "{}",
        terminal.output
    );
    let unexpected_submission = tokio::select! {
        biased;
        event = submitted.recv() => Some(event),
        _ = tokio::task::yield_now() => None,
    };
    assert!(
        unexpected_submission.is_none(),
        "/retry must not submit command text"
    );
    let unexpected_completion = tokio::select! {
        biased;
        event = completed.recv() => Some(event),
        _ = tokio::task::yield_now() => None,
    };
    assert!(
        unexpected_completion.is_none(),
        "a rejected retry must not fabricate a terminal turn event"
    );

    let focus_s1 = terminal.occurrences("focused session s-1");
    let prompts = terminal.occurrences(PROMPT);
    terminal.send_line("/session sw s-1").await;
    terminal
        .wait_for_occurrences("focused session s-1", focus_s1 + 1)
        .await;
    terminal.wait_for_occurrences(PROMPT, prompts + 1).await;
    terminal.drain_available();
    assert!(
        !terminal.output.contains("failed to retry turn"),
        "returning to the initiating Plain session does not replay the transient rejection: {}",
        terminal.output
    );

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    controller.gate_retry(Arc::clone(&entered), Arc::clone(&release));
    terminal.send_line("/retry").await;
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .expect("second retry reaches its controller gate");
    assert_eq!(controller.retry_calls().len(), 2);

    let prompts = terminal.occurrences(PROMPT);
    let focus_s2 = terminal.occurrences("focused session s-2");
    terminal.send_line("/session sw s-2").await;
    terminal
        .wait_for_occurrences("focused session s-2", focus_s2 + 1)
        .await;
    terminal.wait_for_occurrences(PROMPT, prompts + 1).await;
    let focus_s1 = terminal.occurrences("focused session s-1");
    terminal.send_line("/session sw s-1").await;
    terminal
        .wait_for_occurrences("focused session s-1", focus_s1 + 1)
        .await;
    let prompts = terminal.occurrences(PROMPT);
    release.notify_one();
    terminal
        .wait_for("failed to retry turn: agent retry rejected: unsafe phase")
        .await;
    terminal.wait_for_occurrences(PROMPT, prompts + 1).await;
    terminal.drain_available();
    assert_eq!(
        terminal
            .output
            .matches("failed to retry turn: agent retry rejected: unsafe phase")
            .count(),
        1,
        "the rejected retry is shown once in plain text when its session is focused: {}",
        terminal.output
    );
    assert!(
        !terminal.output.contains("[session · turn]"),
        "Plain keeps the rejection as plain text: {}",
        terminal.output
    );
    assert!(
        !terminal.output.contains("/retry"),
        "/retry must not echo command input: {}",
        terminal.output
    );

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn retry_command_keeps_input_events_and_cancel_live_while_awaiting_retry() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let history_path = directory.path().join("history");
    let mut config = CliConfig::default();
    config.history_file = Some(history_path.clone());
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    controller
        .create_session(
            test_operation(&scope),
            Some("focus".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        )
        .await
        .expect("startup live session creates");
    let session_id = SessionId::new("s-1");
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    controller.gate_retry(Arc::clone(&entered), Arc::clone(&release));
    let mut activities = scope
        .event_bus()
        .subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::All)
        .expect("activity topic subscribes");
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");
    let mut completed = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
        .expect("completed topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/retry").await;
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .expect("retry reaches its gate");

    let calls = controller.retry_calls();
    assert_eq!(calls.len(), 1);
    let call = calls[0].clone();
    assert_eq!(call.session_id, session_id);
    assert_eq!(call.source_frontend, "frontend_cli");
    assert_eq!(call.operation_source.kind(), "plain");
    assert_prefixed_uuid_v4(&call.turn_id);

    publish(
        &scope,
        &topics::LLM_RESPONSE_CHUNK,
        rcode_protocol::LlmResponseChunkEvent {
            session_id: session_id.clone(),
            agent_id: AgentId::new("agent-1"),
            llm_call_id: None,
            turn_id: call.turn_id.clone(),
            delta: "retry-delta".to_string(),
        },
    )
    .await;
    terminal.wait_for("retry-delta").await;

    terminal.send_line("/help").await;
    terminal.wait_for("commands:").await;
    terminal.send_line("/retry").await;
    terminal
        .wait_for("a turn is already running; wait for it to finish")
        .await;
    assert_eq!(controller.retry_calls().len(), 1);

    let mut interrupt = InterruptSignalPayload { count: 1, handled_by: None };
    let outcome = scope
        .hooks()
        .trigger(&HOOK_SIGNAL_INTERRUPT, &scope, &mut interrupt)
        .await
        .expect("interrupt hook succeeds during retry");
    assert_eq!(outcome, HookOutcome::ShortCircuit);
    assert_eq!(
        controller.cancelled_calls(),
        vec![(session_id.clone(), Some(call.turn_id.clone()))]
    );

    release.notify_one();
    let mut retry_activity = None;
    for _ in 0..2 {
        let activity = tokio::time::timeout(WAIT, activities.recv())
            .await
            .expect("owner activity publishes")
            .expect("activity channel stays open");
        if activity.payload.operation_id == call.operation_id {
            retry_activity = Some(activity);
            break;
        }
        assert_eq!(activity.payload.kind, "turn.cancel");
    }
    let activity = retry_activity.expect("retry publishes its correlated activity");
    assert_eq!(activity.payload.kind, "turn.submit");
    assert_eq!(activity.payload.status, ActivityStatus::Succeeded);
    assert_eq!(activity.payload.session_id, Some(session_id.clone()));
    let completed_event = tokio::time::timeout(WAIT, completed.recv())
        .await
        .expect("retry publishes the terminal turn event")
        .expect("completed channel stays open");
    assert_eq!(&completed_event.payload.session_id, &session_id);
    assert_eq!(&completed_event.payload.turn_id, &call.turn_id);
    assert_eq!(
        completed_event.payload.operation_id.as_ref(),
        Some(&call.operation_id)
    );
    terminal.wait_for_occurrences(PROMPT, 2).await;

    let unexpected_submission = tokio::select! {
        biased;
        event = submitted.recv() => Some(event),
        _ = tokio::task::yield_now() => None,
    };
    assert!(
        unexpected_submission.is_none(),
        "/retry must never submit the command text as a prompt"
    );

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert_eq!(
        controller
            .list_active_sessions()
            .await
            .expect("sessions list")
            .len(),
        1
    );
    let history = read_history(&history_path);
    assert!(history.contains("/retry"), "/retry is recorded in history: {history}");
}

#[tokio::test]
async fn retry_pending_interrupt_before_reservation_reaches_controller_handoff() {
    let scope = scope_with(&CliConfig::default());
    let controller = install_controller(&scope);
    controller
        .create_session(
            test_operation(&scope),
            Some("focus".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        )
        .await
        .expect("startup live session creates");
    let session_id = SessionId::new("s-1");
    controller.enable_retry_reservation(false);
    let reservation_entered = Arc::new(Notify::new());
    let reservation_release = Arc::new(Notify::new());
    controller.gate_retry_reservation(
        Arc::clone(&reservation_entered),
        Arc::clone(&reservation_release),
    );
    let retry_entered = Arc::new(Notify::new());
    let retry_release = Arc::new(Notify::new());
    controller.gate_retry(Arc::clone(&retry_entered), Arc::clone(&retry_release));
    let mut activities = scope
        .event_bus()
        .subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::All)
        .expect("activity topic subscribes");
    let mut started = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_STARTED, ScopeFilter::All)
        .expect("started topic subscribes");
    let mut completed = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
        .expect("completed topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/retry").await;
    tokio::time::timeout(WAIT, reservation_entered.notified())
        .await
        .expect("retry enters the pre-reservation gate");
    let call = controller.retry_calls()[0].clone();
    assert_eq!(call.session_id, session_id);

    let mut interrupt = InterruptSignalPayload { count: 1, handled_by: None };
    let outcome = scope
        .hooks()
        .trigger(&HOOK_SIGNAL_INTERRUPT, &scope, &mut interrupt)
        .await
        .expect("interrupt hook succeeds before reservation");
    assert_eq!(outcome, HookOutcome::ShortCircuit);
    assert_eq!(interrupt.handled_by.as_deref(), Some("frontend_cli"));
    assert!(!scope.shutdown_signal().is_cancelled());
    assert!(controller.cancelled_calls().is_empty());

    reservation_release.notify_one();
    tokio::time::timeout(WAIT, retry_entered.notified())
        .await
        .expect("retry reserves the idle turn before its execution gate");
    let mut cancel_accepted = false;
    for _ in 0..4 {
        let activity = tokio::time::timeout(WAIT, activities.recv())
            .await
            .expect("cancel activity publishes")
            .expect("activity channel stays open");
        assert_eq!(activity.payload.kind, "turn.cancel");
        if activity.payload.status == ActivityStatus::Succeeded {
            cancel_accepted = true;
            break;
        }
        assert_eq!(activity.payload.status, ActivityStatus::NoOp);
    }
    assert!(
        cancel_accepted,
        "the carried interrupt cancels the retry after reservation"
    );
    assert_eq!(
        controller.cancelled_calls(),
        vec![(session_id.clone(), Some(call.turn_id.clone()))]
    );

    retry_release.notify_one();
    terminal.wait_for("turn cancelled.").await;
    terminal.wait_for_occurrences(PROMPT, 2).await;
    assert_eq!(controller.retry_completed_count(), 1);
    let unexpected_start = tokio::select! {
        biased;
        event = started.recv() => Some(event),
        _ = tokio::task::yield_now() => None,
    };
    assert!(unexpected_start.is_none(), "cancelled retry fabricates no turn start");
    let unexpected_completion = tokio::select! {
        biased;
        event = completed.recv() => Some(event),
        _ = tokio::task::yield_now() => None,
    };
    assert!(
        unexpected_completion.is_none(),
        "cancelled retry fabricates no terminal event"
    );

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert_eq!(controller.retry_calls().len(), 1);
}

#[tokio::test]
async fn retry_then_eof_retains_producer_permit_until_direct_result() {
    let scope = scope_with(&CliConfig::default());
    let controller = install_controller(&scope);
    controller
        .create_session(
            test_operation(&scope),
            Some("focus".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        )
        .await
        .expect("startup live session creates");
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    controller.gate_retry(Arc::clone(&entered), Arc::clone(&release));

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/retry").await;
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .expect("retry reaches its controller gate");
    assert_eq!(controller.retry_calls().len(), 1);

    let TerminalHarness { input, .. } = terminal;
    drop(input);
    finish_run(handle).await;
    assert!(scope.shutdown_signal().is_cancelled());

    extension
        .quiesce(&scope, QuiescePhase::StopIngress)
        .await
        .expect("StopIngress");
    let mut drain = Box::pin(extension.quiesce(&scope, QuiescePhase::DrainProducers));
    assert_future_pending(&mut drain, "DrainProducers").await;
    assert_eq!(controller.retry_completed_count(), 0);

    release.notify_one();
    tokio::time::timeout(WAIT, drain)
        .await
        .expect("DrainProducers joins the retry after its direct result")
        .expect("DrainProducers succeeds");
    assert_eq!(controller.retry_completed_count(), 1);
    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn retry_handoff_acknowledgement_releases_producer_permit_before_direct_result() {
    let scope = scope_with(&CliConfig::default());
    let controller = install_controller(&scope);
    controller
        .create_session(
            test_operation(&scope),
            Some("focus".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        )
        .await
        .expect("startup live session creates");
    let session_id = SessionId::new("s-1");
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    controller.gate_retry(Arc::clone(&entered), Arc::clone(&release));

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/retry").await;
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .expect("retry reaches its controller gate");
    let call = controller.retry_calls()[0].clone();
    assert_eq!(call.session_id, session_id);

    publish(
        &scope,
        &topics::SESSION_TURN_STARTED,
        TurnStartedEvent {
            session_id: session_id.clone(),
            agent_id: AgentId::new("root"),
            turn_id: call.turn_id.clone(),
            config_version: 0,
            operation_id: Some(call.operation_id.clone()),
        },
    )
    .await;
    terminal.send_line("/retry").await;
    terminal
        .wait_for("a turn is already running; wait for it to finish")
        .await;
    assert_eq!(controller.retry_calls().len(), 1);

    extension
        .quiesce(&scope, QuiescePhase::StopIngress)
        .await
        .expect("StopIngress");
    let drain = Box::pin(extension.quiesce(&scope, QuiescePhase::DrainProducers));
    tokio::time::timeout(WAIT, drain)
        .await
        .expect("started handoff releases the producer permit before the direct result")
        .expect("DrainProducers succeeds");

    release.notify_one();
    terminal.wait_for_occurrences(PROMPT, 2).await;
    tokio::time::timeout(WAIT, async {
        while controller.retry_completed_count() == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("retry settles after release");
    scope.cancel();
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn prompt_reopens_only_after_the_owner_confirms_readiness() {
    let scope = scope_with(&CliConfig::default());
    let controller = install_controller(&scope);
    controller
        .create_session(
            test_operation(&scope),
            Some("focus".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        )
        .await
        .expect("startup live session creates");
    let session_id = SessionId::new("s-1");
    let live_status = controller.enable_live_status();
    live_status.set_busy(false);
    let mut submissions = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("hello").await;
    let submitted = tokio::time::timeout(WAIT, submissions.recv())
        .await
        .expect("turn submission publishes")
        .expect("submitted channel stays open");
    assert_eq!(submitted.payload.session_id, session_id);
    live_status.set_busy(true);
    publish(
        &scope,
        &topics::SESSION_TURN_STARTED,
        TurnStartedEvent {
            session_id: session_id.clone(),
            agent_id: AgentId::new("root"),
            turn_id: submitted.payload.turn_id.clone(),
            config_version: 0,
            operation_id: submitted.payload.operation_id.clone(),
        },
    )
    .await;
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        TurnCompletedEvent {
            session_id: session_id.clone(),
            agent_id: AgentId::new("root"),
            turn_id: submitted.payload.turn_id.clone(),
            status: TurnCompletionStatus::Completed,
            final_content: Some("owner-answer".to_string()),
            error: None,
            total_usage: TokenUsage::default(),
            turn_metrics: None,
            operation_id: submitted.payload.operation_id.clone(),
        },
    )
    .await;
    terminal.wait_for("owner-answer").await;
    live_status.wait_for_reads(1).await;
    assert_eq!(
        terminal.occurrences(PROMPT),
        1,
        "the prompt stays closed while the owner reports the worker busy"
    );

    live_status.set_busy(false);
    publish(
        &scope,
        &topics::STATUS_BAR_UPDATED,
        StatusBarUpdatedEvent {
            session_id: Some(session_id.clone()),
            key: Some("session_state".to_string()),
        },
    )
    .await;
    terminal.wait_for_occurrences(PROMPT, 2).await;
    live_status.wait_for_reads(2).await;

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn cli_retry_direct_result_confirms_readiness_without_duplicate_prompt() {
    let scope = scope_with(&CliConfig::default());
    let controller = install_controller(&scope);
    controller
        .create_session(
            test_operation(&scope),
            Some("focus".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        )
        .await
        .expect("startup live session creates");
    let live_status = controller.enable_live_status();
    live_status.set_busy(false);
    controller.enable_retry_reservation(true);
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    controller.gate_retry(Arc::clone(&entered), Arc::clone(&release));

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/retry").await;
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .expect("retry reaches its post-terminal gate");
    terminal.wait_for("retry-done").await;
    live_status.wait_for_reads(1).await;
    assert_eq!(
        terminal.occurrences(PROMPT),
        1,
        "the terminal event does not reopen the prompt before end_job"
    );

    release.notify_one();
    terminal.wait_for_occurrences(PROMPT, 2).await;
    assert_eq!(controller.retry_completed_count(), 1);
    terminal.drain_available();
    assert_eq!(
        terminal.occurrences(PROMPT),
        2,
        "the direct result reopens the prompt exactly once"
    );

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn normal_prompt_without_a_controller_submits_nothing() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("hello").await;
    terminal.wait_for(NO_CONTROLLER_SESSION_CREATION_FAILURE).await;
    // The notice is written only after submission handling returns; if a submission had been
    // published, its event is already queued. Poll it first, then yield instead of sleeping.
    let unexpected = tokio::select! {
        biased;
        event = submitted.recv() => event,
        _ = tokio::task::yield_now() => None,
    };
    assert!(
        unexpected.is_none(),
        "a prompt without a session controller submits nothing"
    );

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn output_display_hook_shapes_rendered_event_content() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    install_controller(&scope);
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/new alpha").await;
    terminal.wait_for("[you · cli] created session s-1").await;

    scope
        .hooks()
        .register(&hooks::FRONTEND_ON_OUTPUT_DISPLAY, 0, uppercase_hook)
        .expect("output display hook registers");

    terminal.send_line("hello").await;
    let submitted = tokio::time::timeout(WAIT, submitted.recv())
        .await
        .expect("submission is published")
        .expect("submitted channel is open");
    let session_id = submitted.payload.session_id.clone();
    let turn_id = submitted.payload.turn_id.clone();

    publish(
        &scope,
        &topics::LLM_RESPONSE_CHUNK,
        rcode_protocol::LlmResponseChunkEvent {
            session_id: session_id.clone(),
            agent_id: AgentId::new("agent-1"),
            llm_call_id: None,
            turn_id: turn_id.clone(),
            delta: "hook me".to_string(),
        },
    )
    .await;
    terminal.wait_for("HOOK ME").await;
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(&session_id, &turn_id, TurnCompletionStatus::Completed, None, None),
    )
    .await;
    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

fn uppercase_hook<'a>(
    _scope: &'a Scope,
    payload: &'a mut FrontendOutputHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.content = payload.content.to_uppercase();
        Ok(HookOutcome::Continue)
    })
}

// --- CLI-ACC-01: cooperative interrupt hook ---

#[tokio::test]
async fn interrupt_hook_cancels_the_active_focused_turn_only() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/new alpha").await;
    terminal.wait_for("[you · cli] created session s-1").await;

    let mut idle = InterruptSignalPayload { count: 1, handled_by: None };
    let outcome = scope
        .hooks()
        .trigger(&HOOK_SIGNAL_INTERRUPT, &scope, &mut idle)
        .await
        .expect("idle interrupt hook succeeds");
    assert_eq!(outcome, HookOutcome::Continue);
    assert!(idle.handled_by.is_none());
    assert!(controller.cancelled_calls().is_empty());

    terminal.send_line("hello").await;
    let submitted = tokio::time::timeout(WAIT, submitted.recv())
        .await
        .expect("submission is published")
        .expect("submitted channel is open");
    let session_id = submitted.payload.session_id.clone();
    let turn_id = submitted.payload.turn_id.clone();

    let mut busy = InterruptSignalPayload { count: 2, handled_by: None };
    let outcome = scope
        .hooks()
        .trigger(&HOOK_SIGNAL_INTERRUPT, &scope, &mut busy)
        .await
        .expect("busy interrupt hook succeeds");
    assert_eq!(outcome, HookOutcome::ShortCircuit);
    assert_eq!(busy.handled_by.as_deref(), Some("frontend_cli"));
    assert_eq!(
        controller.cancelled_calls(),
        vec![(session_id.clone(), Some(turn_id.clone()))]
    );

    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &session_id,
            &turn_id,
            TurnCompletionStatus::Cancelled,
            None,
            None,
        ),
    )
    .await;
    terminal.wait_for("turn cancelled.").await;

    let mut idle_again = InterruptSignalPayload { count: 3, handled_by: None };
    let outcome = scope
        .hooks()
        .trigger(&HOOK_SIGNAL_INTERRUPT, &scope, &mut idle_again)
        .await
        .expect("idle interrupt hook succeeds after completion");
    assert_eq!(outcome, HookOutcome::Continue);
    assert!(idle_again.handled_by.is_none());
    assert_eq!(controller.cancelled_calls().len(), 1);

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

// --- CLI-ACC-03: hot reload and history persistence ---

#[tokio::test]
async fn hot_reload_updates_config_live_and_persists_history_on_shutdown() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let history_path = directory.path().join("state").join("cli-history");

    let mut initial = CliConfig::default();
    initial.prompt = "boot> ".to_string();
    initial.show_tool_output = false;
    initial.show_subagent_tree = false;
    assert!(!initial.enable_mouse_scroll);

    let (scope, authority) = scope_with_authority(&initial);
    install_controller(&scope);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for("boot> ").await;
    freeze_reload(&scope);
    terminal.send_line("/new alpha").await;
    terminal.wait_for("[you · cli] created session s-1").await;

    // The root summary remains visible while its preview is hidden; child presentations stay isolated.
    let pre_reload_session = SessionId::new("s-1");
    let pre_reload_root = root_agent_id(&pre_reload_session);
    let pre_reload_tool_scope = root_tool_publisher_scope(&scope, &pre_reload_session);
    let mut hidden_tool = tool_presentation_fixture(
        &pre_reload_session,
        &pre_reload_root,
        &TurnId::new("pre-turn"),
        "execution-hidden",
        "call-hidden",
        "hidden_tool",
    );
    hidden_tool.mode = ToolPresentationMode::Inline;
    hidden_tool.revision = 1;
    hidden_tool.status = ToolPresentationStatus::Succeeded;
    hidden_tool.summary = "hidden summary".to_string();
    hidden_tool.content = Some("pre-reload-hidden-body".to_string());
    hidden_tool.duration_ms = Some(2);
    publish(
        &pre_reload_tool_scope,
        &topics::TOOL_PRESENTATION_COMPLETED,
        hidden_tool,
    )
    .await;

    let hidden_child_agent = AgentId::new("hidden-child");
    let hidden_child_scope =
        child_tool_publisher_scope(&scope, &pre_reload_session, &hidden_child_agent);
    let mut hidden_child_tool = tool_presentation_fixture(
        &pre_reload_session,
        &hidden_child_agent,
        &TurnId::new("pre-turn"),
        "execution-hidden-child",
        "call-hidden-child",
        "hidden_child_tool",
    );
    hidden_child_tool.is_root = false;
    hidden_child_tool.parent_execution_id = Some("execution-hidden".to_string());
    hidden_child_tool.mode = ToolPresentationMode::Inline;
    hidden_child_tool.revision = 1;
    hidden_child_tool.status = ToolPresentationStatus::Succeeded;
    hidden_child_tool.content = Some("pre-reload-child-body".to_string());
    publish(
        &hidden_child_scope,
        &topics::TOOL_PRESENTATION_COMPLETED,
        hidden_child_tool,
    )
    .await;
    publish(
        &scope,
        &topics::FRONTEND_OUTPUT_DISPLAY,
        FrontendOutputDisplayEvent {
            session_id: None,
            content: "pre-reload-barrier".to_string(),
            is_stream_chunk: false,
        },
    )
    .await;
    terminal.wait_for("pre-reload-barrier").await;
    terminal.drain_available();
    assert!(
        terminal.output.contains("[tool] hidden tool ok"),
        "the concise root summary remains visible while previews are hidden: {}",
        terminal.output
    );
    assert!(!terminal.output.contains("pre-reload-hidden-body"));
    assert!(!terminal.output.contains("pre-reload-child-body"));
    let updated = CliConfig {
        prompt: "live> ".to_string(),
        history_file: Some(history_path.clone()),
        enable_syntax_highlighting: true,
        enable_mouse_scroll: true,
        show_subagent_tree: true,
        show_tool_output: true,
        ..CliConfig::default()
    };
    authority
        .propose_reload(
            &scope,
            config_document_with_shared(
                &updated,
                serde_json::json!(["resolved shared top"]),
                serde_json::json!(["resolved shared bottom"]),
                serde_json::json!(["resolved shared footer"]),
            ),
        )
        .await
        .expect("valid frontend config reloads");
    publish_output_barrier(&scope, &mut terminal, "post-core-reload-barrier").await;

    let session_id = SessionId::new("s-1");
    let turn_id = TurnId::new("t-1");
    let post_root = root_agent_id(&session_id);
    let post_tool_scope = root_tool_publisher_scope(&scope, &session_id);
    let mut post_tool = tool_presentation_fixture(
        &session_id,
        &post_root,
        &turn_id,
        "execution-post",
        "call-post",
        "post_tool",
    );
    post_tool.mode = ToolPresentationMode::Inline;
    post_tool.revision = 1;
    post_tool.status = ToolPresentationStatus::Succeeded;
    post_tool.summary = "post reload summary".to_string();
    post_tool.content = Some("post-reload-body".to_string());
    post_tool.preview = Some(ToolPreview {
        title: "Post".to_string(),
        message: "post-reload-preview".to_string(),
        max_lines: 2,
        kind: ToolPreviewKind::Tool,
    });
    post_tool.result_markdown = Some("**post-reload-markdown**".to_string());
    post_tool.duration_ms = Some(5);
    publish(
        &post_tool_scope,
        &topics::TOOL_PRESENTATION_COMPLETED,
        post_tool,
    )
    .await;

    let post_child_agent = AgentId::new("child-1");
    let post_child_scope =
        child_tool_publisher_scope(&scope, &session_id, &post_child_agent);
    let mut post_child_tool = tool_presentation_fixture(
        &session_id,
        &post_child_agent,
        &turn_id,
        "execution-post-child",
        "call-post-child",
        "post_child_tool",
    );
    post_child_tool.is_root = false;
    post_child_tool.parent_execution_id = Some("execution-post".to_string());
    post_child_tool.mode = ToolPresentationMode::Inline;
    post_child_tool.revision = 1;
    post_child_tool.status = ToolPresentationStatus::Succeeded;
    post_child_tool.content = Some("post-reload-child-body".to_string());
    publish(
        &post_child_scope,
        &topics::TOOL_PRESENTATION_COMPLETED,
        post_child_tool,
    )
    .await;
    terminal
        .wait_for("[tool] post tool ok (5 ms) · post reload summary")
        .await;

    terminal.send_line("/help").await;
    terminal.wait_for("commands:").await;
    terminal.send_line("/exit").await;

    finish_run(handle).await;
    let terminal_output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert!(!terminal_output.contains("config reloaded: v1 -> v2"), "{terminal_output}");
    assert!(
        terminal_output.contains("[tool] post tool ok (5 ms) · post reload summary"),
        "plain summaries stay concise after configuration reload: {terminal_output}"
    );
    for leaked in [
        "pre-reload-hidden-body",
        "pre-reload-child-body",
        "post-reload-body",
        "post-reload-preview",
        "post-reload-markdown",
        "post-reload-child-body",
    ] {
        assert!(
            !terminal_output.contains(leaked),
            "{leaked} leaked into plain transcript: {terminal_output}"
        );
    }

    let history = std::fs::read_to_string(&history_path).expect("history file is persisted");
    for expected in ["/help", "/exit"] {
        assert!(history.contains(expected), "history missing {expected:?}: {history}");
    }
    assert!(
        !history.contains("/new alpha"),
        "None-era input must not migrate into the enabled history file: {history}"
    );
    assert_no_temporary_history_files(
        history_path.parent().expect("history file parent"),
    );
}


#[tokio::test]
async fn history_switches_are_per_path_atomic_and_isolated() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path_a = directory.path().join("history-a");
    let path_b = directory.path().join("history-b");
    let path_c = directory.path().join("history-c");
    write_history(&path_a, "alpha\n");
    write_history(&path_b, "gamma\n");
    write_history(&path_c, "omega\n");

    let mut config = CliConfig::default();
    config.history_file = Some(path_a.clone());
    let (scope, authority) = scope_with_authority(&config);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    freeze_reload(&scope);

    terminal.send_line("beta").await;
    terminal.wait_for(NO_CONTROLLER_SESSION_CREATION_FAILURE).await;

    let mut with_b = config.clone();
    with_b.history_file = Some(path_b.clone());
    with_b.prompt = "history-b> ".to_string();
    commit_history_change(
        &scope,
        &authority,
        &mut terminal,
        &with_b,
        "history-b> ",
    )
    .await;

    terminal.send_line("delta").await;
    terminal.wait_for_occurrences(NO_CONTROLLER_SESSION_CREATION_FAILURE, 2).await;

    let mut with_a = config.clone();
    with_a.history_file = Some(path_a.clone());
    with_a.prompt = "history-a> ".to_string();
    commit_history_change(
        &scope,
        &authority,
        &mut terminal,
        &with_a,
        "history-a> ",
    )
    .await;

    let mut without = config.clone();
    without.history_file = None;
    without.prompt = "history-none> ".to_string();
    commit_history_change(
        &scope,
        &authority,
        &mut terminal,
        &without,
        "history-none> ",
    )
    .await;

    terminal.send_line("ephemeral").await;
    terminal.wait_for_occurrences(NO_CONTROLLER_SESSION_CREATION_FAILURE, 3).await;

    let mut with_c = config.clone();
    with_c.history_file = Some(path_c.clone());
    with_c.prompt = "history-c> ".to_string();
    commit_history_change(
        &scope,
        &authority,
        &mut terminal,
        &with_c,
        "history-c> ",
    )
    .await;

    // End without /exit so the final active history remains exactly the loaded file.
    scope.cancel();
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");

    assert_eq!(read_history(&path_a), "alpha\nbeta\n");
    assert_eq!(read_history(&path_b), "gamma\ndelta\n");
    assert_eq!(read_history(&path_c), "omega\n");
    assert_no_temporary_history_files(directory.path());
}

#[tokio::test]
async fn unreadable_incoming_history_path_disables_persistence_without_overwriting() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let outgoing = directory.path().join("history-outgoing");
    let incoming = directory.path().join("history-incoming-directory");
    write_history(&outgoing, "alpha\n");
    std::fs::create_dir(&incoming).expect("incoming directory fixture");

    let mut config = CliConfig::default();
    config.history_file = Some(outgoing.clone());
    let (scope, authority) = scope_with_authority(&config);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    freeze_reload(&scope);

    terminal.send_line("beta").await;
    terminal.wait_for(NO_CONTROLLER_SESSION_CREATION_FAILURE).await;

    let mut changed = config.clone();
    changed.history_file = Some(incoming.clone());
    changed.prompt = "incoming> ".to_string();
    authority
        .propose_reload(&scope, config_document(&changed))
        .await
        .expect("valid frontend_cli history reload");
    terminal
        .wait_for("history file could not be loaded; history persistence disabled")
        .await;
    assert_eq!(read_history(&outgoing), "alpha\nbeta\n");
    assert!(incoming.is_dir());
    let failures = terminal.occurrences("could not be loaded");
    assert_eq!(failures, 1);
    let incoming_text = incoming.display().to_string();
    assert!(!terminal.output.contains(incoming_text.as_str()));

    // Fix the configured path, then exercise input and an unrelated hot change. Neither may
    // retry history persistence without an explicit /config reload.
    std::fs::remove_dir(&incoming).expect("incoming directory is removable");
    write_history(&incoming, "repaired\n");
    terminal.send_line("/help").await;
    terminal.wait_for("commands:").await;

    let mut unrelated = changed.clone();
    unrelated.prompt = "next> ".to_string();
    commit_history_change(
        &scope,
        &authority,
        &mut terminal,
        &unrelated,
        "next> ",
    )
    .await;
    terminal.drain_available();
    assert_eq!(terminal.occurrences("could not be loaded"), failures);
    assert_eq!(read_history(&outgoing), "alpha\nbeta\n");

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert_eq!(read_history(&outgoing), "alpha\nbeta\n");
    assert_eq!(read_history(&incoming), "repaired\n");
    assert_no_temporary_history_files(directory.path());
}

#[tokio::test]
async fn outgoing_history_save_failure_aborts_before_loading_incoming() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let outgoing = directory.path().join("history-outgoing");
    let incoming = directory.path().join("history-incoming");
    write_history(&incoming, "gamma\n");

    let mut config = CliConfig::default();
    config.history_file = Some(outgoing.clone());
    let (scope, authority) = scope_with_authority(&config);
    install_reload_registry(&scope);
    install_outcome_reloader(
        &scope,
        &authority,
        reload_outcome(ConfigReloadStatus::Unchanged, 2, Vec::new()),
    );
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    freeze_reload(&scope);

    terminal.send_line("beta").await;
    terminal.wait_for(NO_CONTROLLER_SESSION_CREATION_FAILURE).await;
    std::fs::create_dir(&outgoing).expect("outgoing path becomes a directory");

    let mut changed = config.clone();
    changed.history_file = Some(incoming.clone());
    changed.prompt = "save-failure> ".to_string();
    authority
        .propose_reload(&scope, config_document(&changed))
        .await
        .expect("valid frontend_cli history reload");
    terminal
        .wait_for("history file could not be saved; history persistence disabled")
        .await;
    assert!(outgoing.is_dir());
    assert_eq!(read_history(&incoming), "gamma\n");
    let outgoing_text = outgoing.display().to_string();
    assert!(!terminal.output.contains(outgoing_text.as_str()));

    terminal.send_line("after-save-failure").await;
    terminal.wait_for_occurrences(NO_CONTROLLER_SESSION_CREATION_FAILURE, 2).await;
    assert_eq!(read_history(&incoming), "gamma\n");
    assert_no_temporary_history_files(directory.path());

    // The explicit recovery loads only the configured incoming path; it never retries the
    // failed outgoing save.
    terminal.send_line("/config reload").await;
    terminal.wait_for("[you · cli] configuration already current").await;
    terminal.send_line("/exit").await;

    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert_eq!(output.matches("could not be saved").count(), 1);
    assert!(outgoing.is_dir());
    assert_eq!(read_history(&incoming), "gamma\n/exit\n");
    assert_no_temporary_history_files(directory.path());
}

#[tokio::test]
async fn registered_reload_defers_incoming_history_until_an_independent_retry() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let outgoing = directory.path().join("history-outgoing");
    let incoming = directory.path().join("history-incoming");
    write_history(&outgoing, "alpha\n");
    write_history(&incoming, "gamma\n");

    let mut config = CliConfig::default();
    config.history_file = Some(outgoing.clone());
    let mut changed = config.clone();
    changed.history_file = Some(incoming.clone());
    changed.prompt = "registered-reload> ".to_string();

    let (scope, authority) = scope_with_authority(&config);
    install_reload_registry(&scope);
    install_reloader(
        &scope,
        &authority,
        [
            ReloadResponse::Config(config_document(&changed)),
            ReloadResponse::Outcome(reload_outcome(
                ConfigReloadStatus::Unchanged,
                3,
                Vec::new(),
            )),
        ],
    );
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    freeze_reload(&scope);

    terminal.send_line("beta").await;
    terminal.wait_for(NO_CONTROLLER_SESSION_CREATION_FAILURE).await;
    std::fs::remove_file(&outgoing).expect("outgoing history file is removable");
    std::fs::create_dir(&outgoing).expect("outgoing path becomes a directory");

    terminal.send_line("/config reload").await;
    terminal
        .wait_for("history file could not be saved; history persistence disabled")
        .await;
    terminal
        .wait_for("[you · cli] configuration reloaded")
        .await;
    assert!(outgoing.is_dir());
    assert_eq!(read_history(&incoming), "gamma\n");

    terminal.send_line("after-save-failure").await;
    terminal.wait_for_occurrences(NO_CONTROLLER_SESSION_CREATION_FAILURE, 2).await;
    assert_eq!(read_history(&incoming), "gamma\n");
    write_history(&incoming, "repaired\n");

    terminal.send_line("/config reload").await;
    terminal
        .wait_for("[you · cli] configuration already current")
        .await;
    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");

    assert_eq!(output.matches("history file could not be saved").count(), 1);
    assert!(!output.contains(outgoing.display().to_string().as_str()));
    assert!(!output.contains(incoming.display().to_string().as_str()));
    assert!(outgoing.is_dir());
    assert_eq!(read_history(&incoming), "repaired\n/exit\n");
    assert_no_temporary_history_files(directory.path());
}

#[tokio::test]
async fn startup_unreadable_history_is_not_retried_automatically_and_reload_recovers() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("history-a");
    std::fs::create_dir(&path).expect("history directory fixture");

    let mut config = CliConfig::default();
    config.history_file = Some(path.clone());
    let (scope, authority) = scope_with_authority(&config);
    install_reload_registry(&scope);
    let pending = ConfigPath::new(["server", "port"]).expect("pending path");
    install_reloader(
        &scope,
        &authority,
        [
            ReloadResponse::Outcome(reload_outcome(
                ConfigReloadStatus::Partial,
                2,
                vec![pending],
            )),
            ReloadResponse::Outcome(reload_outcome(
                ConfigReloadStatus::Unchanged,
                2,
                Vec::new(),
            )),
        ],
    );

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    let history_notice = "history file could not be loaded; history persistence disabled";
    terminal.wait_for(history_notice).await;
    assert_eq!(terminal.occurrences(history_notice), 1);
    assert!(terminal.output.contains(history_notice));
    let path_text = path.display().to_string();

    freeze_reload(&scope);
    terminal.send_line("/help").await;
    terminal.wait_for("commands:").await;
    assert_eq!(terminal.occurrences(history_notice), 1);

    let mut unrelated = config.clone();
    unrelated.prompt = "next> ".to_string();
    commit_history_change(
        &scope,
        &authority,
        &mut terminal,
        &unrelated,
        "next> ",
    )
    .await;
    terminal.drain_available();
    assert_eq!(terminal.occurrences(history_notice), 1);

    terminal.send_line("/config reload").await;
    terminal.wait_for("[you · cli] configuration reload partially applied").await;
    terminal.wait_for_occurrences(history_notice, 2).await;
    assert_eq!(terminal.occurrences(history_notice), 2);
    assert!(!terminal.output.contains("config reload failed"));
    assert!(terminal.output.contains(history_notice));

    std::fs::remove_dir(&path).expect("unreadable fixture is removable");
    write_history(&path, "alpha\n");
    terminal.send_line("/config reload").await;
    terminal.wait_for("[you · cli] configuration already current").await;
    assert_eq!(terminal.occurrences(history_notice), 2);
    assert!(!terminal.output.contains(path_text.as_str()));
    terminal.send_line("/exit").await;

    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert_eq!(read_history(&path), "alpha\n/exit\n");
    assert_no_temporary_history_files(directory.path());
}

#[tokio::test]
async fn failed_explicit_reload_still_retries_history_once() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("history-a");
    std::fs::create_dir(&path).expect("history directory fixture");

    let mut config = CliConfig::default();
    config.history_file = Some(path.clone());
    let (scope, authority) = scope_with_authority(&config);
    install_reload_registry(&scope);
    install_failing_reloader(&scope, &authority, "simulated reload failure");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for("could not be loaded").await;
    assert!(terminal
        .output
        .contains("history file could not be loaded; history persistence disabled"));
    let path_text = path.display().to_string();
    std::fs::remove_dir(&path).expect("unreadable fixture is removable");
    write_history(&path, "beta\n");

    terminal.send_line("/config reload").await;
    terminal.wait_for("[you · cli] configuration reload failed").await;
    assert!(!terminal.output.contains("simulated reload failure"));
    assert!(!terminal.output.contains(path_text.as_str()));
    terminal.send_line("/exit").await;

    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert_eq!(read_history(&path), "beta\n/exit\n");
}

// Spec: CLI-API-04
#[tokio::test]
async fn registered_unchanged_reload_recovers_repaired_history() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("history-a");
    std::fs::create_dir(&path).expect("history directory fixture");

    let config = CliConfig {
        history_file: Some(path.clone()),
        ..CliConfig::default()
    };
    let (scope, authority) = scope_with_authority(&config);
    install_reload_registry(&scope);
    install_outcome_reloader(
        &scope,
        &authority,
        reload_outcome(ConfigReloadStatus::Unchanged, 2, Vec::new()),
    );

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for("could not be loaded").await;
    std::fs::remove_dir(&path).expect("unreadable fixture is removable");
    write_history(&path, "repaired\n");

    terminal.send_line("/config reload").await;
    terminal
        .wait_for("[you · cli] configuration already current")
        .await;
    terminal.send_line("/exit").await;

    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert_eq!(read_history(&path), "repaired\n/exit\n");
    assert_no_temporary_history_files(directory.path());
}

// Spec: CLI-API-04
#[tokio::test]
async fn registered_failed_reload_still_recovers_repaired_history() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("history-a");
    std::fs::create_dir(&path).expect("history directory fixture");

    let config = CliConfig {
        history_file: Some(path.clone()),
        ..CliConfig::default()
    };
    let (scope, authority) = scope_with_authority(&config);
    install_reload_registry(&scope);
    install_failing_reloader(&scope, &authority, "simulated reload failure");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for("could not be loaded").await;
    std::fs::remove_dir(&path).expect("unreadable fixture is removable");
    write_history(&path, "repaired\n");

    terminal.send_line("/config reload").await;
    terminal.wait_for("[you · cli] configuration reload failed").await;
    assert_eq!(terminal.occurrences("[you · cli] configuration reload failed"), 1);
    assert!(!terminal.output.contains("simulated reload failure"));
    terminal.send_line("/exit").await;

    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert_eq!(read_history(&path), "repaired\n/exit\n");
    assert_no_temporary_history_files(directory.path());
}

#[tokio::test]
async fn registered_direct_reload_without_terminal_finishes_without_waiting() {
    let scope = scope_with(&CliConfig::default());
    install_direct_reload_registry(&scope);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;

    terminal.send_line("/config reload").await;
    terminal.wait_for("registered direct reload completed").await;
    assert_eq!(
        terminal.occurrences("registered direct reload completed"),
        1
    );
    assert!(!terminal
        .output
        .contains("[you · cli] configuration already current"));

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}


#[tokio::test]
async fn invalid_frontend_cli_config_is_rejected_by_the_validate_hook() {
    let config = CliConfig::default();
    let (scope, authority) = scope_with_authority(&config);
    let (io, _terminal) = TerminalHarness::new();
    let extension: Arc<dyn Extension> = Arc::new(FrontendCliExtension::with_io(io));
    extension.init(&scope).await.expect("init registers validation");
    freeze_reload(&scope);
    let rejection = |error: CoreError| match error {
        CoreError::ConfigReloadRejected { reason } => reason,
        other => panic!("expected ConfigReloadRejected, got {other}"),
    };

    let mut invalid = CliConfig::default();
    invalid.history_file = Some(PathBuf::new());
    let error = authority
        .propose_reload(&scope, config_document(&invalid))
        .await
        .expect_err("empty history path is rejected");
    let diagnostic = rejection(error);
    assert_eq!(diagnostic.owner(), "frontend_cli");
    assert_eq!(diagnostic.field(), "frontend.cli.history_file");
    assert_eq!(diagnostic.code(), "empty_path");
    assert_eq!(scope.config().version(), 1);

    let mut invalid = CliConfig::default();
    invalid.local_state_dir = PathBuf::new();
    let error = authority
        .propose_reload(&scope, config_document(&invalid))
        .await
        .expect_err("empty local state directory is rejected");
    let diagnostic = rejection(error);
    assert_eq!(diagnostic.owner(), "frontend_cli");
    assert_eq!(diagnostic.field(), "frontend.cli.local_state_dir");
    assert_eq!(diagnostic.code(), "empty_path");
    assert_eq!(scope.config().version(), 1);

    let directory = tempfile::tempdir().expect("temporary directory");
    let mut valid = CliConfig::default();
    valid.local_state_dir = directory.path().join("local-state");
    let outcome = authority
        .propose_reload(&scope, config_document(&valid))
        .await
        .expect("custom local state directory is hot");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert!(outcome.pending_paths.is_empty());
    assert!(!valid.local_state_dir.exists(), "validation performs no I/O");

    let mut document = ConfigDocument::new();
    document.insert(
        "frontend".to_string(),
        serde_json::json!({ "cli": { "prompt": 7 } }),
    );
    let error = authority
        .propose_reload(&scope, document)
        .await
        .expect_err("non-string prompt is rejected");
    let diagnostic = rejection(error);
    assert_eq!(diagnostic.owner(), "frontend_cli");
    assert_eq!(diagnostic.field(), "frontend.cli.prompt");
    assert_eq!(diagnostic.code(), "invalid_type");
    assert_eq!(diagnostic.guidance(), "use a string");
    assert_eq!(scope.config().version(), 2);

    let mut invalid_mode = ConfigDocument::new();
    invalid_mode.insert(
        "frontend".to_string(),
        serde_json::json!({ "cli": { "tool_result_mode": "abbreviated" } }),
    );
    let error = authority
        .propose_reload(&scope, invalid_mode)
        .await
        .expect_err("unknown tool result mode is rejected");
    let diagnostic = rejection(error);
    assert_eq!(diagnostic.owner(), "frontend_cli");
    assert_eq!(diagnostic.field(), "frontend.cli.tool_result_mode");
    assert_eq!(diagnostic.code(), "invalid_type");
    assert_eq!(diagnostic.guidance(), "use one of hidden, brief, or full");
    assert_eq!(scope.config().version(), 2);

    let mut valid_mode = CliConfig::default();
    valid_mode.tool_result_mode = ToolResultMode::Full;
    let outcome = authority
        .propose_reload(&scope, config_document(&valid_mode))
        .await
        .expect("tool result mode is hot");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert!(outcome.pending_paths.is_empty());
    assert_eq!(scope.config().version(), 3);
    let mut invalid_shared = ConfigDocument::new();
    invalid_shared.insert(
        "frontend".to_string(),
        serde_json::json!({ "top_status_bar": ["safe", 7] }),
    );
    let error = authority
        .propose_reload(&scope, invalid_shared)
        .await
        .expect_err("malformed shared template is rejected");
    let diagnostic = rejection(error);
    assert_eq!(diagnostic.owner(), "frontend_shared");
    assert_eq!(diagnostic.field(), "frontend.top_status_bar");
    assert_eq!(diagnostic.code(), "invalid_type");
    assert_eq!(scope.config().version(), 3);


    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn cli_validator_checks_frontend_in_desired_and_effective_candidates() {
    let mut initial = config_document(&CliConfig::default());
    initial.insert("external".to_string(), serde_json::json!({ "restart": 1 }));
    let (scope, authority) = Scope::new_root_with_config_source(initial);
    let extension: Arc<dyn Extension> = Arc::new(FrontendCliExtension::new());
    extension.init(&scope).await.expect("init registers validation");
    let restart_path =
        ConfigPath::new(["external", "restart"]).expect("restart path is valid");
    scope
        .config_store()
        .declare_restart_required(restart_path.clone())
        .expect("restart path is declared before startup closes");

    let observed = Arc::new(Mutex::new(Vec::new()));
    let observed_candidates = Arc::clone(&observed);
    scope
        .hooks()
        .register(&HOOK_CONFIG_VALIDATE, 1, move |_scope, payload| {
            let restart = payload
                .candidate
                .raw_section("external")
                .and_then(|external| external.get("restart"))
                .and_then(|value| value.as_u64());
            let has_frontend_settings = payload
                .candidate
                .raw_section("frontend")
                .is_some_and(|frontend| {
                    frontend.get("cli").is_some_and(|cli| cli.is_object())
                        && frontend
                            .get("top_status_bar")
                            .is_some_and(|templates| templates.is_array())
                });
            observed_candidates
                .lock()
                .expect("validation observations lock")
                .push((restart, has_frontend_settings));
            Box::pin(async { Ok(HookOutcome::Continue) })
        })
        .expect("validation observer registers");
    freeze_reload(&scope);

    let desired = CliConfig::default();
    let mut desired_document = config_document_with_shared(
        &desired,
        serde_json::json!(["reloaded shared template"]),
        serde_json::to_value(rcode_protocol::DEFAULT_BOTTOM_STATUS_TEMPLATE)
            .expect("default status template serializes"),
        serde_json::to_value(rcode_protocol::DEFAULT_TURN_FOOTER_TEMPLATE)
            .expect("default footer template serializes"),
    );
    desired_document.insert("external".to_string(), serde_json::json!({ "restart": 2 }));
    let outcome = authority
        .propose_reload(&scope, desired_document)
        .await
        .expect("both desired and effective frontend candidates validate");

    assert_eq!(outcome.pending_paths, vec![restart_path]);
    assert_eq!(
        *observed.lock().expect("validation observations lock"),
        vec![(Some(2), true), (Some(1), true)]
    );
    assert_eq!(
        scope.config().raw_section("external").expect("external section")["restart"],
        1
    );

    extension.shutdown(&scope).await.expect("shutdown");
}

#[cfg(feature = "tui")]
#[tokio::test]
async fn tui_keybindings_are_validated_at_startup_and_reload() {
    // CLI-ACC-08: clear-input outranks turn cancellation and submit/newline stay distinct.
    let defaults = TuiKeybindings::default();
    assert_eq!(defaults.clear_input, "ctrl+c");
    assert_eq!(defaults.newline, "shift+enter");
    let ctrl_submit: CliConfig = serde_json::from_value(serde_json::json!({
        "keybindings": { "submit": "ctrl+s" }
    }))
    .expect("partial keybindings deserialize");
    assert_eq!(ctrl_submit.keybindings.newline, "enter");

    let return_submit: CliConfig = serde_json::from_value(serde_json::json!({
        "keybindings": { "submit": "return" }
    }))
    .expect("return submit keybinding deserializes");
    assert_eq!(return_submit.keybindings.newline, "shift+enter");

    let explicit_newline: CliConfig = serde_json::from_value(serde_json::json!({
        "keybindings": { "submit": "ctrl+s", "newline": "alt+enter" }
    }))
    .expect("explicit newline deserializes");
    assert_eq!(explicit_newline.keybindings.newline, "alt+enter");

    let mut invalid = CliConfig::default();
    invalid.keybindings.submit = String::new();
    let startup_scope = scope_with(&invalid);
    let extension: Arc<dyn Extension> = Arc::new(FrontendCliExtension::new());
    let error = extension
        .init(&startup_scope)
        .await
        .expect_err("empty startup chord is rejected");
    assert!(
        error.to_string().contains("keybindings.submit"),
        "{error}"
    );
    assert!(
        error
            .to_string()
            .contains("set a non-empty supported key chord"),
        "{error}"
    );

    let config = CliConfig::default();
    let (scope, authority) = scope_with_authority(&config);
    let extension: Arc<dyn Extension> = Arc::new(FrontendCliExtension::new());
    extension.init(&scope).await.expect("valid startup config");
    freeze_reload(&scope);

    let mut duplicate = config.clone();
    duplicate.keybindings.scroll_down = "ctrl+c".to_string();
    let error = authority
        .propose_reload(&scope, config_document(&duplicate))
        .await
        .expect_err("duplicate key chords are rejected");
    let reason = match error {
        CoreError::ConfigReloadRejected { reason } => reason,
        other => panic!("expected ConfigReloadRejected, got {other}"),
    };
    assert_eq!(reason.owner(), "frontend_cli");
    assert_eq!(reason.field(), "frontend.cli.keybindings.scroll_down");
    assert_eq!(reason.code(), "duplicate_binding");
    let active = active_cli_config(&scope);
    assert_eq!(active.keybindings, TuiKeybindings::default());
    assert_eq!(scope.config().version(), 1);
    let outcome = authority
        .propose_reload(
            &scope,
            keybindings_document(serde_json::json!({
                "clear_input": "ctrl+q",
                "quit": "ctrl+q"
            })),
        )
        .await
        .expect("distinct priority tiers may share a key chord");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    let active = active_cli_config(&scope);
    assert_eq!(active.keybindings.clear_input, "ctrl+q");
    assert_eq!(active.keybindings.quit, "ctrl+q");
    assert_eq!(scope.config().version(), 2);

    let outcome = authority
        .propose_reload(
            &scope,
            keybindings_document(serde_json::json!({ "submit": "ctrl+s" })),
        )
        .await
        .expect("partial submit binding validates with its derived newline chord");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    let active = active_cli_config(&scope);
    assert_eq!(active.keybindings.submit, "ctrl+s");
    assert_eq!(active.keybindings.newline, "enter");
    assert_eq!(scope.config().version(), 3);

    let error = authority
        .propose_reload(
            &scope,
            keybindings_document(serde_json::json!({
                "submit": "ctrl+s",
                "newline": "ctrl+s"
            })),
        )
        .await
        .expect_err("duplicate submit and newline bindings are rejected");
    let reason = match error {
        CoreError::ConfigReloadRejected { reason } => reason,
        other => panic!("expected ConfigReloadRejected, got {other}"),
    };
    assert_eq!(reason.owner(), "frontend_cli");
    assert_eq!(reason.field(), "frontend.cli.keybindings.newline");
    assert_eq!(reason.code(), "duplicate_binding");
    assert_eq!(scope.config().version(), 3);

    let mut valid = config.clone();
    valid.keybindings.submit = "ctrl+s".to_string();
    valid.keybindings.scroll_down = "alt+down".to_string();
    assert_eq!(valid.keybindings.newline, "shift+enter");
    let outcome = authority
        .propose_reload(&scope, config_document(&valid))
        .await
        .expect("distinct supported chords are accepted");
    assert_eq!(outcome.status, ConfigReloadStatus::Applied);
    assert_eq!(scope.config().version(), 4);

    extension.shutdown(&scope).await.expect("shutdown");
}

// --- CLI-API-01: factory metadata ---

#[test]
fn factory_and_ordering_metadata_match_the_contract() {
    let extension = create_extension().expect("factory succeeds");
    assert_eq!(extension.name(), "frontend_cli");
    assert!(extension.depends_on().is_empty());
    assert_eq!(
        extension.after(),
        &["config_loader", "agent_runtime"][..]
    );
    assert!(matches!(
        extension.checkpoint_participation(),
        CheckpointParticipation::Participant(_)
    ));
}

// --- CLI-API-05 / CLI-ACC-12: checkpoint participation, drain windows, and history restore ---

struct GatedReloader {
    scope: Scope,
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl OperationReloader for GatedReloader {
    async fn reload_operation(
        &self,
        operation: OperationContext,
    ) -> CoreResult<OperationResult<ConfigReloadOutcome>> {
        self.entered.notify_one();
        self.release.notified().await;
        let operation_id = operation.operation_id().clone();
        let outcome = reload_outcome(ConfigReloadStatus::Unchanged, 1, Vec::new());
        operation.notify_reload_terminal(ReloadTerminalStatus::Unchanged, Some(outcome.version));
        complete_test_operation(
            &self.scope,
            operation,
            "config.reload",
            Some(operation_message_kinds::CONFIG_RELOAD),
            ActivityStatus::NoOp,
            None,
        )
        .await?;
        Ok(OperationResult {
            operation_id,
            outcome,
        })
    }
}

fn install_gated_reloader(scope: &Scope) -> (Arc<Notify>, Arc<Notify>) {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let reloader: Arc<dyn OperationReloader> = Arc::new(GatedReloader {
        scope: scope.clone(),
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    });
    scope
        .register_service::<dyn OperationReloader>(reloader)
        .expect("gated reloader service registers once");
    (entered, release)
}

async fn assert_future_pending<F: Future>(future: &mut Pin<Box<F>>, label: &str) {
    for _ in 0..3 {
        tokio::select! {
            biased;
            _ = future.as_mut() => panic!("{label} completed before its gate released"),
            _ = tokio::task::yield_now() => {}
        }
    }
}

async fn quiesce_checkpoint(extension: &Arc<dyn Extension>, scope: &Scope) {
    for phase in [
        QuiescePhase::StopIngress,
        QuiescePhase::DrainProducers,
        QuiescePhase::DrainObservers,
    ] {
        tokio::time::timeout(WAIT, extension.quiesce(scope, phase))
            .await
            .unwrap_or_else(|_| panic!("quiesce phase {phase:?} completed"))
            .unwrap_or_else(|error| panic!("quiesce phase {phase:?} failed: {error}"));
    }
}

fn checkpoint_participant(extension: &Arc<dyn Extension>) -> Arc<dyn CheckpointParticipant> {
    match extension.checkpoint_participation() {
        CheckpointParticipation::Participant(participant) => {
            assert_eq!(participant.schema_version(), 1);
            participant
        }
        CheckpointParticipation::Stateless => {
            panic!("frontend_cli must declare a checkpoint participant")
        }
    }
}

async fn stage_checkpoint(backend: &Arc<InMemoryCheckpointBackend>, payload: Vec<u8>) {
    let data = CheckpointData {
        format_version: CHECKPOINT_FORMAT_VERSION,
        generation: 0,
        participants: vec![ParticipantSnapshot {
            participant_id: "frontend_cli".to_string(),
            schema_version: 1,
            payload,
        }],
    };
    let expected = vec!["frontend_cli".to_string()];
    let staging = backend
        .stage(data, &expected, None)
        .await
        .expect("staged CLI checkpoint");
    staging.commit().await.expect("committed CLI checkpoint");
}

const GENERIC_PRIVATE_FIELD_SOURCE: &str = "vault.private_fields";

struct GenericPrivateHistoryCommand {
    spec: CommandSpec,
    private_fields: Arc<Mutex<Vec<String>>>,
    source_refreshes: Arc<AtomicUsize>,
    calls: Arc<AtomicUsize>,
}

impl GenericPrivateHistoryCommand {
    fn new(
        private_fields: Arc<Mutex<Vec<String>>>,
        source_refreshes: Arc<AtomicUsize>,
        calls: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            spec: CommandSpec {
                name: "/vault".to_string(),
                aliases: Vec::new(),
                summary: "store a value".to_string(),
                grammar: CommandGrammar {
                    alternatives: vec![CommandAlternative {
                        arguments: vec![
                            CommandArgSpec {
                                name: "action".to_string(),
                                syntax_label: None,
                                kind: CommandArgKind::Literal {
                                    value: "set".to_string(),
                                    description: "store a value".to_string(),
                                },
                                cardinality: CommandArgCardinality::Required,
                                candidate_source: None,
                                raw_syntax: None,
                            },
                            CommandArgSpec {
                                name: "field".to_string(),
                                syntax_label: None,
                                kind: CommandArgKind::Token,
                                cardinality: CommandArgCardinality::Required,
                                candidate_source: Some(CommandCandidateSource::Context {
                                    key: GENERIC_PRIVATE_FIELD_SOURCE.to_string(),
                                }),
                                raw_syntax: None,
                            },
                            CommandArgSpec {
                                name: "value".to_string(),
                                syntax_label: None,
                                kind: CommandArgKind::RawRemainder,
                                cardinality: CommandArgCardinality::Required,
                                candidate_source: None,
                                raw_syntax: None,
                            },
                        ],
                        options: Vec::new(),
                        input_policy: None,
                    }],
                },
                input_policy: CommandInputPolicy {
                    history: CommandHistory::Persistent,
                    echo: false,
                },
            },
            private_fields,
            source_refreshes,
            calls,
        }
    }

    fn sources(&self) -> Vec<CommandInputSource> {
        let fields = self
            .private_fields
            .lock()
            .expect("private fields lock")
            .clone();
        vec![CommandInputSource {
            key: GENERIC_PRIVATE_FIELD_SOURCE,
            candidates: fields
                .into_iter()
                .map(|field| SegmentedCandidate {
                    value: field.clone(),
                    boundaries: Vec::new(),
                    label: field,
                    description: "private field".to_string(),
                })
                .collect(),
            list_separator: None,
        }]
    }
}

#[async_trait]
impl CallerCommand for GenericPrivateHistoryCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn checkpoint_sources(&self, _scope: &Scope) -> Vec<CommandInputSource> {
        self.sources()
    }

    async fn input_sources(&self, _scope: &Scope) -> Vec<CommandInputSource> {
        self.source_refreshes.fetch_add(1, Ordering::SeqCst);
        self.sources()
    }

    fn refine_history(
        &self,
        input: &str,
        sources: &[CommandInputSource],
        eligibility: CommandHistory,
    ) -> CommandHistory {
        let Ok(invocation) = parse_command(input, std::slice::from_ref(&self.spec)) else {
            return eligibility;
        };
        let action = invocation
            .arguments
            .iter()
            .find(|argument| argument.name == "action")
            .map(|argument| argument.value.as_str());
        let field = invocation
            .arguments
            .iter()
            .find(|argument| argument.name == "field")
            .map(|argument| argument.value.as_str());
        if eligibility == CommandHistory::None || action != Some("set") {
            return eligibility;
        }
        let Some(source) = sources
            .iter()
            .find(|source| source.key == GENERIC_PRIVATE_FIELD_SOURCE)
        else {
            return CommandHistory::Process;
        };
        let private_field = source
            .candidates
            .iter()
            .any(|candidate| Some(candidate.value.as_str()) == field);
        if private_field {
            CommandHistory::Process
        } else {
            eligibility
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _caller: &mut CommandCaller,
        _operation: Option<OperationContext>,
        _context: &CommandContext,
        _invocation: &CommandInvocation,
    ) -> CoreResult<CallerCommandResult> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(CallerCommandResult {
            operation_id: None,
            output: CommandOutput {
                content: "generic vault command handled".to_string(),
                is_error: false,
                extra: Default::default(),
                presentation: None,
            },
        })
    }
}

fn install_generic_private_history_caller(
    scope: &Scope,
    private_fields: Arc<Mutex<Vec<String>>>,
) -> (Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let source_refreshes = Arc::new(AtomicUsize::new(0));
    let calls = Arc::new(AtomicUsize::new(0));
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register_caller(Arc::new(GenericPrivateHistoryCommand::new(
            private_fields,
            Arc::clone(&source_refreshes),
            Arc::clone(&calls),
        )))
        .expect("generic private history caller registers");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("generic private history registry registers once");
    (source_refreshes, calls)
}


fn checkpoint_fingerprint(bytes: &[u8]) -> serde_json::Value {
    use std::fmt::Write as _;

    let digest = Sha256::digest(bytes);
    let mut sha256 = String::with_capacity(64);
    for byte in digest {
        let _ = write!(&mut sha256, "{byte:02x}");
    }
    serde_json::json!({
        "length": bytes.len() as u64,
        "sha256": sha256,
    })
}

fn restore_engine(
    config: &CliConfig,
    backend: &Arc<InMemoryCheckpointBackend>,
    io: CliIo,
) -> (Arc<dyn Extension>, Engine) {
    let extension: Arc<dyn Extension> = Arc::new(FrontendCliExtension::with_io(io));
    let engine = EngineBuilder::new()
        .with_initial_config(config_document(config))
        .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
        .register_arc(Arc::clone(&extension))
        .expect("CLI extension registers")
        .build()
        .expect("checkpoint engine builds");
    let backend_service: Arc<dyn CheckpointBackend> = backend.clone();
    engine
        .root_scope()
        .register_service::<dyn CheckpointBackend>(backend_service)
        .expect("checkpoint backend registers once");
    (extension, engine)
}

async fn capture_history_payload(
    scope: &Scope,
    extension: &Arc<dyn Extension>,
    terminal: &mut TerminalHarness,
) -> Vec<u8> {
    // The accepted line records `beta` and produces a failure receipt before the checkpoint
    // latch; no other input is recorded.
    terminal.send_line("beta").await;
    terminal.wait_for(NO_CONTROLLER_SESSION_CREATION_FAILURE).await;
    quiesce_checkpoint(extension, scope).await;
    checkpoint_participant(extension)
        .capture(scope)
        .await
        .expect("capture CLI history")
}

#[tokio::test]
async fn registered_reload_is_admitted_and_joined_by_drain_producers() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    install_reload_registry(&scope);
    let (entered, release) = install_gated_reloader(&scope);

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/config reload").await;
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .expect("registered reload call entered its gate");

    tokio::time::timeout(WAIT, extension.quiesce(&scope, QuiescePhase::StopIngress))
        .await
        .expect("StopIngress must not wait for the admitted registered reload")
        .expect("StopIngress succeeds");
    assert!(!scope.cancellation().is_cancelled());

    let mut drain = Box::pin(extension.quiesce(&scope, QuiescePhase::DrainProducers));
    assert_future_pending(&mut drain, "DrainProducers").await;
    release.notify_one();
    tokio::time::timeout(WAIT, drain)
        .await
        .expect("DrainProducers joins the admitted registered reload")
        .expect("DrainProducers succeeds");

    terminal.wait_for("[you · cli] configuration already current").await;
    assert!(controller.cancelled_calls().is_empty());
    assert!(!scope.cancellation().is_cancelled());

    scope.cancel();
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn stop_ingress_stops_new_input_without_cancelling_admitted_work() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;

    extension
        .quiesce(&scope, QuiescePhase::StopIngress)
        .await
        .expect("StopIngress succeeds");
    terminal.send_line("/help").await;
    for _ in 0..3 {
        tokio::task::yield_now().await;
    }
    terminal.drain_available();
    assert_eq!(terminal.occurrences("commands:"), 0);
    assert!(!scope.cancellation().is_cancelled());

    scope.cancel();
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn checkpoint_quiesce_is_idempotent_without_a_surface() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    let extension: Arc<dyn Extension> = Arc::new(FrontendCliExtension::new());

    for _ in 0..2 {
        for phase in [
            QuiescePhase::StopIngress,
            QuiescePhase::DrainProducers,
            QuiescePhase::DrainObservers,
        ] {
            tokio::time::timeout(WAIT, extension.quiesce(&scope, phase))
                .await
                .expect("idempotent quiesce must not block")
                .expect("idempotent quiesce succeeds");
        }
    }
    assert!(!scope.cancellation().is_cancelled());
}

#[tokio::test]
async fn checkpoint_capture_restores_capture_time_baseline() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("cli-history");
    write_history(&path, "alpha\n");
    let config = CliConfig {
        prompt: "SECRET-PROMPT> ".to_string(),
        history_file: Some(path.clone()),
        ..Default::default()
    };
    let scope = scope_with(&config);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for("SECRET-PROMPT> ").await;
    let payload = capture_history_payload(&scope, &extension, &mut terminal).await;
    let payload_text = String::from_utf8_lossy(&payload);
    assert!(
        !payload_text.contains("SECRET-PROMPT"),
        "capture must never store configuration values: {payload_text}"
    );
    let value: serde_json::Value = serde_json::from_slice(&payload).expect("payload JSON");
    assert_eq!(
        value["history"]["path"].as_str(),
        Some(path.to_str().expect("UTF-8 temporary path"))
    );
    let entries: Vec<&str> = value["history"]["entries"]
        .as_array()
        .expect("entries array")
        .iter()
        .map(|entry| entry.as_str().expect("entry string"))
        .collect();
    assert_eq!(entries.as_slice(), &["alpha", "beta"][..]);
    assert!(
        value["history"]["capture"].is_object(),
        "capture-time baseline fingerprint is recorded"
    );
    assert!(
        value["history"]["canonical"].is_object(),
        "canonical persisted-form fingerprint is recorded"
    );
    assert_eq!(read_history(&path), "alpha\n");

    handle.abort();
    let _ = handle.await;

    let backend = Arc::new(InMemoryCheckpointBackend::new());
    stage_checkpoint(&backend, payload).await;

    let restore_config = CliConfig {
        history_file: Some(path.clone()),
        ..Default::default()
    };
    let (io, mut terminal) = TerminalHarness::new();
    let (_extension, engine) = restore_engine(&restore_config, &backend, io);
    engine.init().await.expect("baseline restore accepted");
    let runner = tokio::spawn(async move { engine.run().await });
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/exit").await;
    tokio::time::timeout(WAIT, runner)
        .await
        .expect("restored engine run completes")
        .expect("restored engine task joins")
        .expect("restored engine run succeeds");

    assert_eq!(read_history(&path), "alpha\nbeta\n/exit\n");
    assert_no_temporary_history_files(directory.path());
}

#[tokio::test]
async fn checkpoint_capture_preserves_user_history_without_serializing_configuration_values() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("cli-history");
    let reloaded_path = directory.path().join("reloaded-cli-history");
    write_history(&path, "alpha\n");
    let config = CliConfig {
        prompt: "CONFIG-SECRET> ".to_string(),
        history_file: Some(path.clone()),
        ..Default::default()
    };
    let (scope, authority) = scope_with_authority(&config);
    let private_fields = Arc::new(Mutex::new(vec!["initial.private".to_string()]));
    let (source_refreshes, calls) =
        install_generic_private_history_caller(&scope, Arc::clone(&private_fields));
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for("CONFIG-SECRET> ").await;
    terminal.send_line("user-secret=keep-me").await;
    terminal.wait_for(NO_CONTROLLER_SESSION_CREATION_FAILURE).await;
    freeze_reload(&scope);

    let private_from_reloaded_history = "/vault set private.token RELOADED_HISTORY_SECRET";
    let reloaded_history = format!(
        "alpha\nuser-secret=keep-me\n{private_from_reloaded_history}\n"
    );
    write_history(&reloaded_path, &reloaded_history);
    *private_fields.lock().expect("private fields lock") =
        vec!["private.token".to_string()];
    let refreshes_before_reload = source_refreshes.load(Ordering::SeqCst);
    let reloaded_config = CliConfig {
        prompt: "reloaded> ".to_string(),
        history_file: Some(reloaded_path.clone()),
        ..Default::default()
    };
    authority
        .propose_reload(&scope, config_document(&reloaded_config))
        .await
        .expect("history configuration reload succeeds");
    publish_output_barrier(&scope, &mut terminal, "generic-history-reload-barrier").await;
    assert!(
        source_refreshes.load(Ordering::SeqCst) > refreshes_before_reload,
        "generic input sources refresh after configuration reload"
    );

    let private_after_reload = "/vault set private.token AFTER_RELOAD_SECRET";
    terminal.send_line(private_after_reload).await;
    terminal.wait_for("generic vault command handled").await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    quiesce_checkpoint(&extension, &scope).await;
    let payload = checkpoint_participant(&extension)
        .capture(&scope)
        .await
        .expect("capture verbatim user history");
    let text = String::from_utf8_lossy(&payload);
    assert!(
        text.contains("user-secret=keep-me"),
        "user-authored history is preserved verbatim: {text}"
    );
    assert!(
        !text.contains("CONFIG-SECRET"),
        "application configuration must never be captured: {text}"
    );
    for private_input in [private_from_reloaded_history, private_after_reload] {
        assert!(
            !text.contains(private_input),
            "refined caller history must not enter the checkpoint: {text}"
        );
    }
    let value: serde_json::Value = serde_json::from_slice(&payload).expect("payload JSON");
    let entries: Vec<&str> = value["history"]["entries"]
        .as_array()
        .expect("entries array")
        .iter()
        .map(|entry| entry.as_str().expect("entry string"))
        .collect();
    assert_eq!(entries.as_slice(), &["alpha", "user-secret=keep-me"][..]);
    assert_eq!(read_history(&reloaded_path), reloaded_history);
    assert_no_temporary_history_files(directory.path());

    handle.abort();
    let _ = handle.await;
}


#[tokio::test]
async fn checkpoint_restore_filters_legacy_generic_process_only_entries_after_fingerprint_validation() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("cli-history");
    let process_only = "/vault set private.token LEGACY_PRIVATE_CHECKPOINT_SECRET";
    let unrelated = "ordinary prompt with private.token";
    let legacy_bytes = format!("alpha\n{process_only}\n{unrelated}\n");
    write_history(&path, &legacy_bytes);
    let fingerprint = checkpoint_fingerprint(legacy_bytes.as_bytes());
    let legacy_payload = serde_json::to_vec(&serde_json::json!({
        "version": 1,
        "history": {
            "path": path.to_str().expect("UTF-8 temporary path"),
            "entries": ["alpha", process_only, unrelated],
            "capture": fingerprint.clone(),
            "canonical": fingerprint,
        }
    }))
    .expect("legacy checkpoint payload");
    let config = CliConfig {
        history_file: Some(path.clone()),
        ..Default::default()
    };
    let private_fields = Arc::new(Mutex::new(vec!["private.token".to_string()]));

    write_history(&path, "alpha\n");
    let restore_scope = scope_with(&config);
    let _ = install_generic_private_history_caller(&restore_scope, Arc::clone(&private_fields));
    let restore_extension: Arc<dyn Extension> = Arc::new(FrontendCliExtension::new());
    restore_extension
        .init(&restore_scope)
        .await
        .expect("tamper-guard extension init");
    let participant = checkpoint_participant(&restore_extension);
    let error = match participant
        .prepare_restore(&restore_scope, 1, &legacy_payload)
        .await
    {
        Ok(_) => panic!("filtered history must not bypass the captured fingerprint"),
        Err(error) => error,
    };
    assert!(
        !error.to_string().contains("LEGACY_PRIVATE_CHECKPOINT_SECRET"),
        "checkpoint errors do not expose private history values"
    );
    assert_eq!(read_history(&path), "alpha\n");
    restore_extension
        .shutdown(&restore_scope)
        .await
        .expect("tamper-guard extension shutdown");

    write_history(&path, &legacy_bytes);
    let restore_scope = scope_with(&config);
    let _ = install_generic_private_history_caller(&restore_scope, private_fields);
    let restore_extension: Arc<dyn Extension> = Arc::new(FrontendCliExtension::new());
    restore_extension
        .init(&restore_scope)
        .await
        .expect("legacy extension init");
    let participant = checkpoint_participant(&restore_extension);
    let prepared = participant
        .prepare_restore(&restore_scope, 1, &legacy_payload)
        .await
        .expect("unchanged legacy baseline accepted");
    participant
        .apply_restore(&restore_scope, prepared)
        .await
        .expect("generic history refinement is applied in memory");
    assert_eq!(
        read_history(&path),
        legacy_bytes,
        "apply_restore does not write the backing file"
    );
    restore_extension
        .shutdown(&restore_scope)
        .await
        .expect("legacy extension shutdown");
    assert_eq!(
        read_history(&path),
        format!("alpha\n{unrelated}\n"),
        "restart removes refined process-only input but keeps unrelated history"
    );
    assert_no_temporary_history_files(directory.path());
}


#[tokio::test]
async fn checkpoint_restore_accepts_canonical_post_capture_save() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("cli-history");
    write_history(&path, "alpha\n");
    let config = CliConfig {
        history_file: Some(path.clone()),
        ..Default::default()
    };
    let scope = scope_with(&config);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    let payload = capture_history_payload(&scope, &extension, &mut terminal).await;

    handle.abort();
    let _ = handle.await;
    extension.shutdown(&scope).await.expect("post-capture save");
    assert_eq!(read_history(&path), "alpha\nbeta\n");

    let backend = Arc::new(InMemoryCheckpointBackend::new());
    stage_checkpoint(&backend, payload).await;
    let (io, mut terminal) = TerminalHarness::new();
    let (_extension, engine) = restore_engine(&config, &backend, io);
    engine.init().await.expect("canonical restore accepted");
    assert_eq!(read_history(&path), "alpha\nbeta\n");
    let runner = tokio::spawn(async move { engine.run().await });
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/exit").await;
    tokio::time::timeout(WAIT, runner)
        .await
        .expect("canonical restore run completes")
        .expect("canonical restore task joins")
        .expect("canonical restore run succeeds");

    assert_eq!(read_history(&path), "alpha\nbeta\n/exit\n");
    assert_no_temporary_history_files(directory.path());
}

#[tokio::test]
async fn checkpoint_restore_fails_closed_on_drift_and_malformed_payloads() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("cli-history");
    write_history(&path, "alpha\n");
    let config = CliConfig {
        history_file: Some(path.clone()),
        ..Default::default()
    };
    let scope = scope_with(&config);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    let payload = capture_history_payload(&scope, &extension, &mut terminal).await;

    handle.abort();
    let _ = handle.await;

    for mutated in ["other\n", "alph", "alpha\r\n", "alpha\nzeta\n", ""] {
        write_history(&path, mutated);
        let restore_scope = scope_with(&config);
        let restore_extension: Arc<dyn Extension> = Arc::new(FrontendCliExtension::new());
        restore_extension
            .init(&restore_scope)
            .await
            .expect("restore extension init");
        let participant = checkpoint_participant(&restore_extension);
        let error = match participant
            .prepare_restore(&restore_scope, 1, &payload)
            .await
        {
            Ok(_) => panic!("drifted history fails closed"),
            Err(error) => error,
        };
        let message = error.to_string();
        assert!(
            !message.contains("alpha") && !message.contains("beta"),
            "checkpoint errors must be value-free: {message}"
        );
        assert_eq!(read_history(&path), mutated);
        assert_no_temporary_history_files(directory.path());
        restore_extension
            .shutdown(&restore_scope)
            .await
            .expect("restore extension shutdown");
    }

    std::fs::remove_file(&path).expect("history removed");
    let restore_scope = scope_with(&config);
    let restore_extension: Arc<dyn Extension> = Arc::new(FrontendCliExtension::new());
    restore_extension
        .init(&restore_scope)
        .await
        .expect("restore extension init");
    let participant = checkpoint_participant(&restore_extension);
    assert!(participant
        .prepare_restore(&restore_scope, 1, &payload)
        .await
        .is_err());
    assert!(!path.exists());
    assert!(participant
        .prepare_restore(&restore_scope, 2, &payload)
        .await
        .is_err());
    assert!(participant
        .prepare_restore(&restore_scope, 1, b"not-json")
        .await
        .is_err());
    restore_extension
        .shutdown(&restore_scope)
        .await
        .expect("restore extension shutdown");
    assert_no_temporary_history_files(directory.path());
}

#[tokio::test]
async fn checkpoint_capture_excludes_none_era_and_disabled_history() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let unreadable = directory.path().join("history-directory");
    std::fs::create_dir(&unreadable).expect("unreadable history fixture");
    let config = CliConfig {
        history_file: Some(unreadable),
        ..Default::default()
    };
    let scope = scope_with(&config);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.wait_for("could not be loaded").await;
    terminal.send_line("ephemeral").await;
    terminal.wait_for(NO_CONTROLLER_SESSION_CREATION_FAILURE).await;
    quiesce_checkpoint(&extension, &scope).await;
    let payload = checkpoint_participant(&extension)
        .capture(&scope)
        .await
        .expect("capture disabled history");
    let value: serde_json::Value = serde_json::from_slice(&payload).expect("payload JSON");
    assert!(value["history"].is_null());
    assert!(!String::from_utf8_lossy(&payload).contains("ephemeral"));

    handle.abort();
    let _ = handle.await;

    let backend = Arc::new(InMemoryCheckpointBackend::new());
    stage_checkpoint(&backend, payload).await;
    let restore_config = CliConfig::default();
    let (io, mut terminal) = TerminalHarness::new();
    let (_extension, engine) = restore_engine(&restore_config, &backend, io);
    engine.init().await.expect("none restore accepted");
    let runner = tokio::spawn(async move { engine.run().await });
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/exit").await;
    tokio::time::timeout(WAIT, runner)
        .await
        .expect("none restore run completes")
        .expect("none restore task joins")
        .expect("none restore run succeeds");
    assert_no_temporary_history_files(directory.path());
}

#[tokio::test]
async fn checkpoint_capture_excludes_history_when_none_is_configured() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("ephemeral").await;
    terminal.wait_for(NO_CONTROLLER_SESSION_CREATION_FAILURE).await;

    quiesce_checkpoint(&extension, &scope).await;
    let payload = checkpoint_participant(&extension)
        .capture(&scope)
        .await
        .expect("capture None-configured history");
    let value: serde_json::Value = serde_json::from_slice(&payload).expect("payload JSON");
    assert!(value["history"].is_null());
    assert!(!String::from_utf8_lossy(&payload).contains("ephemeral"));

    handle.abort();
    let _ = handle.await;
}

#[tokio::test]
async fn checkpoint_restore_follows_current_config_without_migrating_captured_entries() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let first = directory.path().join("history-a");
    let second = directory.path().join("history-b");
    write_history(&first, "alpha\n");
    write_history(&second, "gamma\n");
    let config = CliConfig {
        history_file: Some(first.clone()),
        ..Default::default()
    };
    let scope = scope_with(&config);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    let payload = capture_history_payload(&scope, &extension, &mut terminal).await;

    handle.abort();
    let _ = handle.await;

    let backend = Arc::new(InMemoryCheckpointBackend::new());
    stage_checkpoint(&backend, payload.clone()).await;
    let restore_config = CliConfig {
        history_file: Some(second.clone()),
        ..Default::default()
    };
    let (io, mut terminal) = TerminalHarness::new();
    let (_extension, engine) = restore_engine(&restore_config, &backend, io);
    engine.init().await.expect("changed-path restore accepted");
    let runner = tokio::spawn(async move { engine.run().await });
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/exit").await;
    tokio::time::timeout(WAIT, runner)
        .await
        .expect("changed-path run completes")
        .expect("changed-path task joins")
        .expect("changed-path run succeeds");
    assert_eq!(read_history(&first), "alpha\n");
    assert_eq!(read_history(&second), "gamma\n/exit\n");
    assert_no_temporary_history_files(directory.path());

    let backend = Arc::new(InMemoryCheckpointBackend::new());
    stage_checkpoint(&backend, payload).await;
    let restore_config = CliConfig::default();
    let (io, mut terminal) = TerminalHarness::new();
    let (_extension, engine) = restore_engine(&restore_config, &backend, io);
    engine.init().await.expect("none-path restore accepted");
    let runner = tokio::spawn(async move { engine.run().await });
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/exit").await;
    tokio::time::timeout(WAIT, runner)
        .await
        .expect("none-path run completes")
        .expect("none-path task joins")
        .expect("none-path run succeeds");
    assert_eq!(read_history(&first), "alpha\n");
    assert_eq!(read_history(&second), "gamma\n/exit\n");
    assert_no_temporary_history_files(directory.path());
}

#[tokio::test]
async fn checkpoint_restore_accepts_absent_capture_baseline() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("cli-history");
    assert!(!path.exists());
    let config = CliConfig {
        history_file: Some(path.clone()),
        ..Default::default()
    };
    let scope = scope_with(&config);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    let payload = capture_history_payload(&scope, &extension, &mut terminal).await;

    handle.abort();
    let _ = handle.await;
    assert!(!path.exists());

    let backend = Arc::new(InMemoryCheckpointBackend::new());
    stage_checkpoint(&backend, payload).await;
    let (io, mut terminal) = TerminalHarness::new();
    let (_extension, engine) = restore_engine(&config, &backend, io);
    engine.init().await.expect("absent-baseline restore accepted");
    let runner = tokio::spawn(async move { engine.run().await });
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/exit").await;
    tokio::time::timeout(WAIT, runner)
        .await
        .expect("absent-baseline run completes")
        .expect("absent-baseline task joins")
        .expect("absent-baseline run succeeds");

    assert_eq!(read_history(&path), "beta\n/exit\n");
    assert_no_temporary_history_files(directory.path());
}

#[tokio::test]
async fn checkpoint_empty_history_requires_the_exact_capture_baseline() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("cli-history");
    let config = CliConfig {
        history_file: Some(path.clone()),
        ..Default::default()
    };
    let scope = scope_with(&config);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    quiesce_checkpoint(&extension, &scope).await;
    let payload = checkpoint_participant(&extension)
        .capture(&scope)
        .await
        .expect("capture empty history");

    handle.abort();
    let _ = handle.await;

    let restore_scope = scope_with(&config);
    let restore_extension: Arc<dyn Extension> = Arc::new(FrontendCliExtension::new());
    restore_extension
        .init(&restore_scope)
        .await
        .expect("restore extension init");
    let participant = checkpoint_participant(&restore_extension);

    // The captured baseline (absence) is acceptable.
    match participant
        .prepare_restore(&restore_scope, 1, &payload)
        .await
    {
        Ok(_) => {}
        Err(error) => panic!("exact absent baseline must be accepted: {error}"),
    }

    // Empty history wrote nothing, so a newly present zero-byte file is external drift, not
    // permission to accept an arbitrary no-write state.
    std::fs::write(&path, "").expect("zero-byte history fixture");
    let error = match participant
        .prepare_restore(&restore_scope, 1, &payload)
        .await
    {
        Ok(_) => panic!("zero-byte drift must fail closed"),
        Err(error) => error,
    };
    let message = error.to_string();
    assert!(
        !message.contains("alpha") && !message.contains("beta"),
        "checkpoint errors must be value-free: {message}"
    );

    // A present zero-byte capture baseline must likewise reject a later absence; the
    // canonical "no write" form cannot authorize arbitrary absent/empty drift.
    let zero_baseline = checkpoint_participant(&extension)
        .capture(&scope)
        .await
        .expect("capture zero-byte baseline");
    std::fs::remove_file(&path).expect("zero-byte history removed");
    assert!(participant
        .prepare_restore(&restore_scope, 1, &zero_baseline)
        .await
        .is_err());
    assert!(!path.exists());
    restore_extension
        .shutdown(&restore_scope)
        .await
        .expect("restore extension shutdown");
    assert_no_temporary_history_files(directory.path());
}

#[tokio::test]
async fn checkpoint_capture_fails_closed_when_active_history_is_unreadable() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("cli-history");
    write_history(&path, "alpha\n");
    let config = CliConfig {
        history_file: Some(path.clone()),
        ..Default::default()
    };
    let scope = scope_with(&config);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("beta").await;
    terminal.wait_for(NO_CONTROLLER_SESSION_CREATION_FAILURE).await;

    std::fs::remove_file(&path).expect("history removed");
    std::fs::create_dir(&path).expect("history replaced with a directory");
    quiesce_checkpoint(&extension, &scope).await;
    let error = checkpoint_participant(&extension)
        .capture(&scope)
        .await
        .expect_err("unreadable active history fails capture closed");
    let message = error.to_string();
    assert!(
        !message.contains("alpha") && !message.contains("beta"),
        "capture errors must be value-free: {message}"
    );
    assert!(path.is_dir());

    handle.abort();
    let _ = handle.await;
    assert_no_temporary_history_files(directory.path());
}

#[tokio::test]
async fn checkpoint_participant_set_mismatch_fails_closed_without_seeding() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("cli-history");
    write_history(&path, "alpha\n");
    let config = CliConfig {
        history_file: Some(path.clone()),
        ..Default::default()
    };

    let backend = Arc::new(InMemoryCheckpointBackend::new());
    let data = CheckpointData {
        format_version: CHECKPOINT_FORMAT_VERSION,
        generation: 0,
        participants: Vec::new(),
    };
    let staging = backend
        .stage(data, &[], None)
        .await
        .expect("empty generation stages");
    staging.commit().await.expect("empty generation commits");

    let (io, _terminal) = TerminalHarness::new();
    let (extension, engine) = restore_engine(&config, &backend, io);
    let error = engine
        .init()
        .await
        .expect_err("participant-set mismatch fails startup");
    assert!(matches!(error, CoreError::Checkpoint(_)));
    assert_eq!(read_history(&path), "alpha\n");
    extension
        .shutdown(&engine.root_scope())
        .await
        .expect("shutdown after failed restore");
    assert_no_temporary_history_files(directory.path());
}

#[tokio::test]
async fn plain_busy_input_enqueues_user_injection_and_prints_committed_root_once() {
    let scope = scope_with(&CliConfig::default());
    let controller = install_controller(&scope);
    controller
        .create_session(
            test_operation(&scope),
            Some("focus".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        )
        .await
        .expect("session creates");
    let session_id = SessionId::new("s-1");
    let root_target = InjectionTarget {
        session_id: session_id.clone(),
        agent_id: AgentId::new(format!("{}.agent-0", session_id.0)),
        execution_id: "exec-root".to_string(),
    };
    controller.set_injection_targets(vec![root_target.clone()]);
    let mut submissions = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("queued line").await;
    tokio::time::timeout(WAIT, async {
        while controller.injection_enqueues().is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("busy input reaches the controller");
    let calls = controller.injection_enqueues();
    assert_eq!(calls.len(), 1);
    let (source, target, request) = &calls[0];
    assert_eq!(source.kind(), "plain");
    assert_eq!(target, &root_target);
    assert_eq!(request.role, InjectionRole::User);
    assert_eq!(request.content, "queued line");
    assert_eq!(request.timeout_ms, None);
    assert!(
        tokio::time::timeout(Duration::from_millis(50), submissions.recv())
            .await
            .is_err(),
        "busy input must not submit a new turn"
    );
    terminal.drain_available();
    assert_eq!(
        terminal.occurrences("queued line"),
        0,
        "busy input must not echo before commit"
    );

    let committed = UserInjectionCommittedEvent {
        target: root_target.clone(),
        id: "injection-1".to_string(),
        source_id: "daemon".to_string(),
        content: "queued line".to_string(),
    };
    publish(
        &scope,
        &topics::TURN_INJECTION_USER_COMMITTED,
        committed.clone(),
    )
    .await;
    terminal.wait_for("queued line").await;
    publish(
        &scope,
        &topics::TURN_INJECTION_USER_COMMITTED,
        committed,
    )
    .await;
    publish(
        &scope,
        &topics::TURN_INJECTION_USER_COMMITTED,
        UserInjectionCommittedEvent {
            target: InjectionTarget {
                session_id: session_id.clone(),
                agent_id: AgentId::new(format!("{}.agent-0.child-1", session_id.0)),
                execution_id: "exec-child".to_string(),
            },
            id: "child-1".to_string(),
            source_id: "daemon".to_string(),
            content: "child secret".to_string(),
        },
    )
    .await;
    publish(
        &scope,
        &topics::TURN_INJECTION_UPDATED,
        TurnInjectionUpdatedEvent {
            target: root_target,
            id: Some("injection-1".to_string()),
            source_id: Some("daemon".to_string()),
            status: TurnInjectionStatus::Inserted,
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    terminal.drain_available();
    assert_eq!(
        terminal.occurrences("queued line"),
        1,
        "committed root content is printed exactly once"
    );
    assert_eq!(
        terminal.occurrences("child secret"),
        0,
        "child content never leaks into the root terminal"
    );

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn plain_rejected_busy_input_is_retained_for_process_recall_without_draft_claim() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let history_path = directory.path().join("history");
    let config = CliConfig {
        history_file: Some(history_path.clone()),
        ..Default::default()
    };
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    controller
        .create_session(
            test_operation(&scope),
            Some("focus".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
            None,
        )
        .await
        .expect("session creates");
    let live_status = controller.enable_live_status();
    live_status.set_busy(true);
    let mut submissions = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("rejected plain line").await;
    terminal
        .wait_for("input retained for process recall")
        .await;
    assert!(
        !terminal.output.contains("draft kept"),
        "plain rejection must not claim a nonexistent editor draft: {}",
        terminal.output
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(50), submissions.recv())
            .await
            .is_err(),
        "rejected plain input must not submit a new turn"
    );
    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
    let persisted = std::fs::read_to_string(&history_path).unwrap_or_default();
    assert!(
        !persisted.contains("rejected plain line"),
        "process-only recall must not persist as durable history: {persisted}"
    );
}
