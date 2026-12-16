//! Focused acceptance tests for `rcode-frontend-cli` (`CLI-ACC-01..12`).
//!
//! CTR-INV-07: terminal I/O is injected as in-memory duplex/streams, scopes own all state,
//! temporary directories are unique, and async synchronization never sleeps.

use async_trait::async_trait;
use rcode_core::{
    BoxFuture, CheckpointBackend, CheckpointData, CheckpointParticipant,
    CheckpointParticipation, ConfigDocument, ConfigPath, ConfigReloadOutcome, ConfigReloadStatus,
    CoreError, CoreResult, Engine, EngineBuilder, EventTopic, Extension, HookOutcome,
    InMemoryCheckpointBackend, InterruptSignalPayload, ParticipantSnapshot, QuiescePhase, Scope,
    ScopeFilter, CHECKPOINT_FORMAT_VERSION, HOOK_CONFIG_VALIDATE, HOOK_SIGNAL_INTERRUPT,
};
use rcode_frontend_cli::{create_extension, CliConfig, CliIo, FrontendCliExtension};
#[cfg(feature = "tui")]
use rcode_frontend_cli::TuiKeybindings;
use rcode_protocol::hooks;
use rcode_protocol::topics;
use rcode_protocol::{
    operation_message_kinds,
    session_metadata_keys, ActivityStatus, AgentId, CommandArgSpec, CommandAlternative,
    CommandContext, CommandFeedback, CommandGrammar, CommandInputPolicy,
    CommandInvocation, CommandOutput, CommandRegistry, CommandSpec, ContextMode,
    FrontendOutputDisplayEvent, FrontendOutputHookPayload,
    ModelFieldPatch, ModelSpec, OperationContext, OperationId, OperationIdIssuer,
    LlmEventStream, LlmProvider, LlmRequest, LlmResponse, ModelCatalogProducer,
    ModelCatalogSnapshot, ModelCatalogStatus, ModelCatalogUpdatedEvent, ProviderModelCatalog,
    ProviderModelInfo, ProviderRegistry,

    OperationMessage, OperationResult, OperationReloader, OperationSource, ReloadTerminalStatus,
    SafeReloadFailure, SessionCloseOutcome, SessionClosedEvent, SessionController,
    SessionCreatedEvent, SessionDeleteOutcome, SessionDeleteStatus, SessionDeletedEvent,
    SessionId, SessionLease, SessionMeta, SessionMetadataUpdatedEvent, SessionModelPatch,
    SessionStore, SharedCommand, StoreDeleteOutcome, StoreModelPatchOutcome,
    SubagentCompletedEvent, SubagentSpawnedEvent, TokenUsage, ToolCallCompletedEvent,
    ToolCallRequest, ToolFeedback, LlmErrorEvent, ToolCallResult, ToolCallStartedEvent,
    ToolOutputChunkEvent, TurnCancelOutcome, TurnCompletedEvent, TurnCompletionStatus, TurnId,
};
use rcode_config_contract::{
    ApplyTiming, ConfigEditor, Disclosure, EditOutcome, EditorError, EditorFuture,
    EditorMutationFuture, EditorReply, EditorStatus, FieldPath, Inspection, OverrideHint,
    PresentationKey, PresentationRow, SafeDisplayValue, SafePathCandidate, SaveConfirmation,
    SaveConfirmationKey, SaveOutcome, SaveStatus, SaveWarning, SourceFlags,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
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
    "[you · CLI] session creation failed: session controller unavailable";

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
                .map_or(false, |raw| {
                    ModelSpec::parse(raw).map_or(false, |current| current == model)
                });
            if !matches {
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
                .map_or(fallbacks.is_empty(), |raw| {
                    ModelSpec::parse_list(raw).map_or(false, |current| current == fallbacks)
                });
            if !matches {
                if fallbacks.is_empty() {
                    metadata.remove(session_metadata_keys::MODEL_FALLBACKS);
                } else {
                    metadata.insert(
                        session_metadata_keys::MODEL_FALLBACKS.to_string(),
                        ModelSpec::format_list(&fallbacks),
                    );
                }
                changed = true;
            }
        }
    }
    Ok(changed)
}

#[derive(Default)]
struct ControllerState {
    sessions: Vec<SessionMeta>,
    stored_sessions: Vec<SessionMeta>,
    attached: Vec<SessionId>,
    next_session: u64,
    created_operation_ids: Vec<OperationId>,
    created_directories: Vec<Option<PathBuf>>,
    cancelled: Vec<(SessionId, Option<TurnId>)>,
    closed: Vec<SessionId>,
    deleted_calls: Vec<(OperationId, SessionId)>,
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

    fn deleted_calls(&self) -> Vec<(OperationId, SessionId)> {
        self.state
            .lock()
            .expect("controller lock")
            .deleted_calls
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
            let meta = SessionMeta {
                session_id: SessionId::new(format!("s-{}", state.next_session)),
                title,
                directory: Some(directory),
                created_at_ms: 1,
                tags,
                metadata,
                extra: serde_json::Map::new(),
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
        metadata: BTreeMap<String, String>,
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
        self.state
            .lock()
            .expect("controller lock")
            .cancelled
            .push((session_id.clone(), turn_id.cloned()));
        complete_test_operation(
            &self.scope,
            operation,
            "turn.cancel",
            None,
            ActivityStatus::Succeeded,
            Some(session_id.clone()),
        )
        .await?;
        Ok(OperationResult {
            operation_id,
            outcome: TurnCancelOutcome { accepted: true },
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
        metadata: BTreeMap<String, String>,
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
        meta.metadata = metadata;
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
        let (title, directory) = rcode_command_contract::new_session_arguments(invocation);
        let controller = scope.require_service::<dyn SessionController>()?;
        let created = match controller
            .create_session(
                operation.nested(),
                title,
                Vec::new(),
                BTreeMap::new(),
                directory,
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
struct RegisteredReloadCommand {
    spec: CommandSpec,
}

impl RegisteredReloadCommand {
    fn new() -> Self {
        Self {
            spec: command_spec(
                "/reload",
                "/reload",
                "reload configuration",
                Vec::new(),
            ),
        }
    }
}

#[async_trait]
impl SharedCommand for RegisteredReloadCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, _invocation: &CommandInvocation) -> rcode_protocol::CommandKind {
        rcode_protocol::CommandKind::Action
    }

    fn feedback(&self) -> CommandFeedback {
        CommandFeedback::Direct
    }

    fn terminal(&self, _: &rcode_protocol::CommandInvocation) -> rcode_protocol::CommandTerminal {
        rcode_protocol::CommandTerminal::Reload
    }

    async fn execute(
        &self,
        scope: &Scope,
        operation: Option<OperationContext>,
        _context: &CommandContext,
        _invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        let operation = operation.ok_or_else(|| CoreError::External {
            extension: "frontend_cli_test".to_string(),
            message: "reload operation context is missing".to_string(),
        })?;
        let result = scope
            .require_service::<dyn OperationReloader>()?
            .reload_operation(operation)
            .await?;
        let status = match result.outcome.status {
            ConfigReloadStatus::Applied => "Applied",
            ConfigReloadStatus::Partial => "Partial",
            ConfigReloadStatus::Unchanged => "Unchanged",
        };
        Ok(CommandOutput {
            content: format!(
                "config reloaded: {status} (version {})",
                result.outcome.version
            ),
            is_error: false,
            extra: serde_json::Map::new(),
            presentation: None,
        })
    }
}

struct RegisteredDirectReloadCommand {
    spec: CommandSpec,
}

impl RegisteredDirectReloadCommand {
    fn new() -> Self {
        Self {
            spec: command_spec(
                "/reload",
                "/reload",
                "direct reload action",
                Vec::new(),
            ),
        }
    }
}

#[async_trait]
impl SharedCommand for RegisteredDirectReloadCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, _invocation: &CommandInvocation) -> rcode_protocol::CommandKind {
        rcode_protocol::CommandKind::Action
    }

    fn feedback(&self) -> CommandFeedback {
        CommandFeedback::Direct
    }

    fn terminal(&self, _: &rcode_protocol::CommandInvocation) -> rcode_protocol::CommandTerminal {
        rcode_protocol::CommandTerminal::None
    }

    async fn execute(
        &self,
        scope: &Scope,
        operation: Option<OperationContext>,
        _context: &CommandContext,
        _invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        let operation = operation.ok_or_else(|| CoreError::External {
            extension: "frontend_cli_test".to_string(),
            message: "direct reload operation context is missing".to_string(),
        })?;
        complete_test_operation(
            scope,
            operation,
            "test.direct_reload",
            None,
            ActivityStatus::Succeeded,
            None,
        )
        .await?;
        Ok(CommandOutput {
            content: "registered direct reload completed".to_string(),
            is_error: false,
            extra: serde_json::Map::new(),
            presentation: None,
        })
    }
}



fn command_spec(
    name: &str,
    usage: &str,
    summary: &str,
    arguments: Vec<CommandArgSpec>,
) -> CommandSpec {
    CommandSpec {
        name: name.to_string(),
        aliases: Vec::new(),
        usage: usage.to_string(),
        summary: summary.to_string(),
        input_policy: CommandInputPolicy::default(),
        grammar: CommandGrammar {
            alternatives: vec![CommandAlternative {
                arguments,
                options: Vec::new(),
                input_policy: None,
            }],
        },
    }
}


enum ReloadResponse {
    Outcome(ConfigReloadOutcome),
    Config(ConfigDocument),
    Error(String),
}

struct MockReloader {
    scope: Scope,
    responses: Mutex<VecDeque<ReloadResponse>>,
}

impl MockReloader {
    fn new(scope: Scope, responses: impl IntoIterator<Item = ReloadResponse>) -> Self {
        Self {
            scope,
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
                self.scope
                    .config_store()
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

#[derive(Clone)]
struct EditorStatusPlan {
    effective_version: u64,
    pending_paths: Vec<ConfigPath>,
    override_hint: OverrideHint,
    unsaved_entries: usize,
    saved_but_masked_entries: usize,
}

impl Default for EditorStatusPlan {
    fn default() -> Self {
        Self {
            effective_version: 1,
            pending_paths: Vec::new(),
            override_hint: OverrideHint::Unknown,
            unsaved_entries: 0,
            saved_but_masked_entries: 0,
        }
    }
}

impl EditorStatusPlan {
    fn into_status(self) -> EditorStatus {
        EditorStatus {
            effective_version: self.effective_version,
            pending_paths: self.pending_paths,
            override_hint: self.override_hint,
            save: SaveStatus {
                unsaved_entries: self.unsaved_entries,
                saved_but_masked_entries: self.saved_but_masked_entries,
            },
        }
    }
}

enum ProbeSaveResult {
    Saved { entry_count: usize, saved_but_masked: usize },
    ConfirmationRequired,
    InvalidConfirmation,
    NoEntries,
}

struct MockConfigEditor {
    scope: Scope,
    inspection_paths: Mutex<Vec<Option<String>>>,
    set_calls: Mutex<Vec<(String, String, OperationSource)>>,
    unset_calls: Mutex<Vec<(String, OperationSource)>>,
    save_calls: Mutex<Vec<(Option<SaveConfirmationKey>, OperationSource)>>,
    issued_confirmation_keys: Mutex<Vec<SaveConfirmationKey>>,
    save_results: Mutex<VecDeque<ProbeSaveResult>>,
    statuses: Mutex<VecDeque<EditorStatusPlan>>,
    status_calls: AtomicUsize,
}

impl MockConfigEditor {
    fn new(
        scope: Scope,
        statuses: impl IntoIterator<Item = EditorStatusPlan>,
        save_results: impl IntoIterator<Item = ProbeSaveResult>,
    ) -> Self {
        Self {
            scope,
            inspection_paths: Mutex::new(Vec::new()),
            set_calls: Mutex::new(Vec::new()),
            unset_calls: Mutex::new(Vec::new()),
            save_calls: Mutex::new(Vec::new()),
            issued_confirmation_keys: Mutex::new(Vec::new()),
            save_results: Mutex::new(save_results.into_iter().collect()),
            statuses: Mutex::new(statuses.into_iter().collect()),
            status_calls: AtomicUsize::new(0),
        }
    }

    fn save_call_keys(&self) -> Vec<Option<SaveConfirmationKey>> {
        self.save_calls
            .lock()
            .expect("save calls lock")
            .iter()
            .map(|(key, _)| key.clone())
            .collect()
    }

    fn mutation_sources(&self) -> Vec<OperationSource> {
        let set_sources = self
            .set_calls
            .lock()
            .expect("set calls lock")
            .iter()
            .map(|(_, _, source)| *source)
            .collect::<Vec<_>>();
        let unset_sources = self
            .unset_calls
            .lock()
            .expect("unset calls lock")
            .iter()
            .map(|(_, source)| *source)
            .collect::<Vec<_>>();
        let save_sources = self
            .save_calls
            .lock()
            .expect("save calls lock")
            .iter()
            .map(|(_, source)| *source)
            .collect::<Vec<_>>();
        set_sources
            .into_iter()
            .chain(unset_sources)
            .chain(save_sources)
            .collect()
    }
}

fn safe_prompt_row() -> PresentationRow {
    PresentationRow {
        key: PresentationKey::new(
            "frontend.cli.prompt",
            FieldPath::new(&["frontend", "cli", "prompt"]),
        ),
        default: Disclosure::Known(Some(SafeDisplayValue::from_owner_projection(
            "default prompt",
        ))),
        effective: Disclosure::Known(SafeDisplayValue::from_owner_projection("safe prompt")),
        apply: Disclosure::Known(ApplyTiming::Immediate),
        pending: Disclosure::Known(false),
        source: Disclosure::Known(SourceFlags {
            built_in_default: true,
            ..SourceFlags::default()
        }),
    }
}

fn edit_outcome() -> EditOutcome {
    EditOutcome {
        reload: reload_outcome(ConfigReloadStatus::Unchanged, 1, Vec::new()),
    }
}

fn install_config_editor(scope: &Scope, editor: Arc<MockConfigEditor>) {
    let service: Arc<dyn ConfigEditor> = editor;
    scope
        .register_service::<dyn ConfigEditor>(service)
        .expect("config editor registers");
}

impl ConfigEditor for MockConfigEditor {
    fn inspect<'a>(&'a self, path: Option<String>) -> EditorFuture<'a, Inspection> {
        Box::pin(async move {
            self.inspection_paths
                .lock()
                .expect("inspection paths lock")
                .push(path);
            Ok(Inspection { rows: vec![safe_prompt_row()] })
        })
    }

    fn status<'a>(&'a self) -> EditorFuture<'a, EditorStatus> {
        Box::pin(async move {
            self.status_calls.fetch_add(1, Ordering::SeqCst);
            let plan = self
                .statuses
                .lock()
                .expect("status plans lock")
                .pop_front()
                .unwrap_or_default();
            Ok(plan.into_status())
        })
    }

    fn complete_path<'a>(
        &'a self,
        _prefix: &'a [String],
    ) -> EditorFuture<'a, Vec<SafePathCandidate>> {
        Box::pin(async {
            Ok(vec![SafePathCandidate {
                path: ConfigPath::new(["frontend", "cli", "prompt"])
                    .expect("prompt path is valid"),
                key: PresentationKey::new(
                    "frontend.cli.prompt",
                    FieldPath::new(&["frontend", "cli", "prompt"]),
                ),
                description: "the prompt displayed before each command",
            }])
        })
    }

    fn set<'a>(
        &'a self,
        path: String,
        raw_toml_value: String,
        source: OperationSource,
    ) -> EditorMutationFuture<'a, EditOutcome> {
        Box::pin(async move {
            self.set_calls
                .lock()
                .expect("set calls lock")
                .push((path, raw_toml_value, source));
            let operation = test_operation(&self.scope).with_source(source);
            let operation_id = operation.operation_id().clone();
            complete_test_operation(
                &self.scope,
                operation,
                "config.set",
                Some(operation_message_kinds::CONFIG_SET),
                ActivityStatus::Succeeded,
                None,
            )
            .await
            .expect("editor operation publishes");
            EditorReply {
                operation_id: Some(operation_id),
                outcome: Ok(edit_outcome()),
            }
        })
    }

    fn unset<'a>(
        &'a self,
        path: String,
        source: OperationSource,
    ) -> EditorMutationFuture<'a, EditOutcome> {
        Box::pin(async move {
            self.unset_calls
                .lock()
                .expect("unset calls lock")
                .push((path, source));
            let operation = test_operation(&self.scope).with_source(source);
            let operation_id = operation.operation_id().clone();
            complete_test_operation(
                &self.scope,
                operation,
                "config.unset",
                Some(operation_message_kinds::CONFIG_UNSET),
                ActivityStatus::Succeeded,
                None,
            )
            .await
            .expect("editor operation publishes");
            EditorReply {
                operation_id: Some(operation_id),
                outcome: Ok(edit_outcome()),
            }
        })
    }

    fn save<'a>(
        &'a self,
        confirmation: Option<SaveConfirmation>,
        source: OperationSource,
    ) -> EditorMutationFuture<'a, SaveOutcome> {
        Box::pin(async move {
            let confirmation_key = confirmation.map(SaveConfirmation::into_key);
            self.save_calls
                .lock()
                .expect("save calls lock")
                .push((confirmation_key.clone(), source));
            let result = self
                .save_results
                .lock()
                .expect("save results lock")
                .pop_front()
                .unwrap_or(ProbeSaveResult::NoEntries);
            let (operation_id, outcome) = match result {
                ProbeSaveResult::Saved {
                    entry_count,
                    saved_but_masked,
                } => {
                    let operation = test_operation(&self.scope).with_source(source);
                    let operation_id = operation.operation_id().clone();
                    complete_test_operation(
                        &self.scope,
                        operation,
                        "config.save",
                        Some(operation_message_kinds::CONFIG_SAVE),
                        ActivityStatus::Succeeded,
                        None,
                    )
                    .await
                    .expect("editor operation publishes");
                    (
                        Some(operation_id),
                        Ok(SaveOutcome::Saved {
                            entry_count,
                            saved_but_masked,
                        }),
                    )
                }
                ProbeSaveResult::ConfirmationRequired => {
                    assert!(confirmation_key.is_none(), "preview uses no confirmation");
                    let (token, key) = SaveConfirmation::issue();
                    self.issued_confirmation_keys
                        .lock()
                        .expect("issued confirmation keys lock")
                        .push(key);
                    (
                        None,
                        Ok(SaveOutcome::ConfirmationRequired {
                            token,
                            warnings: vec![SaveWarning::PlaintextSensitiveValue],
                        }),
                    )
                }
                ProbeSaveResult::InvalidConfirmation => {
                    let issued = self
                        .issued_confirmation_keys
                        .lock()
                        .expect("issued confirmation keys lock")
                        .last()
                        .cloned();
                    assert!(
                        confirmation_key
                            .as_ref()
                            .is_some_and(|key| Some(key) == issued.as_ref()),
                        "stale-plan test receives the exact private token"
                    );
                    (None, Err(EditorError::InvalidConfirmation))
                }
                ProbeSaveResult::NoEntries => (None, Ok(SaveOutcome::NoEntries)),
            };
            EditorReply {
                operation_id,
                outcome,
            }
        })
    }
}

// --- Harness helpers ---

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
        .register(Arc::new(RegisteredReloadCommand::new()))
        .expect("reload command registers");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("command registry service registers once");
}

fn install_direct_reload_registry(scope: &Scope) {
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register(Arc::new(RegisteredDirectReloadCommand::new()))
        .expect("direct reload command registers");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("command registry service registers once");
}




fn install_reloader(scope: &Scope, responses: impl IntoIterator<Item = ReloadResponse>) {
    let reloader: Arc<dyn OperationReloader> =
        Arc::new(MockReloader::new(scope.clone(), responses));
    scope
        .register_service::<dyn OperationReloader>(reloader)
        .expect("reloader service registers once");
}

fn install_outcome_reloader(scope: &Scope, outcome: ConfigReloadOutcome) {
    install_reloader(scope, [ReloadResponse::Outcome(outcome)]);
}

fn install_failing_reloader(scope: &Scope, reason: &str) {
    install_reloader(scope, [ReloadResponse::Error(reason.to_string())]);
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
    terminal: &mut TerminalHarness,
    config: &CliConfig,
    expected_prompt: &str,
) {
    scope
        .config_store()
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
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    install_outcome_reloader(
        &scope,
        reload_outcome(ConfigReloadStatus::Applied, 9, Vec::new()),
    );

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;

    for line in [
        "/new alpha",
        "/session ls",
        "/session sw s-1",
        "/config",
        "/reload",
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

    assert!(output.contains("[you · CLI] created session s-1"), "{output}");
    assert!(output.contains("Sessions"), "{output}");
    assert!(output.contains("s-1"), "{output}");
    assert!(output.contains("alpha"), "{output}");
    assert!(output.contains("focused session s-1"), "{output}");
    assert!(output.contains("No safely presentable settings."), "{output}");
    assert!(!output.contains("frontend.cli.prompt"), "{output}");
    assert!(!output.contains("  effective:"), "{output}");
    assert!(
        output.contains("[you · CLI] configuration reloaded"),
        "{output}"
    );
    assert!(output.contains("warning: /session rm"), "{output}");
    assert!(controller.closed_calls().is_empty());
    assert!(controller.deleted_calls().is_empty());
    assert!(output.contains("commands:"), "{output}");
    assert!(output.contains("/exit, /q"), "{output}");
    assert!(output.contains("/config"), "{output}");
    assert!(output.contains("/session "), "{output}");
    assert!(!output.contains("/sessions"), "{output}");
    assert!(!output.contains("/switch"), "{output}");
    assert!(!output.contains("/close"), "{output}");
    assert!(!output.contains("/thinking"), "{output}");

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
        .claim_configured_owner()
        .expect("claim catalog fixture provider owner");
    let provider: Arc<dyn LlmProvider> = Arc::new(CliCatalogProvider);
    owner
        .replace_all(vec![provider])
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
        .wait_for(&format!("[you · CLI] {summary}"))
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
            .matches("[you · CLI] Model catalog refresh:")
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
        .wait_for(&format!("[you · CLI] {summary}"))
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
            "/new alpha --dir {}",
            requested_directory.display()
        ))
        .await;
    terminal.wait_for("[you · CLI] created session s-1").await;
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
    terminal.drain_available();
    let output = terminal.output.clone();
    assert_eq!(output.matches("[you · CLI] created session s-1").count(), 1, "{output}");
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
    terminal.wait_for("[you · CLI] created session s-1").await;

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
    terminal.wait_for("[CLI #").await;
    terminal.wait_for("[RPC #").await;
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
    assert!(output.contains("[you · CLI] created session s-1"), "{output}");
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

    assert!(output.contains("/session "), "{output}");
    for local_command in ["/config", "/exit, /q"] {
        assert!(output.contains(local_command), "{output}");
    }
    assert!(!output.contains("/sessions"), "{output}");
    assert!(!output.contains("/switch"), "{output}");
    assert!(!output.contains("/close"), "{output}");
    assert!(!output.contains("/thinking"), "{output}");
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
    ] {
        send_line_with_prompt(&mut terminal, line).await;
    }
    send_line_with_prompt(&mut terminal, "/reload").await;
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
    assert!(output.contains("config reload failed"), "{output}");
    assert!(
        output.contains(
            "/config [show [path] | status | set <path> <raw TOML> | unset <path> | save [confirm]] — inspect or edit configuration"
        ),
        "{output}"
    );
    for fallback in ["/new", "/session", "/model", "/reload", "/config"] {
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
async fn config_editor_renders_safe_rows_and_fails_closed_on_stale_confirmation() {
    let scope = scope_with(&CliConfig::default());
    let pending_path = ConfigPath::new(["private", "pending"]).expect("pending path");
    let editor = Arc::new(MockConfigEditor::new(
        scope.clone(),
        [EditorStatusPlan {
            effective_version: 42,
            pending_paths: vec![pending_path],
            override_hint: OverrideHint::Present,
            unsaved_entries: 3,
            saved_but_masked_entries: 1,
        }],
        [
            ProbeSaveResult::Saved { entry_count: 2, saved_but_masked: 1 },
            ProbeSaveResult::ConfirmationRequired,
            ProbeSaveResult::InvalidConfirmation,
        ],
    ));
    install_config_editor(&scope, Arc::clone(&editor));
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;

    send_line_with_prompt(&mut terminal, "/config show \"frontend.cli.prompt\"").await;
    let expected_row = concat!(
        "Safe configuration settings:\n",
        "frontend.cli.prompt\n",
        "  default: default prompt\n",
        "  effective: safe prompt\n",
        "  apply: immediate\n",
        "  pending: no\n",
        "  source: built-in default"
    );
    assert!(terminal.output.contains(expected_row), "{}", terminal.output);

    send_line_with_prompt(&mut terminal, "/config status").await;
    let expected_status = concat!(
        "Configuration status:\n",
        "Effective version: 42\n",
        "Pending restart paths: 1\n",
        "Override hint: present\n",
        "Unsaved entries: 3\n",
        "Saved-but-masked entries: 1"
    );
    assert!(terminal.output.contains(expected_status), "{}", terminal.output);

    let raw_value = "[\"alpha\", { key = \"raw-private-token\" }]";
    send_line_with_prompt(
        &mut terminal,
        &format!("/config set \"odd.path\" {raw_value}"),
    )
    .await;
    send_line_with_prompt(&mut terminal, "/config unset \"odd.path\"").await;
    send_line_with_prompt(&mut terminal, "/config save").await;
    send_line_with_prompt(&mut terminal, "/config save").await;
    send_line_with_prompt(&mut terminal, "/config save confirm").await;
    send_line_with_prompt(&mut terminal, "/config save confirm").await;

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");

    assert_eq!(
        *editor.inspection_paths.lock().expect("inspection paths lock"),
        vec![Some("frontend.cli.prompt".to_string())]
    );
    let mutation_sources = editor.mutation_sources();
    assert_eq!(
        *editor.set_calls.lock().expect("set calls lock"),
        vec![("odd.path".to_string(), raw_value.to_string(), mutation_sources[0])]
    );
    assert_eq!(
        *editor.unset_calls.lock().expect("unset calls lock"),
        vec![("odd.path".to_string(), mutation_sources[1])]
    );
    assert_eq!(editor.status_calls.load(Ordering::SeqCst), 1);
    let save_calls = editor.save_call_keys();
    assert_eq!(save_calls.len(), 3);
    assert!(save_calls[0].is_none() && save_calls[1].is_none());
    let issued_keys = editor
        .issued_confirmation_keys
        .lock()
        .expect("issued confirmation keys lock");
    assert_eq!(issued_keys.len(), 1);
    assert!(save_calls[2].as_ref() == issued_keys.first());
    assert_eq!(mutation_sources.len(), 5);
    assert!(mutation_sources
        .iter()
        .all(|source| *source == mutation_sources[0]));
    assert_eq!(mutation_sources[0].kind(), "plain");

    assert!(output.contains("[you · CLI] configuration value updated"), "{output}");
    assert!(output.contains("Save confirmation required:"), "{output}");
    assert!(output.contains("Run /config save confirm to continue."), "{output}");
    assert_eq!(output.matches("[you · CLI] configuration saved").count(), 1);
    assert!(output.contains("[you · CLI] configuration override removed"), "{output}");
    assert!(!output.contains("Saved 2 entries; 1 remain in the live overlay."), "{output}");
    assert!(output.contains("invalid /config syntax"), "{output}");
    assert!(!output.contains("raw-private-token"), "{output}");
    assert!(!output.contains("private.pending"), "{output}");
    assert!(!output.contains("odd.path"), "{output}");
}

#[tokio::test]
async fn config_history_import_uses_verified_paths_and_current_descriptions() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let history_path = directory.path().join("history");
    std::fs::write(
        &history_path,
        concat!(
            "/config show frontend.cli.prompt\n",
            "/config unset frontend.cli.prompt\n",
            "/config show unverified.secret\n",
            "/config unset unverified.secret\n",
            "/config show\n",
            "/config status\n",
            "/config set frontend.cli.prompt \"private value\"\n",
        ),
    )
    .expect("history file is writable");
    let config = CliConfig {
        history_file: Some(history_path.clone()),
        ..CliConfig::default()
    };
    let scope = scope_with(&config);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;

    let paths = rcode_config_command::safe_completion_paths(&scope).await;
    let input = "/config show frontend.cli.prompt";
    let completion = rcode_protocol::complete_input_with_segments(
        input,
        input.len(),
        &[rcode_config_command::config_command_spec()],
        &rcode_protocol::CommandCompletionContext::default(),
        rcode_config_command::CONFIG_PATH_CANDIDATES,
        paths.paths(),
        None,
    )
    .expect("Protocol completes the verified config path");
    let candidate = completion
        .candidates
        .iter()
        .find(|candidate| candidate.label == "frontend.cli.prompt")
        .expect("Protocol suggests the verified config path");
    assert_eq!(candidate.description, "format the CLI input prompt");

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");

    let persisted = std::fs::read_to_string(&history_path).expect("history file is readable");
    assert!(persisted.contains("/config show frontend.cli.prompt\n"));
    assert!(persisted.contains("/config unset frontend.cli.prompt\n"));
    assert!(persisted.contains("/config show\n"));
    assert!(persisted.contains("/config status\n"));
    assert!(persisted.contains("/exit\n"));
    assert!(!persisted.contains("unverified.secret"));
    assert!(!persisted.contains("private value"));
    assert!(!output.contains("private value"));
}

#[tokio::test]
async fn config_commands_without_loader_use_fixed_feedback_and_never_dump_the_snapshot() {
    let private_value = "unrendered-snapshot-secret";
    let mut document = config_document(&CliConfig::default());
    document.insert(
        "private".to_string(),
        serde_json::json!({ "credential": private_value }),
    );
    let scope = Scope::new_root(document);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;

    for line in [
        "/config status",
        "/config set hidden.path secret-value",
        "/config unset hidden.path",
        "/config save",
        "/config save confirm",
        "/config show private.credential",
    ] {
        send_line_with_prompt(&mut terminal, line).await;
    }
    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");

    assert_eq!(output.matches("Configuration editor is unavailable.").count(), 4, "{output}");
    assert!(output.contains("invalid /config syntax"), "{output}");
    assert!(output.contains("No safe setting is registered for that path."), "{output}");
    assert!(!output.contains(private_value), "{output}");
    assert!(!output.contains("secret-value"), "{output}");
}

#[tokio::test]
async fn private_config_input_stays_out_of_plain_hooks_events_and_persisted_history() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let history_path = directory.path().join("history");
    let config = CliConfig {
        history_file: Some(history_path.clone()),
        ..CliConfig::default()
    };
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    let session = controller
        .create_session(
            test_operation(&scope),
            Some("existing".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
        )
        .await
        .expect("session exists")
        .outcome;
    let editor = Arc::new(MockConfigEditor::new(scope.clone(), [], []));
    install_config_editor(&scope, Arc::clone(&editor));
    let mut displayed = scope
        .event_bus()
        .subscribe(&topics::FRONTEND_OUTPUT_DISPLAY, ScopeFilter::All)
        .expect("display topic subscribes");
    let mut submitted = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");
    let hook_outputs = Arc::new(Mutex::new(Vec::<String>::new()));
    let hook_outputs_for_handler = Arc::clone(&hook_outputs);
    scope
        .hooks()
        .register(&hooks::FRONTEND_ON_OUTPUT_DISPLAY, 0, move |_scope, payload| {
            let hook_outputs = Arc::clone(&hook_outputs_for_handler);
            Box::pin(async move {
                hook_outputs
                    .lock()
                    .expect("output hook observations lock")
                    .push(payload.content.clone());
                Ok(HookOutcome::Continue)
            })
        })
        .expect("output hook registers");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;

    let escaped_space_input = "/config show path\\ ";
    let verified_show_input = "/config show frontend.cli.prompt";
    let verified_unset_input = "/config unset frontend.cli.prompt";
    for input in [
        "/config",
        "/config show",
        escaped_space_input,
        verified_show_input,
        "/config status",
        "/config unset safe.path",
        verified_unset_input,
        "/config save",
        "/config save confirm",
    ] {
        send_line_with_prompt(&mut terminal, input).await;
    }

    let raw_value = "\"RAW_PRIVATE_TOKEN\"";
    send_line_with_prompt(
        &mut terminal,
        &format!("/config set \"submitted.path\" {raw_value}"),
    )
    .await;
    send_line_with_prompt(&mut terminal, "/config show \"MALFORMED_PRIVATE_TOKEN").await;
    send_line_with_prompt(&mut terminal, "/config\"AMBIGUOUS_PRIVATE_TOKEN").await;
    send_line_with_prompt(&mut terminal, "/conf\"PREFIX_PRIVATE_TOKEN").await;

    let escaped_input = "\\/config ordinary shell-escaped prompt";
    let padded_escaped_input = format!("  {escaped_input}  ");
    let next_prompt = terminal.occurrences(PROMPT) + 1;
    terminal.send_line(&padded_escaped_input).await;
    let submitted = tokio::time::timeout(WAIT, submitted.recv())
        .await
        .expect("escaped leading slash is submitted as a prompt")
        .expect("submitted channel remains open");
    assert_eq!(submitted.payload.session_id, session.session_id);
    assert_eq!(submitted.payload.input, escaped_input);
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &session.session_id,
            &submitted.payload.turn_id,
            TurnCompletionStatus::Completed,
            None,
            None,
        ),
    )
    .await;
    terminal.wait_for_occurrences(PROMPT, next_prompt).await;

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");
    let display_events = drain_display_events(&mut displayed).await;
    let history = std::fs::read_to_string(&history_path).expect("history is persisted");

    let mutation_source = editor.mutation_sources()[0];
    let set_calls = editor.set_calls.lock().expect("set calls lock").clone();
    assert_eq!(
        set_calls,
        vec![(
            "submitted.path".to_string(),
            raw_value.to_string(),
            mutation_source,
        )]
    );

    assert!(output.contains("[you · CLI] configuration value updated"), "{output}");
    assert!(output.contains("[you · CLI] configuration override removed"), "{output}");
    assert!(!output.contains("Configuration change submitted."), "{output}");
    assert!(editor
        .inspection_paths
        .lock()
        .expect("inspection paths lock")
        .contains(&Some("path ".to_string())));

    let decoded_history = history
        .lines()
        .map(|encoded| encoded.replace("\\\\", "\\"))
        .collect::<Vec<_>>();
    assert_eq!(
        decoded_history,
        vec![
            "/config".to_string(),
            "/config show".to_string(),
            verified_show_input.to_string(),
            "/config status".to_string(),
            verified_unset_input.to_string(),
            "/config save".to_string(),
            "/config save confirm".to_string(),
            escaped_input.to_string(),
            "/exit".to_string(),
        ]
    );
    assert!(hook_outputs.lock().expect("hook observations lock").is_empty());
    assert!(display_events.is_empty());
    for marker in [
        "RAW_PRIVATE_TOKEN",
        "MALFORMED_PRIVATE_TOKEN",
        "AMBIGUOUS_PRIVATE_TOKEN",
        "PREFIX_PRIVATE_TOKEN",
    ] {
        assert!(!output.contains(marker), "{output}");
        assert!(!history.contains(marker), "{history}");
    }
}

#[tokio::test]
async fn config_reload_operation_message_is_not_repeated_by_lifecycle_events() {
    let scope = scope_with(&CliConfig::default());
    let editor = Arc::new(MockConfigEditor::new(scope.clone(), [], []));
    install_config_editor(&scope, Arc::clone(&editor));
    install_reload_registry(&scope);
    install_outcome_reloader(
        &scope,
        reload_outcome(ConfigReloadStatus::Applied, 9, Vec::new()),
    );
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    freeze_reload(&scope);

    send_line_with_prompt(&mut terminal, "/reload").await;
    terminal.wait_for("[you · CLI] configuration reloaded").await;

    for prompt in ["auto-one> ", "auto-two> "] {
        let config = CliConfig {
            prompt: prompt.to_string(),
            ..CliConfig::default()
        };
        scope
            .config_store()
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

    assert_eq!(editor.status_calls.load(Ordering::SeqCst), 0);
    assert_eq!(output.matches("[you · CLI] configuration reloaded").count(), 1, "{output}");
    assert!(!output.contains("Configuration overrides are present."), "{output}");
    assert!(!output.contains("config reloaded: v"), "{output}");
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
        assert_eq!(output.matches("[you · CLI] session deleted").count(), 1, "{output}");
        assert!(output.contains("/session "), "{output}");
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
    assert_eq!(output.matches("[you · CLI] session deleted").count(), 1, "{output}");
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
        .create_session(test_operation(&scope), None, Vec::new(), BTreeMap::new(), None)
        .await
        .expect("first session");
    controller
        .create_session(test_operation(&scope), None, Vec::new(), BTreeMap::new(), None)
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
    terminal.wait_for("[you · CLI] created session s-2").await;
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
    assert_eq!(output.matches("[you · CLI] created session s-2").count(), 1, "{output}");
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
    terminal.wait_for("[you · CLI] session creation failed").await;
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
    assert_eq!(output.matches("[you · CLI] session creation failed").count(), 1, "{output}");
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

    assert!(output.contains("inherits global agent_runtime defaults"), "{output}");
    assert!(output.contains("model override: openai/gpt-4.1:high"), "{output}");
    assert!(
        output.contains("model_fallbacks override: openai/o3:default,anthropic/claude-sonnet-4:default"),
        "{output}"
    );
    assert!(
        output.contains("model_fallbacks override: anthropic/claude-sonnet-4:default,openai/o3:default"),
        "{output}"
    );
    assert_eq!(output.matches("[you · CLI] model settings updated").count(), 5, "{output}");
    let model_feedback_lines = output
        .lines()
        .filter(|line| line.contains("[you · CLI] model settings updated"))
        .collect::<Vec<_>>();
    assert_eq!(model_feedback_lines.len(), 5, "{output}");
    assert!(
        model_feedback_lines
            .iter()
            .all(|line| line.trim_end().ends_with("[you · CLI] model settings updated")),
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
    assert!(sessions[0].metadata.is_empty());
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
        .wait_for("session s-unmanaged model override: openai/gpt-4.1:default")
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
    terminal.wait_for("[you · CLI] created session s-1").await;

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
        .wait_for("model override: anthropic/claude-sonnet-4:low")
        .await;
    terminal.wait_for("model_fallbacks override: openai/o3:default").await;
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
    terminal.wait_for("[you · CLI] created session s-2").await;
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

    let call = ToolCallRequest {
        id: "call-1".to_string(),
        name: "read".to_string(),
        arguments: serde_json::Map::new(),
    };
    publish(
        &scope,
        &topics::TOOL_CALL_STARTED,
        ToolCallStartedEvent {
            session_id: session_one.clone(),
            agent_id: AgentId::new("agent-1"),
            turn_id: turn_id.clone(),
            call: call.clone(),
        },
    )
    .await;
    publish(
        &scope,
        &topics::TOOL_CALL_OUTPUT_CHUNK,
        ToolOutputChunkEvent {
            session_id: session_one.clone(),
            agent_id: AgentId::new("agent-1"),
            turn_id: turn_id.clone(),
            call_id: "call-1".to_string(),
            stream: "stdout".to_string(),
            chunk: "tool-data\n".to_string(),
        },
    )
    .await;
    publish(
        &scope,
        &topics::TOOL_CALL_COMPLETED,
        ToolCallCompletedEvent {
            session_id: session_one.clone(),
            agent_id: AgentId::new("agent-1"),
            turn_id: turn_id.clone(),
            result: ToolCallResult {
                call_id: "call-1".to_string(),
                name: "read".to_string(),
                output: "tool-data".to_string(),
                is_error: false,
                truncated: false,
            },
            duration_ms: 3,
            feedback: ToolFeedback::Standard,
        },
    )
    .await;
    publish(
        &scope,
        &topics::AGENT_SUBAGENT_SPAWNED,
        SubagentSpawnedEvent {
            session_id: session_one.clone(),
            parent_agent_id: AgentId::new("agent-1"),
            child_agent_id: AgentId::new("child-1"),
            depth: 0,
            context_mode: ContextMode::Isolated,
            task_summary: "inspect".to_string(),
            operation_id: None,
        },
        )
    .await;
    publish(
        &scope,
        &topics::AGENT_SUBAGENT_COMPLETED,
        SubagentCompletedEvent {
            session_id: session_one.clone(),
            parent_agent_id: AgentId::new("agent-1"),
            child_agent_id: AgentId::new("child-1"),
            status: TurnCompletionStatus::Completed,
            output: "done".to_string(),
            total_usage: TokenUsage::default(),
            turn_metrics: None,
            operation_id: None,
        },
        )
    .await;
    terminal.wait_for("[tool] read started").await;
    terminal.wait_for("tool-data").await;
    terminal.wait_for("[tool] read ok (3 ms)").await;
    terminal.wait_for("[subagent] child-1 spawned: inspect").await;
    terminal.wait_for("[subagent] child-1 Completed").await;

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
    terminal.wait_for("[you · CLI] created session s-1").await;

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
    terminal.wait_for("[you · CLI] created session s-1").await;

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
    terminal.wait_for("[you · CLI] created session s-1").await;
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
    terminal.wait_for("[you · CLI] created session s-1").await;
    terminal.send_line("/new beta").await;
    terminal.wait_for("[you · CLI] created session s-2").await;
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
    terminal.wait_for("[you · CLI] created session s-1").await;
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
    terminal.wait_for("[you · CLI] created session s-1").await;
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
    terminal.wait_for("[you · CLI] created session s-1").await;
    terminal.send_line("/new beta").await;
    terminal.wait_for("[you · CLI] created session s-2").await;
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
    terminal.wait_for("[you · CLI] created session s-1").await;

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
    terminal.wait_for("[you · CLI] created session s-1").await;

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
    terminal.wait_for("[you · CLI] created session s-1").await;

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

    let scope = scope_with(&initial);
    install_controller(&scope);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for("boot> ").await;
    freeze_reload(&scope);
    terminal.send_line("/new alpha").await;
    terminal.wait_for("[you · CLI] created session s-1").await;

    // Hidden before the reload; the barrier is only rendered after both suppressed events.
    let pre_reload_session = SessionId::new("s-1");
    publish(
        &scope,
        &topics::TOOL_CALL_STARTED,
        ToolCallStartedEvent {
            session_id: pre_reload_session.clone(),
            agent_id: AgentId::new("agent-1"),
            turn_id: TurnId::new("pre-turn"),
            call: ToolCallRequest {
                id: "call-hidden".to_string(),
                name: "hidden_tool".to_string(),
                arguments: serde_json::Map::new(),
            },
        },
    )
    .await;
    publish(
        &scope,
        &topics::AGENT_SUBAGENT_SPAWNED,
        SubagentSpawnedEvent {
            session_id: pre_reload_session,
            parent_agent_id: AgentId::new("agent-1"),
            child_agent_id: AgentId::new("hidden-child"),
            depth: 0,
            context_mode: ContextMode::Isolated,
            task_summary: "hidden".to_string(),
            operation_id: None,
        },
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
    assert_eq!(terminal.occurrences("[tool] hidden_tool started"), 0);
    assert_eq!(terminal.occurrences("[subagent] hidden-child spawned"), 0);

    let updated = CliConfig {
        prompt: "live> ".to_string(),
        history_file: Some(history_path.clone()),
        enable_syntax_highlighting: true,
        enable_mouse_scroll: true,
        show_subagent_tree: true,
        show_tool_output: true,
        ..CliConfig::default()
    };
    scope
        .config_store()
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
    publish(
        &scope,
        &topics::TOOL_CALL_STARTED,
        ToolCallStartedEvent {
            session_id: session_id.clone(),
            agent_id: AgentId::new("agent-1"),
            turn_id: turn_id.clone(),
            call: ToolCallRequest {
                id: "call-post".to_string(),
                name: "post_tool".to_string(),
                arguments: serde_json::Map::new(),
            },
        },
    )
    .await;
    publish(
        &scope,
        &topics::TOOL_CALL_COMPLETED,
        ToolCallCompletedEvent {
            session_id: session_id.clone(),
            agent_id: AgentId::new("agent-1"),
            turn_id: turn_id.clone(),
            result: ToolCallResult {
                call_id: "call-post".to_string(),
                name: "post_tool".to_string(),
                output: "ok".to_string(),
                is_error: false,
                truncated: false,
            },
            duration_ms: 5,
            feedback: ToolFeedback::Standard,
        },
    )
    .await;
    publish(
        &scope,
        &topics::AGENT_SUBAGENT_SPAWNED,
        SubagentSpawnedEvent {
            session_id: session_id.clone(),
            parent_agent_id: AgentId::new("agent-1"),
            child_agent_id: AgentId::new("child-1"),
            depth: 0,
            context_mode: ContextMode::Isolated,
            task_summary: "audit".to_string(),
            operation_id: None,
        },
    )
    .await;
    terminal.wait_for("[tool] post_tool started").await;
    terminal.wait_for("[tool] post_tool ok (5 ms)").await;
    terminal.wait_for("[subagent] child-1 spawned: audit").await;

    let config_prompt_count = terminal.occurrences("live> ");
    terminal.send_line("/config").await;
    terminal
        .wait_for("No safely presentable settings.")
        .await;
    terminal
        .wait_for_occurrences("live> ", config_prompt_count + 1)
        .await;
    terminal.drain_available();
    let sensitive_config_input = "/config set private.api_key = fixture-only-sensitive-token";
    let prompt_count = terminal.occurrences("live> ");
    terminal.send_line(sensitive_config_input).await;
    terminal
        .wait_for_occurrences("live> ", prompt_count + 1)
        .await;
    terminal.send_line("/help").await;
    terminal.wait_for("commands:").await;
    terminal.send_line("/exit").await;

    finish_run(handle).await;
    let terminal_output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");
    assert!(
        !terminal_output.contains("fixture-only-sensitive-token"),
        "private config input must not be rendered: {}",
        terminal_output
    );
    assert!(!terminal_output.contains("config reloaded: v1 -> v2"), "{terminal_output}");

    let history = std::fs::read_to_string(&history_path).expect("history file is persisted");
    for expected in ["/config", "/help", "/exit"] {
        assert!(history.contains(expected), "history missing {expected:?}: {history}");
    }
    assert!(
        !history.contains("fixture-only-sensitive-token"),
        "raw config input must not be persisted: {history}"
    );
    assert!(
        !history.contains("/new alpha"),
        "None-era input must not migrate into the enabled history file: {history}"
    );
    assert_no_temporary_history_files(
        history_path.parent().expect("history file parent"),
    );
}

#[tokio::test]
async fn config_history_policy_filters_loaded_entries_across_switch_and_shutdown() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path_a = directory.path().join("history-a");
    let path_b = directory.path().join("history-b");
    write_history(
        &path_a,
        "alpha\n/config\n/config set loaded.path \"A_LOADED_PRIVATE_TOKEN\"\n/config show \"A_LOADED_MALFORMED_TOKEN\n/config\"A_LOADED_AMBIGUOUS_TOKEN\n",
    );
    write_history(
        &path_b,
        "beta\n/config status\n/config set loaded.path \"B_LOADED_PRIVATE_TOKEN\"\n/config show \"B_LOADED_MALFORMED_TOKEN\n/config\"B_LOADED_AMBIGUOUS_TOKEN\n",
    );

    let config = CliConfig {
        history_file: Some(path_a.clone()),
        ..CliConfig::default()
    };
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    let session = controller
        .create_session(
            test_operation(&scope),
            Some("history policy".to_string()),
            Vec::new(),
            BTreeMap::new(),
            None,
        )
        .await
        .expect("session exists")
        .outcome;
    let editor = Arc::new(MockConfigEditor::new(scope.clone(), [], []));
    install_config_editor(&scope, Arc::clone(&editor));
    let mut displayed = scope
        .event_bus()
        .subscribe(&topics::FRONTEND_OUTPUT_DISPLAY, ScopeFilter::All)
        .expect("display topic subscribes");
    let mut submitted_events = scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");
    let hook_outputs = Arc::new(Mutex::new(Vec::<String>::new()));
    let hook_outputs_for_handler = Arc::clone(&hook_outputs);
    scope
        .hooks()
        .register(&hooks::FRONTEND_ON_OUTPUT_DISPLAY, 0, move |_scope, payload| {
            let hook_outputs = Arc::clone(&hook_outputs_for_handler);
            Box::pin(async move {
                hook_outputs
                    .lock()
                    .expect("output hook observations lock")
                    .push(payload.content.clone());
                Ok(HookOutcome::Continue)
            })
        })
        .expect("output hook registers");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    freeze_reload(&scope);

    let inputs_a = [
        "/config status",
        "/config set LIVE_SET_PATH_SENTINEL \"A_LIVE_PRIVATE_TOKEN\"",
        "/config show \"A_LIVE_MALFORMED_TOKEN",
        "/config\"A_LIVE_AMBIGUOUS_TOKEN",
        "/config unset LIVE_UNSET_PATH_SENTINEL",
        "/config unset frontend.cli.prompt",
        "/config save",
    ];
    for input in inputs_a {
        send_line_with_prompt(&mut terminal, input).await;
    }
    let ordinary_input = "history policy ordinary prompt";
    let next_prompt = terminal.occurrences(PROMPT) + 1;
    terminal.send_line(ordinary_input).await;
    let submitted = tokio::time::timeout(WAIT, submitted_events.recv())
        .await
        .expect("ordinary input is submitted")
        .expect("submitted channel remains open");
    assert_eq!(submitted.payload.session_id, session.session_id);
    assert_eq!(submitted.payload.input, ordinary_input);
    publish(
        &scope,
        &topics::SESSION_TURN_COMPLETED,
        completion(
            &session.session_id,
            &submitted.payload.turn_id,
            TurnCompletionStatus::Completed,
            None,
            None,
        ),
    )
    .await;
    terminal.wait_for_occurrences(PROMPT, next_prompt).await;

    let mut with_b = config.clone();
    with_b.history_file = Some(path_b.clone());
    with_b.prompt = "history-b> ".to_string();
    commit_history_change(
        &scope,
        &mut terminal,
        &with_b,
        "history-b> ",
    )
    .await;

    let inputs_b = [
        "/config show",
        "/config set LIVE_SET_PATH_SENTINEL \"B_LIVE_PRIVATE_TOKEN\"",
        "/config show \"B_LIVE_MALFORMED_TOKEN",
        "/config\"B_LIVE_AMBIGUOUS_TOKEN",
        "/config unset LIVE_UNSET_PATH_SENTINEL",
        "/config unset frontend.cli.prompt",
        "/config save confirm",
    ];
    for input in inputs_b {
        send_line_with_prompt_text(&mut terminal, input, "history-b> ").await;
    }
    terminal.send_line("/exit").await;
    finish_run(handle).await;
    let output = terminal.drain().await;
    extension.shutdown(&scope).await.expect("shutdown");
    let hook_outputs = hook_outputs.lock().expect("hook observations lock").clone();
    let display_events = drain_display_events(&mut displayed).await;
    let history_a = read_history(&path_a);
    let history_b = read_history(&path_b);

    let mutation_sources = editor.mutation_sources();
    assert_eq!(
        *editor.set_calls.lock().expect("set calls lock"),
        vec![
            (
                "LIVE_SET_PATH_SENTINEL".to_string(),
                "\"A_LIVE_PRIVATE_TOKEN\"".to_string(),
                mutation_sources[0],
            ),
            (
                "LIVE_SET_PATH_SENTINEL".to_string(),
                "\"B_LIVE_PRIVATE_TOKEN\"".to_string(),
                mutation_sources[1],
            ),
        ]
    );
    assert!(output.contains("[you · CLI] configuration value updated"), "{output}");
    assert!(output.contains("[you · CLI] configuration override removed"), "{output}");
    assert!(!output.contains("Configuration change submitted."), "{output}");
    let config_inputs = [
        "/config status",
        "/config set LIVE_SET_PATH_SENTINEL \"A_LIVE_PRIVATE_TOKEN\"",
        "/config show \"A_LIVE_MALFORMED_TOKEN",
        "/config\"A_LIVE_AMBIGUOUS_TOKEN",
        "/config unset LIVE_UNSET_PATH_SENTINEL",
        "/config save",
        "/config show",
        "/config set LIVE_SET_PATH_SENTINEL \"B_LIVE_PRIVATE_TOKEN\"",
        "/config show \"B_LIVE_MALFORMED_TOKEN",
        "/config\"B_LIVE_AMBIGUOUS_TOKEN",
        "/config save confirm",
    ];
    for input in config_inputs {
        assert!(
            hook_outputs.iter().all(|content| !content.contains(input)),
            "private config input reached output hook: {hook_outputs:?}"
        );
        assert!(
            display_events
                .iter()
                .all(|event| !event.content.contains(input)),
            "private config input reached display events: {display_events:?}"
        );
    }
    assert!(
        hook_outputs
            .iter()
            .all(|content| !content.contains("configuration value updated")),
        "operation message reached output hook: {hook_outputs:?}"
    );
    assert!(
        display_events
            .iter()
            .all(|event| !event.content.contains("configuration value updated")),
        "operation message reached display events: {display_events:?}"
    );
    for marker in [
        "A_LOADED_PRIVATE_TOKEN",
        "A_LOADED_MALFORMED_TOKEN",
        "A_LOADED_AMBIGUOUS_TOKEN",
        "B_LOADED_PRIVATE_TOKEN",
        "B_LOADED_MALFORMED_TOKEN",
        "B_LOADED_AMBIGUOUS_TOKEN",
        "A_LIVE_PRIVATE_TOKEN",
        "A_LIVE_MALFORMED_TOKEN",
        "A_LIVE_AMBIGUOUS_TOKEN",
        "B_LIVE_PRIVATE_TOKEN",
        "B_LIVE_MALFORMED_TOKEN",
        "B_LIVE_AMBIGUOUS_TOKEN",
    ] {
        assert!(!output.contains(marker), "{output}");
        assert!(!history_a.contains(marker), "{history_a}");
        assert!(!history_b.contains(marker), "{history_b}");
        assert!(
            hook_outputs.iter().all(|content| !content.contains(marker)),
            "private config data reached output hook: {hook_outputs:?}"
        );
        assert!(
            display_events
                .iter()
                .all(|event| !event.content.contains(marker)),
            "private config data reached display events: {display_events:?}"
        );
    }
    assert_eq!(
        history_a,
        "alpha\n/config\n/config status\n/config unset frontend.cli.prompt\n/config save\nhistory policy ordinary prompt\n"
    );
    assert_eq!(
        history_b,
        "beta\n/config status\n/config show\n/config unset frontend.cli.prompt\n/config save confirm\n/exit\n"
    );
    assert_no_temporary_history_files(directory.path());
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
    let scope = scope_with(&config);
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
    let scope = scope_with(&config);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    freeze_reload(&scope);

    terminal.send_line("beta").await;
    terminal.wait_for(NO_CONTROLLER_SESSION_CREATION_FAILURE).await;

    let mut changed = config.clone();
    changed.history_file = Some(incoming.clone());
    changed.prompt = "incoming> ".to_string();
    scope
        .config_store()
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
    // retry history persistence without an explicit /reload.
    std::fs::remove_dir(&incoming).expect("incoming directory is removable");
    write_history(&incoming, "repaired\n");
    terminal.send_line("/help").await;
    terminal.wait_for("commands:").await;

    let mut unrelated = changed.clone();
    unrelated.prompt = "next> ".to_string();
    commit_history_change(
        &scope,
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
    let scope = scope_with(&config);
    install_outcome_reloader(
        &scope,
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
    scope
        .config_store()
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
    terminal.send_line("/reload").await;
    terminal.wait_for("[you · CLI] configuration already current").await;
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

    let scope = scope_with(&config);
    install_reload_registry(&scope);
    install_reloader(
        &scope,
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

    terminal.send_line("/reload").await;
    terminal
        .wait_for("history file could not be saved; history persistence disabled")
        .await;
    terminal
        .wait_for("[you · CLI] configuration reloaded")
        .await;
    assert!(outgoing.is_dir());
    assert_eq!(read_history(&incoming), "gamma\n");

    terminal.send_line("after-save-failure").await;
    terminal.wait_for_occurrences(NO_CONTROLLER_SESSION_CREATION_FAILURE, 2).await;
    assert_eq!(read_history(&incoming), "gamma\n");
    write_history(&incoming, "repaired\n");

    terminal.send_line("/reload").await;
    terminal
        .wait_for("[you · CLI] configuration already current")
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
    let scope = scope_with(&config);
    let pending = ConfigPath::new(["server", "port"]).expect("pending path");
    install_reloader(
        &scope,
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
        &mut terminal,
        &unrelated,
        "next> ",
    )
    .await;
    terminal.drain_available();
    assert_eq!(terminal.occurrences(history_notice), 1);

    terminal.send_line("/reload").await;
    terminal.wait_for("[you · CLI] configuration reload partially applied").await;
    terminal.wait_for_occurrences(history_notice, 2).await;
    assert_eq!(terminal.occurrences(history_notice), 2);
    assert!(!terminal.output.contains("config reload failed"));
    assert!(terminal.output.contains(history_notice));

    std::fs::remove_dir(&path).expect("unreadable fixture is removable");
    write_history(&path, "alpha\n");
    terminal.send_line("/reload").await;
    terminal.wait_for("[you · CLI] configuration already current").await;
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
    let scope = scope_with(&config);
    install_failing_reloader(&scope, "simulated reload failure");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for("could not be loaded").await;
    assert!(terminal
        .output
        .contains("history file could not be loaded; history persistence disabled"));
    let path_text = path.display().to_string();
    std::fs::remove_dir(&path).expect("unreadable fixture is removable");
    write_history(&path, "beta\n");

    terminal.send_line("/reload").await;
    terminal.wait_for("[you · CLI] configuration reload failed").await;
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
    let scope = scope_with(&config);
    install_reload_registry(&scope);
    install_outcome_reloader(
        &scope,
        reload_outcome(ConfigReloadStatus::Unchanged, 2, Vec::new()),
    );

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for("could not be loaded").await;
    std::fs::remove_dir(&path).expect("unreadable fixture is removable");
    write_history(&path, "repaired\n");

    terminal.send_line("/reload").await;
    terminal
        .wait_for("[you · CLI] configuration already current")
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
    let scope = scope_with(&config);
    install_reload_registry(&scope);
    install_failing_reloader(&scope, "simulated reload failure");

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for("could not be loaded").await;
    std::fs::remove_dir(&path).expect("unreadable fixture is removable");
    write_history(&path, "repaired\n");

    terminal.send_line("/reload").await;
    terminal.wait_for("[you · CLI] configuration reload failed").await;
    assert_eq!(terminal.occurrences("[you · CLI] configuration reload failed"), 1);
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

    terminal.send_line("/reload").await;
    terminal.wait_for("registered direct reload completed").await;
    assert_eq!(
        terminal.occurrences("registered direct reload completed"),
        1
    );
    assert!(!terminal
        .output
        .contains("[you · CLI] configuration already current"));

    terminal.send_line("/exit").await;
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}


#[tokio::test]
async fn invalid_frontend_cli_config_is_rejected_by_the_validate_hook() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    let (io, _terminal) = TerminalHarness::new();
    let extension: Arc<dyn Extension> = Arc::new(FrontendCliExtension::with_io(io));
    extension.init(&scope).await.expect("init registers validation");
    freeze_reload(&scope);

    let mut invalid = CliConfig::default();
    invalid.history_file = Some(PathBuf::new());
    let error = scope
        .config_store()
        .propose_reload(&scope, config_document(&invalid))
        .await
        .expect_err("empty history path is rejected");
    assert!(matches!(error, CoreError::ConfigReloadRejected { .. }));
    assert_eq!(scope.config().version(), 1);

    let mut invalid = CliConfig::default();
    invalid.local_state_dir = PathBuf::new();
    let error = scope.config_store()
        .propose_reload(&scope, config_document(&invalid))
        .await
        .expect_err("empty local state directory is rejected");
    assert!(matches!(error, CoreError::ConfigReloadRejected { .. }));
    assert_eq!(scope.config().version(), 1);

    let directory = tempfile::tempdir().expect("temporary directory");
    let mut valid = CliConfig::default();
    valid.local_state_dir = directory.path().join("local-state");
    let outcome = scope.config_store()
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
    let error = scope
        .config_store()
        .propose_reload(&scope, document)
        .await
        .expect_err("non-string prompt is rejected");
    assert!(matches!(error, CoreError::ConfigReloadRejected { .. }));
    assert_eq!(scope.config().version(), 2);
    let mut invalid_shared = ConfigDocument::new();
    invalid_shared.insert(
        "frontend".to_string(),
        serde_json::json!({ "top_status_bar": ["safe", 7] }),
    );
    let error = scope
        .config_store()
        .propose_reload(&scope, invalid_shared)
        .await
        .expect_err("malformed shared template is rejected");
    assert!(matches!(error, CoreError::ConfigReloadRejected { .. }));
    assert_eq!(scope.config().version(), 2);


    extension.shutdown(&scope).await.expect("shutdown");
}

#[tokio::test]
async fn cli_validator_checks_frontend_in_desired_and_effective_candidates() {
    let mut initial = config_document(&CliConfig::default());
    initial.insert("external".to_string(), serde_json::json!({ "restart": 1 }));
    let scope = Scope::new_root(initial);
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
    let outcome = scope
        .config_store()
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

    let config = CliConfig::default();
    let scope = scope_with(&config);
    let extension: Arc<dyn Extension> = Arc::new(FrontendCliExtension::new());
    extension.init(&scope).await.expect("valid startup config");
    freeze_reload(&scope);

    let mut duplicate = config.clone();
    duplicate.keybindings.scroll_down = "ctrl+c".to_string();
    let error = scope
        .config_store()
        .propose_reload(&scope, config_document(&duplicate))
        .await
        .expect_err("duplicate key chords are rejected");
    assert!(matches!(error, CoreError::ConfigReloadRejected { .. }));
    let active = active_cli_config(&scope);
    assert_eq!(active.keybindings, TuiKeybindings::default());
    assert_eq!(scope.config().version(), 1);
    let outcome = scope
        .config_store()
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

    let outcome = scope
        .config_store()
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

    let error = scope
        .config_store()
        .propose_reload(
            &scope,
            keybindings_document(serde_json::json!({
                "submit": "ctrl+s",
                "newline": "ctrl+s"
            })),
        )
        .await
        .expect_err("duplicate submit and newline bindings are rejected");
    assert!(matches!(error, CoreError::ConfigReloadRejected { .. }));
    assert_eq!(scope.config().version(), 3);

    let mut valid = config.clone();
    valid.keybindings.submit = "ctrl+s".to_string();
    valid.keybindings.scroll_down = "alt+down".to_string();
    assert_eq!(valid.keybindings.newline, "shift+enter");
    let outcome = scope
        .config_store()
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
async fn stop_ingress_returns_before_gated_reload_and_drain_producers_joins_it() {
    let config = CliConfig::default();
    let scope = scope_with(&config);
    let controller = install_controller(&scope);
    let (entered, release) = install_gated_reloader(&scope);

    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for(PROMPT).await;
    terminal.send_line("/reload").await;
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .expect("reload call entered its gate");

    tokio::time::timeout(WAIT, extension.quiesce(&scope, QuiescePhase::StopIngress))
        .await
        .expect("StopIngress must not wait for the admitted reload")
        .expect("StopIngress succeeds");
    assert!(!scope.cancellation().is_cancelled());

    let mut drain = Box::pin(extension.quiesce(&scope, QuiescePhase::DrainProducers));
    assert_future_pending(&mut drain, "DrainProducers").await;
    release.notify_one();
    tokio::time::timeout(WAIT, drain)
        .await
        .expect("DrainProducers joins the admitted reload")
        .expect("DrainProducers succeeds");

    terminal.wait_for("[you · CLI] configuration already current").await;
    assert!(controller.cancelled_calls().is_empty());
    assert!(!scope.cancellation().is_cancelled());

    scope.cancel();
    finish_run(handle).await;
    extension.shutdown(&scope).await.expect("shutdown");
}

// Spec: CLI-API-05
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
    terminal.send_line("/reload").await;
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

    terminal.wait_for("[you · CLI] configuration already current").await;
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
async fn checkpoint_capture_preserves_user_history_but_not_config_material() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("cli-history");
    write_history(&path, "alpha\n");
    let config = CliConfig {
        prompt: "CONFIG-SECRET> ".to_string(),
        history_file: Some(path.clone()),
        ..Default::default()
    };
    let scope = scope_with(&config);
    let (io, mut terminal) = TerminalHarness::new();
    let (extension, handle) = start(&scope, io).await;
    terminal.wait_for("CONFIG-SECRET> ").await;
    terminal.send_line("user-secret=keep-me").await;
    terminal.wait_for(NO_CONTROLLER_SESSION_CREATION_FAILURE).await;
    terminal.send_line("/config set").await;
    terminal.wait_for("invalid /config syntax").await;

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
    assert!(
        !text.contains("/config set"),
        "process-only editor input must not enter the checkpoint: {text}"
    );
    let value: serde_json::Value = serde_json::from_slice(&payload).expect("payload JSON");
    let entries: Vec<&str> = value["history"]["entries"]
        .as_array()
        .expect("entries array")
        .iter()
        .map(|entry| entry.as_str().expect("entry string"))
        .collect();
    assert_eq!(
        entries.as_slice(),
        &["alpha", "user-secret=keep-me"][..]
    );
    assert_eq!(read_history(&path), "alpha\n");
    assert_no_temporary_history_files(directory.path());

    handle.abort();
    let _ = handle.await;
}

#[tokio::test]
async fn checkpoint_restore_filters_legacy_process_only_entries_after_fingerprint_validation() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let path = directory.path().join("cli-history");
    let process_only = "/config set frontend.cli.history_file never-applied";
    let verified_show = "/config show frontend.cli.prompt";
    let verified_unset = "/config unset frontend.cli.prompt";
    let unverified_show = "/config show unverified.secret";
    let unverified_unset = "/config unset unverified.secret";
    let legacy_bytes = format!(
        "alpha\n{process_only}\n{verified_show}\n{verified_unset}\n{unverified_show}\n{unverified_unset}\n"
    );
    write_history(&path, &legacy_bytes);
    let fingerprint = checkpoint_fingerprint(legacy_bytes.as_bytes());
    let legacy_payload = serde_json::to_vec(&serde_json::json!({
        "version": 1,
        "history": {
            "path": path.to_str().expect("UTF-8 temporary path"),
            "entries": ["alpha", process_only, verified_show, verified_unset, unverified_show, unverified_unset],
            "capture": fingerprint.clone(),
            "canonical": fingerprint,
        }
    }))
    .expect("legacy checkpoint payload");
    let config = CliConfig {
        history_file: Some(path.clone()),
        ..Default::default()
    };

    // A filtered file would match a post-filter canonical fingerprint, but not the original
    // version-1 payload's baseline or canonical bytes.
    write_history(&path, "alpha\n");
    let restore_scope = scope_with(&config);
    let restore_extension: Arc<dyn Extension> = Arc::new(FrontendCliExtension::new());
    restore_extension
        .init(&restore_scope)
        .await
        .expect("tamper-guard extension init");
    let participant = checkpoint_participant(&restore_extension);
    assert!(
        participant
            .prepare_restore(&restore_scope, 1, &legacy_payload)
            .await
            .is_err(),
        "restore must compare the original payload fingerprints before filtering entries"
    );
    assert_eq!(read_history(&path), "alpha\n");
    restore_extension
        .shutdown(&restore_scope)
        .await
        .expect("tamper-guard extension shutdown");

    // The unchanged legacy baseline is accepted, then process-only and unverified path entries
    // are removed from in-memory history before the ordinary shutdown save.
    write_history(&path, &legacy_bytes);
    let restore_scope = scope_with(&config);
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
        .expect("legacy history restored in memory");
    assert_eq!(
        read_history(&path),
        legacy_bytes,
        "apply_restore does not write the backing file"
    );
    restore_extension
        .shutdown(&restore_scope)
        .await
        .expect("legacy extension shutdown");
    assert_eq!(read_history(&path), format!("alpha\n{verified_show}\n{verified_unset}\n"));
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
