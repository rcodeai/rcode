use super::*;
use crate::config::SharedFrontendTemplates;
use async_trait::async_trait;
use rcode_core::{ConfigDocument, ConfigSourceAuthority, ScopeFilter};
use rcode_protocol::{
    operation_message_kinds,
    ActivityStatus, AgentId, CommandFeedback, CommandInvocation, CommandKind, CommandOutput, CommandSpec,
    DialogMessage, FrontendPresentationEvent, LiveSessionStatus, ModelFieldPatch,
    OperationContext, OperationId, OperationIdIssuer, OperationResult, OperationSource,
    InjectionRequest, InjectionRole, InjectionTarget, PendingInjection,
    TurnInjectionStatus, TurnInjectionUpdatedEvent, UserInjectionCommittedEvent,
    SystemInjectionCommittedEvent,
    SessionCloseOutcome,
    SessionClosedEvent, SessionCreatedEvent, SessionDeleteOutcome, SessionDeleteStatus,
    SessionDeletedEvent, SessionLease, SessionMeta, SessionMetadataUpdatedEvent,
    SessionModelConfig, SessionModelPatch, SessionReplay, SessionReplayChildReply, SessionStore,
    safe_status_title, SharedCommand, StatusBarItemProvider, StatusBarUpdatedEvent,
    StatusDisplayInput, StatusValueDemand, StatusValueKind, StatusVariableDeclaration,
    StoreDeleteOutcome, StoreModelPatchOutcome,
    TurnCancelOutcome,
    TurnMetricsRecord, TurnMetricsSummary, TurnMetricsTotals, TurnMetricsView,
    LlmResponseChunkEvent, PresentationTarget,
    LlmEventStream, LlmProvider, LlmRequest, LlmResponse, ModelCatalogProducer,
    ModelCatalogSnapshot, ModelCatalogStatus, ProviderModelCatalog, ProviderModelInfo,
    ProviderRegistry,

};

use serde_json::{json, Map, Value};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

const WAIT: Duration = Duration::from_secs(5);
const RELIABLE_EVENT_CAPACITY: usize = 256;
fn local_operation_source_label() -> &'static str {
    if cfg!(feature = "tui") {
        "[you · tui]"
    } else {
        "[you · cli]"
    }
}

fn local_operation_source_kind() -> &'static str {
    if cfg!(feature = "tui") {
        "tui"
    } else {
        "plain"
    }
}

fn local_operation_receipt(content: &str) -> String {
    format!("{} {content}", local_operation_source_label())
}

fn meta(id: &str, title: Option<&str>) -> SessionMeta {
    SessionMeta {
        session_id: SessionId::new(id),
        title: title.map(str::to_string),
        directory: None,
        created_at_ms: 1,
        tags: Vec::new(),
        metadata: BTreeMap::new(),
        extra: Map::new(),
    }
}

fn live_status(scope_id: ScopeId) -> LiveSessionStatus {
    LiveSessionStatus {
        scope_id,
        title: None,
        role: None,
        created_at_ms: 1,
        busy: false,
        turn_active: false,
        primary_model: None,
        background_busy_count: None,
    }
}

fn fixture_error() -> CoreError {
    CoreError::External {
        extension: "frontend_cli_test".to_string(),
        message: "fixture failure".to_string(),
    }
}
fn issue_test_operation_id(scope: &Scope) -> CoreResult<OperationId> {
    let issuer = scope.get_or_init_service(|| Arc::new(OperationIdIssuer::new()));
    issuer.issue()
}

fn test_operation(scope: &Scope) -> OperationContext {
    OperationContext::new(issue_test_operation_id(scope).expect("operation ID issues"))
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

fn apply_test_model_patch(
    metadata: &mut BTreeMap<String, String>,
    patch: SessionModelPatch,
) -> CoreResult<bool> {
    let mut changed = false;
    match patch.primary {
        ModelFieldPatch::Preserve => {}
        ModelFieldPatch::Clear => {
            changed |= metadata.remove(session_metadata_keys::MODEL).is_some();
        }
        ModelFieldPatch::Set(primary) => {
            let matches = metadata
                .get(session_metadata_keys::MODEL)
                .is_some_and(|raw| {
                    ModelSpec::parse(raw).map_or(false, |current| current == primary)
                });
            if !matches {
                metadata.insert(session_metadata_keys::MODEL.to_string(), primary.to_string());
                changed = true;
            }
        }
        ModelFieldPatch::SetIfAbsent(primary) => {
            if !metadata.contains_key(session_metadata_keys::MODEL) {
                metadata.insert(session_metadata_keys::MODEL.to_string(), primary.to_string());
                changed = true;
            }
        }
        ModelFieldPatch::Prepend(_) | ModelFieldPatch::PrependReset(_) | ModelFieldPatch::SetResolved(_) => return Err(CoreError::Config("invalid primary patch".to_string())),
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
        ModelFieldPatch::Prepend(mut fallbacks) => {
            if let Some(raw) = metadata.get(session_metadata_keys::MODEL_FALLBACKS) {
                for model in ModelSpec::parse_list(raw)? {
                    if !fallbacks.contains(&model) {
                        fallbacks.push(model);
                    }
                }
            }
            let value = ModelSpec::format_list(&fallbacks);
            changed |= metadata.insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), value.clone()).as_ref() != Some(&value);
        }
        ModelFieldPatch::PrependReset(fallbacks) => {
            let value = ModelSpec::format_list(&fallbacks);
            changed |= metadata.insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), value.clone()).as_ref() != Some(&value);
        }
        ModelFieldPatch::SetResolved(fallbacks) => {
            let current = SessionModelConfig::from_metadata(metadata)?;
            let mut unique = Vec::new();
            for model in fallbacks {
                if current.primary.as_ref() != Some(&model) && !unique.contains(&model) {
                    unique.push(model);
                }
            }
            let raw = ModelSpec::format_list(&unique);
            if metadata.get(session_metadata_keys::MODEL_FALLBACKS) != Some(&raw) {
                metadata.insert(session_metadata_keys::MODEL_FALLBACKS.to_string(), raw);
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

#[derive(Clone, Copy, PartialEq, Eq)]
enum CreationEventMode {
    Matching,
    Mismatched,
    Missing,
}
fn metric_summary(root_turns: u64, subagent_turns: u64) -> TurnMetricsSummary {
    TurnMetricsSummary {
        root_turns,
        subagent_turns,
        subagent_totals: Some(TurnMetricsTotals::default()),
        ..TurnMetricsSummary::default()
    }
}

struct TestController {
    scope: Scope,
    created_event_mode: Mutex<CreationEventMode>,
    live: Mutex<Vec<SessionMeta>>,
    live_status: Mutex<HashMap<SessionId, LiveSessionStatus>>,
    stored: Vec<SessionMeta>,
    attached: Mutex<Vec<SessionId>>,
    loaded: Mutex<Vec<SessionId>>,
    created: Mutex<usize>,
    active_list_calls: Mutex<usize>,
    metric_reads: Mutex<Vec<SessionId>>,
    metrics: Mutex<HashMap<SessionId, TurnMetricsSummary>>,
    metric_gates: Mutex<VecDeque<(SessionId, oneshot::Receiver<Option<TurnMetricsSummary>>)>>,
    history_gates: Mutex<VecDeque<(SessionId, oneshot::Receiver<Vec<DialogMessage>>)>>,
    session_lease: Arc<tokio::sync::Mutex<()>>,
    delete_failures: Mutex<HashSet<SessionId>>,
    delete_event_suppressed: Mutex<HashSet<SessionId>>,
    close_waiting: Mutex<Option<oneshot::Sender<()>>>,
    fail_attach: Option<SessionId>,
    fail_seed: Option<SessionId>,
    replay: Mutex<Option<SessionReplay>>,
    replay_calls: Mutex<Vec<(SessionId, usize)>>,
    record_id_metric_reads: Mutex<Vec<(SessionId, Vec<String>)>>,
    exact_metrics: Mutex<Vec<TurnMetricsView>>,
    replay_error: bool,
    exact_metric_error: bool,
    exact_metrics_supported: bool,
    tool_presentations: Mutex<Option<Vec<ToolPresentation>>>,
    tool_detail_rows: Mutex<HashMap<String, ToolPresentation>>,
    tool_presentation_reads: Mutex<Vec<(SessionId, Option<String>, usize)>>,
    injection_targets: Mutex<Vec<InjectionTarget>>,
    pending_injections: Mutex<Vec<PendingInjection>>,
    injection_enqueues: Mutex<Vec<(OperationSource, InjectionTarget, InjectionRequest)>>,
    injection_pops: Mutex<Vec<(OperationSource, InjectionTarget, InjectionRole)>>,
    next_injection_id: Mutex<u64>,
    retry_failure: Mutex<Option<String>>,
    retry_gate: Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
    retried_sessions: Mutex<Vec<SessionId>>,
    creation_trust_summary: Mutex<String>,
    turn_submit_outcome: Mutex<Option<rcode_protocol::TurnSubmitResult>>,
    status_paths_directory: Mutex<Option<PathBuf>>,
    create_return_gate: Mutex<Option<oneshot::Receiver<()>>>,
}
#[async_trait]
impl SessionController for TestController {
    async fn create_session(
        &self,
        operation: OperationContext,
        title: Option<String>,
        tags: Vec<String>,
        metadata: BTreeMap<String, String>,
        directory: Option<PathBuf>,
        role: Option<String>,
    ) -> CoreResult<OperationResult<rcode_protocol::SessionCreateResult>> {
        let operation_id = operation.operation_id().clone();
        let created = {
            let mut created = self.created.lock().expect("created lock");
            *created += 1;
            *created
        };
        let mut created_meta = meta(&format!("session-created-{created}"), title.as_deref());
        created_meta.tags = tags;
        let directory = directory
            .unwrap_or_else(|| std::env::current_dir().expect("working directory exists"));
        created_meta.directory = Some(directory.canonicalize().unwrap_or(directory));
        created_meta.metadata = metadata;
        if let Some(role) = role.as_deref() {
            created_meta.extra.insert(
                "session_settings_v1".to_string(),
                serde_json::json!({
                    "agent_runtime.roles": {
                        "name": role,
                        "config": {}
                    }
                }),
            );
        }
        self.live.lock().expect("live lock").push(created_meta.clone());
        let store = self.scope.require_service::<dyn SessionStore>()?;
        store.create_session(created_meta.clone()).await?;

        let event_mode = *self
            .created_event_mode
            .lock()
            .expect("creation event mode lock");
        if event_mode != CreationEventMode::Missing {
            let event_operation_id = match event_mode {
                CreationEventMode::Matching => operation_id.clone(),
                CreationEventMode::Mismatched => issue_test_operation_id(&self.scope)?,
                CreationEventMode::Missing => unreachable!(),
            };
            self.scope
                .event_bus()
                .publish(
                    &topics::SESSION_CREATED,
                    &self.scope,
                    "frontend_cli_test",
                    None,
                    SessionCreatedEvent {
                        meta: created_meta.clone(),
                        scope_id: self.scope.id(),
                        operation_id: Some(event_operation_id),
                    },
                )
                .await?;
        }
        complete_test_operation(
            &self.scope,
            operation,
            "session.create",
            Some(operation_message_kinds::SESSION_CREATE),
            ActivityStatus::Succeeded,
            Some(created_meta.session_id.clone()),
        )
        .await?;
        let gate = self
            .create_return_gate
            .lock()
            .expect("create return gate lock")
            .take();
        if let Some(gate) = gate {
            let _ = gate.await;
        }
        Ok(OperationResult {
            operation_id,
            outcome: rcode_protocol::SessionCreateResult {
                meta: created_meta,
                workspace_trust_summary: self
                    .creation_trust_summary
                    .lock()
                    .expect("creation trust summary lock")
                    .clone(),
            },
        })
    }

    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        *self.active_list_calls.lock().expect("active list lock") += 1;
        Ok(self.live.lock().expect("live lock").clone())
    }

    async fn list_stored_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(self.stored.clone())
    }

    async fn attach_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        let operation_id = operation.operation_id().clone();
        self.attached
            .lock()
            .expect("attached lock")
            .push(session_id.clone());
        let attached = if self.fail_attach.as_ref() == Some(session_id) {
            Err(fixture_error())
        } else {
            self.live
                .lock()
                .expect("live lock")
                .iter()
                .find(|meta| &meta.session_id == session_id)
                .cloned()
                .or_else(|| {
                    self.stored
                        .iter()
                        .find(|meta| &meta.session_id == session_id)
                        .cloned()
                })
                .ok_or_else(fixture_error)
        };
        match attached {
            Ok(meta) => {
                {
                    let mut live = self.live.lock().expect("live lock");
                    if !live.iter().any(|existing| &existing.session_id == session_id) {
                        live.push(meta.clone());
                    }
                }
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
        if let Some(waiting) = self.close_waiting.lock().expect("close waiter lock").take() {
            let _ = waiting.send(());
        }
        let lease = Arc::clone(&self.session_lease).lock_owned().await;
        let closed = {
            let mut live = self.live.lock().expect("live lock");
            let previous_len = live.len();
            live.retain(|meta| &meta.session_id != session_id);
            live.len() != previous_len
        };
        drop(lease);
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
        let was_live = self
            .live
            .lock()
            .expect("live lock")
            .iter()
            .any(|meta| &meta.session_id == session_id);
        if was_live {
            self.close_session(
                operation.nested(),
                session_id,
                "confirmed delete".to_string(),
            )
            .await?;
        }
        let store = self.scope.require_service::<dyn SessionStore>()?;
        let store_outcome = if self
            .delete_failures
            .lock()
            .expect("delete failure lock")
            .contains(session_id)
        {
            StoreDeleteOutcome::NotFound
        } else {
            store.delete_session(session_id).await?
        };
        let status = match store_outcome {
            StoreDeleteOutcome::Deleted => {
                let suppressed = self
                    .delete_event_suppressed
                    .lock()
                    .expect("delete event suppression lock")
                    .contains(session_id);
                if !suppressed {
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
                }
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
        let updated_meta = store.update_session_metadata(session_id, metadata).await?;
        let changed = {
            let mut live = self.live.lock().expect("live lock");
            if let Some(live_meta) = live.iter_mut().find(|meta| &meta.session_id == session_id) {
                let changed = live_meta.metadata != updated_meta.metadata;
                *live_meta = updated_meta.clone();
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
                        meta: updated_meta.clone(),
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
            outcome: updated_meta,
        })
    }

    async fn patch_session_model(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<OperationResult<StoreModelPatchOutcome>> {
        let operation_id = operation.operation_id().clone();
        let store = self.scope.require_service::<dyn SessionStore>()?;
        let outcome = store
            .patch_session_model(session_id, resolve_controller_model_patch(patch))
            .await?;
        if let Some(live) = self
            .live
            .lock()
            .expect("live lock")
            .iter_mut()
            .find(|meta| &meta.session_id == session_id)
        {
            *live = outcome.meta.clone();
        }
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

    async fn read_live_session_status(
        &self,
        session_id: &SessionId,
        include_background_busy: bool,
    ) -> CoreResult<Option<LiveSessionStatus>> {
        let live_meta = self
            .live
            .lock()
            .expect("live lock")
            .iter()
            .find(|meta| &meta.session_id == session_id)
            .cloned();
        let Some(live_meta) = live_meta else {
            return Ok(None);
        };
        let mut status = self
            .live_status
            .lock()
            .expect("live status lock")
            .get(session_id)
            .cloned()
            .unwrap_or_else(|| LiveSessionStatus {
                scope_id: self.scope.id(),
                title: live_meta.title.clone(),
                role: live_meta.main_role().map(str::to_string),
                created_at_ms: live_meta.created_at_ms,
                busy: false,
                turn_active: false,
                primary_model: None,
                background_busy_count: None,
            });
        if !include_background_busy {
            status.background_busy_count = None;
        } else if status.background_busy_count.is_none() {
            let live_sessions = self.live.lock().expect("live lock").clone();
            let statuses = self
                .live_status
                .lock()
                .expect("live status lock")
                .clone();
            status.background_busy_count = Some(
                live_sessions
                    .iter()
                    .filter(|meta| &meta.session_id != session_id)
                    .filter(|meta| {
                        statuses
                            .get(&meta.session_id)
                            .is_some_and(|status| status.busy || status.turn_active)
                    })
                    .count(),
            );
        }
        Ok(Some(status))
    }

    fn live_status_paths(&self, session_id: &SessionId) -> Option<rcode_protocol::StatusPaths> {
        let directory = self
            .status_paths_directory
            .lock()
            .expect("status paths directory lock")
            .clone()?;
        let scope_id = self
            .live_status
            .lock()
            .expect("live status lock")
            .get(session_id)
            .map(|status| status.scope_id)
            .unwrap_or_else(|| self.scope.id());
        Some(rcode_protocol::StatusPaths {
            scope_id,
            directory: Some(directory),
            workspace_root: None,
            base_directory: None,
        })
    }

    async fn cancel_turn(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        _turn_id: Option<&TurnId>,
    ) -> CoreResult<OperationResult<TurnCancelOutcome>> {
        let operation_id = operation.operation_id().clone();
        complete_test_operation(
            &self.scope,
            operation,
            "turn.cancel",
            None,
            ActivityStatus::NoOp,
            Some(session_id.clone()),
        )
        .await?;
        Ok(OperationResult {
            operation_id,
            outcome: TurnCancelOutcome { accepted: false },
        })
    }

    async fn submit_turn_and_wait(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: TurnId,
        _input: String,
        _images: Vec<rcode_protocol::ImageInput>,
        _source_frontend: String,
        admission: Option<Arc<dyn rcode_protocol::TurnAdmissionObserver>>,
    ) -> CoreResult<OperationResult<rcode_protocol::TurnSubmitResult>> {
        if let Some(outcome) = self
            .turn_submit_outcome
            .lock()
            .expect("turn submit outcome lock")
            .take()
        {
            if let Some(admission) = admission.as_ref() {
                admission.accepted(session_id, &turn_id);
            }
            return Ok(OperationResult {
                operation_id: operation.operation_id().clone(),
                outcome,
            });
        }
        complete_test_operation(
            &self.scope,
            operation,
            "turn.submit",
            None,
            ActivityStatus::Failed,
            Some(session_id.clone()),
        )
        .await?;
        Err(fixture_error())
    }

    async fn retry_turn(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        _turn_id: TurnId,
        _source_frontend: String,
    ) -> CoreResult<OperationResult<rcode_protocol::TurnCompletedEvent>> {
        self.retried_sessions
            .lock()
            .expect("retried sessions lock")
            .push(session_id.clone());
        let gate = self
            .retry_gate
            .lock()
            .expect("retry gate lock")
            .clone();
        if let Some((entered, release)) = gate {
            entered.notify_one();
            release.notified().await;
        }
        let message = self
            .retry_failure
            .lock()
            .expect("retry failure lock")
            .clone()
            .unwrap_or_else(|| fixture_error().to_string());
        complete_test_operation(
            &self.scope,
            operation,
            "turn.submit",
            None,
            ActivityStatus::Failed,
            Some(session_id.clone()),
        )
        .await?;
        Err(CoreError::Config(message))
    }

    async fn load_session_messages(&self, session_id: &SessionId) -> CoreResult<Vec<DialogMessage>> {
        self.loaded.lock().expect("loaded lock").push(session_id.clone());
        if self.fail_seed.as_ref() == Some(session_id) {
            return Err(fixture_error());
        }
        let gate = {
            let mut gates = self.history_gates.lock().expect("history gates lock");
            gates.iter().position(|(id, _)| id == session_id)
                .and_then(|index| gates.remove(index).map(|(_, receiver)| receiver))
        };
        if let Some(gate) = gate {
            return Ok(gate.await.unwrap_or_default());
        }
        Ok(vec![DialogMessage::user(format!("history for {}", session_id.0), 1)])
    }

    async fn load_turn_metrics_summary(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Option<TurnMetricsSummary>> {
        let _lease = Arc::clone(&self.session_lease).lock_owned().await;
        self.metric_reads
            .lock()
            .expect("metric reads lock")
            .push(session_id.clone());
        let gate = {
            let mut gates = self.metric_gates.lock().expect("metric gates lock");
            gates
                .iter()
                .position(|(id, _)| id == session_id)
                .and_then(|index| gates.remove(index).map(|(_, receiver)| receiver))
        };
        if let Some(gate) = gate {
            return Ok(gate.await.unwrap_or(None));
        }
        Ok(self
            .metrics
            .lock()
            .expect("metrics lock")
            .get(session_id)
            .cloned())
    }

    async fn load_session_replay(
        &self,
        session_id: &SessionId,
        max_child_replies: usize,
    ) -> CoreResult<Option<SessionReplay>> {
        self.replay_calls
            .lock()
            .expect("replay calls lock")
            .push((session_id.clone(), max_child_replies));
        if self.replay_error {
            return Err(fixture_error());
        }
        Ok(self.replay.lock().expect("replay lock").clone())
    }

    async fn list_tool_presentations(
        &self,
        session_id: &SessionId,
        cursor: Option<&str>,
        limit: usize,
    ) -> CoreResult<Option<rcode_protocol::ToolPresentationPage>> {
        self.tool_presentation_reads
            .lock()
            .expect("tool presentation reads lock")
            .push((session_id.clone(), cursor.map(str::to_string), limit));
        Ok(self
            .tool_presentations
            .lock()
            .expect("tool presentations lock")
            .clone()
            .map(|items| rcode_protocol::ToolPresentationPage {
                items,
                next_cursor: None,
            }))
    }

    async fn view_tool_presentation(
        &self,
        _session_id: &SessionId,
        execution_id: &str,
        offset: usize,
        limit: usize,
    ) -> CoreResult<Option<rcode_protocol::ToolPresentationDetail>> {
        self.tool_detail_rows
            .lock()
            .expect("tool detail rows lock")
            .get(execution_id)
            .cloned()
            .map(|row| rcode_protocol::tool_presentation_detail(&row, offset, limit))
            .transpose()
    }

    async fn load_turn_metrics_by_record_ids(
        &self,
        session_id: &SessionId,
        record_ids: &[String],
    ) -> CoreResult<Option<Vec<TurnMetricsView>>> {
        self.record_id_metric_reads
            .lock()
            .expect("record ID metrics lock")
            .push((session_id.clone(), record_ids.to_vec()));
        if self.exact_metric_error {
            return Err(fixture_error());
        }
        if !self.exact_metrics_supported {
            return Ok(None);
        }
        Ok(Some(
            self.exact_metrics
                .lock()
                .expect("exact metrics lock")
                .iter()
                .filter(|metric| record_ids.contains(&metric.record.record_id))
                .cloned()
                .collect(),
        ))
    }

    async fn list_injection_targets(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<Vec<InjectionTarget>> {
        Ok(self
            .injection_targets
            .lock()
            .expect("injection targets lock")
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
            .pending_injections
            .lock()
            .expect("pending injections lock")
            .clone())
    }

    async fn enqueue_injection(
        &self,
        operation: OperationContext,
        target: &InjectionTarget,
        request: InjectionRequest,
    ) -> CoreResult<OperationResult<PendingInjection>> {
        if !self
            .injection_targets
            .lock()
            .expect("injection targets lock")
            .iter()
            .any(|live| live == target)
        {
            return Err(fixture_error());
        }
        let operation_id = operation.operation_id().clone();
        let source = operation.source();
        let entry = {
            let mut next = self.next_injection_id.lock().expect("injection ID lock");
            *next += 1;
            let sequence = *next;
            PendingInjection {
                id: format!("injection-{sequence}"),
                sequence,
                role: request.role,
                content: request.content.clone(),
                timeout_ms: request.timeout_ms,
                created_at_ms: 1,
                source_id: source.to_string(),
            }
        };
        self.injection_enqueues.lock().expect("enqueue lock").push((
            source,
            target.clone(),
            request,
        ));
        self.pending_injections
            .lock()
            .expect("pending injections lock")
            .push(entry.clone());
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

    async fn pop_injection(
        &self,
        operation: OperationContext,
        target: &InjectionTarget,
        role: InjectionRole,
    ) -> CoreResult<OperationResult<Option<PendingInjection>>> {
        if !self
            .injection_targets
            .lock()
            .expect("injection targets lock")
            .iter()
            .any(|live| live == target)
        {
            return Err(fixture_error());
        }
        let operation_id = operation.operation_id().clone();
        let source = operation.source();
        let popped = {
            let mut pending = self.pending_injections.lock().expect("pending injections lock");
            pending
                .iter()
                .rposition(|entry| entry.role == role)
                .map(|index| pending.remove(index))
        };
        self.injection_pops
            .lock()
            .expect("pop lock")
            .push((source, target.clone(), role));
        complete_test_operation(
            &self.scope,
            operation,
            "injection.pop",
            None,
            if popped.is_some() {
                ActivityStatus::Succeeded
            } else {
                ActivityStatus::NoOp
            },
            Some(target.session_id.clone()),
        )
        .await?;
        Ok(OperationResult {
            operation_id,
            outcome: popped,
        })
    }
}

struct TestStore {
    sessions: Mutex<Vec<SessionMeta>>,
}

#[async_trait]
impl SessionStore for TestStore {
    async fn create_session(&self, meta: SessionMeta) -> CoreResult<()> {
        self.sessions.lock().expect("store lock").push(meta);
        Ok(())
    }

    async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(self.sessions.lock().expect("store lock").clone())
    }

    async fn load_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta> {
        self.sessions.lock().expect("store lock").iter()
            .find(|meta| &meta.session_id == session_id).cloned().ok_or_else(fixture_error)
    }


    async fn update_session_metadata(
        &self,
        session_id: &SessionId,
        metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<SessionMeta> {
        let mut sessions = self.sessions.lock().expect("store lock");
        let meta = sessions
            .iter_mut()
            .find(|meta| &meta.session_id == session_id)
            .ok_or_else(fixture_error)?;
        apply_metadata_patch(&mut meta.metadata, metadata);
        Ok(meta.clone())
    }
    async fn patch_session_model(
        &self,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        let mut sessions = self.sessions.lock().expect("store lock");
        let meta = sessions
            .iter_mut()
            .find(|meta| &meta.session_id == session_id)
            .ok_or_else(fixture_error)?;
        let changed = apply_test_model_patch(&mut meta.metadata, patch)?;
        Ok(StoreModelPatchOutcome {
            meta: meta.clone(),
            changed,
        })
    }

    async fn delete_session(&self, session_id: &SessionId) -> CoreResult<StoreDeleteOutcome> {
        let mut sessions = self.sessions.lock().expect("store lock");
        let previous_len = sessions.len();
        sessions.retain(|meta| &meta.session_id != session_id);
        Ok(if sessions.len() == previous_len {
            StoreDeleteOutcome::NotFound
        } else {
            StoreDeleteOutcome::Deleted
        })
    }

    async fn lease_session(&self, _session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>> {
        Err(fixture_error())
    }
}

#[derive(Clone)]
struct ViewSnapshot {
    focused: Option<SessionId>,
    sessions: Vec<SessionId>,
    local_state_dir: PathBuf,
    status: BTreeMap<String, String>,
    top_status_bar: Vec<String>,
    bottom_status_bar: Vec<String>,
    model_spec_candidates: Vec<String>,

    sync_count: usize,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct SessionNoticeRecord {
    session_id: Option<SessionId>,
    kind: OutputKind,
    content: String,
    origin: SessionNoticeOrigin,
    stream_chunk: bool,
}

#[derive(Default)]
struct SurfaceLog {
    seeded: Vec<(SessionId, Vec<DialogMessage>)>,
    replayed: Vec<(SessionId, SessionReplay)>,
    hydrated_metrics: Vec<(SessionId, Vec<TurnMetricsView>)>,
    hydrated_tool_intervals: Vec<(SessionId, Vec<ToolPresentation>)>,
    forgotten: Vec<SessionId>,
    session_transcripts: HashMap<SessionId, Vec<String>>,
    session_notices: Vec<SessionNoticeRecord>,
    writes: Vec<String>,
    echoed_submissions: Vec<String>,
    injection_views: Vec<(SessionId, Vec<InjectionTarget>, Vec<PendingInjection>)>,
    restored_drafts: Vec<String>,
    committed_injections: Vec<(SessionId, InjectionRole, String)>,
    forgotten_committed_injections: Vec<(SessionId, CommittedInjectionIdentity)>,
    presentations: Vec<(Option<SessionId>, bool)>,
    presentation_outputs: Vec<(String, bool)>,
    presentation_targets: Vec<PresentationTarget>,
    preview_generations: Vec<Option<u64>>,
    prompt_explicit_at_seed: Vec<bool>,
    timeline: Vec<String>,
    catalog_syncs: Vec<(usize, Vec<String>)>,
    sync_count: usize,
    completion_draft: Option<(String, usize)>,
    #[cfg(feature = "tui")]
    completion_source_keys: Vec<Vec<String>>,
}

struct TestSurface {
    input: mpsc::UnboundedReceiver<InputEvent>,
    views: mpsc::UnboundedSender<ViewSnapshot>,
    log: Arc<Mutex<SurfaceLog>>,
    prompt_explicit: bool,
    status_bar: bool,
    retained_replay_record_ids: Option<Vec<String>>,
}

#[async_trait]
impl Surface for TestSurface {
    fn accepts_input_while_busy(&self) -> bool { true }
    fn isolates_session_transcripts(&self) -> bool { true }
    fn supports_status_bar(&self) -> bool { self.status_bar }
    fn completion_draft(&self) -> Option<(String, usize)> {
        self.log.lock().expect("surface lock").completion_draft.clone()
    }
    fn set_input_preview_generation(&mut self, generation: Option<u64>) {
        let mut log = self.log.lock().expect("surface lock");
        log.preview_generations.push(generation);
        log.timeline.push(format!("input-preview:{generation:?}"));
    }

    fn echo_submitted(&mut self, input: &str) -> std::io::Result<()> {
        self.log
            .lock()
            .expect("surface lock")
            .echoed_submissions
            .push(input.to_string());
        Ok(())
    }

    fn set_injection_view(
        &mut self,
        session_id: &SessionId,
        targets: &[InjectionTarget],
        pending_users: &[PendingInjection],
    ) {
        self.log
            .lock()
            .expect("surface lock")
            .injection_views
            .push((session_id.clone(), targets.to_vec(), pending_users.to_vec()));
    }

    fn restore_injection_draft(&mut self, content: String) {
        self.log
            .lock()
            .expect("surface lock")
            .restored_drafts
            .push(content);
    }

    fn committed_injection(
        &mut self,
        session_id: &SessionId,
        _identity: &CommittedInjectionIdentity,
        role: InjectionRole,
        content: &str,
    ) {
        self.log
            .lock()
            .expect("surface lock")
            .committed_injections
            .push((session_id.clone(), role, content.to_string()));
    }

    fn forget_committed_injections(
        &mut self,
        session_id: &SessionId,
        identities: &[CommittedInjectionIdentity],
    ) {
        let mut log = self.log.lock().expect("surface lock");
        for identity in identities {
            log.forgotten_committed_injections
                .push((session_id.clone(), identity.clone()));
        }
    }

    async fn write(&mut self, _kind: OutputKind, content: &str, _chunk: bool) -> CoreResult<()> {
        let mut log = self.log.lock().expect("surface lock");
        log.writes.push(content.to_string());
        log.timeline.push(format!("write:{content}"));
        Ok(())
    }
    async fn write_presentation(
        &mut self,
        session_id: Option<&SessionId>,
        output: &CommandOutput,
    ) -> CoreResult<()> {
        let mut log = self.log.lock().expect("surface lock");
        if let Some(presentation) = output.presentation.as_ref() {
            log.presentation_targets.push(presentation.target);
        }
        log.presentations
            .push((session_id.cloned(), output.presentation.is_some()));
        log.presentation_outputs
            .push((output.content.clone(), output.presentation.is_some()));
        log.writes.push(output.content.clone());
        log.timeline.push(format!(
            "presentation:{}",
            session_id.map_or("local", |session| session.0.as_str())
        ));
        Ok(())
    }
    async fn write_session(
        &mut self,
        session_id: Option<&SessionId>,
        kind: OutputKind,
        content: &str,
        stream_chunk: bool,
    ) -> CoreResult<()> {
        if let Some(session_id) = session_id {
            self.log
                .lock()
                .expect("surface lock")
                .session_transcripts
                .entry(session_id.clone())
                .or_default()
                .push(content.to_string());
        }
        self.write(kind, content, stream_chunk).await
    }
    async fn write_session_notice(
        &mut self,
        session_id: Option<&SessionId>,
        kind: OutputKind,
        content: &str,
        origin: SessionNoticeOrigin,
        _standard: bool,
        stream_chunk: bool,
    ) -> CoreResult<()> {
        self.log
            .lock()
            .expect("surface lock")
            .session_notices
            .push(SessionNoticeRecord {
                session_id: session_id.cloned(),
                kind,
                content: content.to_string(),
                origin,
                stream_chunk,
            });
        self.write_session(session_id, kind, content, stream_chunk)
            .await
    }

    async fn seed_session_history(
        &mut self,
        session_id: &SessionId,
        messages: &[DialogMessage],
    ) -> CoreResult<()> {
        let mut log = self.log.lock().expect("surface lock");
        log.seeded.push((session_id.clone(), messages.to_vec()));
        log.prompt_explicit_at_seed.push(self.prompt_explicit);
        log.timeline.push(format!("seed:{}", session_id.0));
        Ok(())
    }

    async fn seed_session_replay(
        &mut self,
        session_id: &SessionId,
        replay: SessionReplay,
    ) -> CoreResult<Vec<String>> {
        let record_ids = self.retained_replay_record_ids.clone().unwrap_or_else(|| {
            replay
                .root_messages
                .iter()
                .filter_map(DialogMessage::turn_display_anchor)
                .map(|anchor| anchor.record_id)
                .chain(
                    replay
                        .child_replies
                        .iter()
                        .map(|reply| reply.anchor.record_id.clone()),
                )
                .collect()
        });
        let mut log = self.log.lock().expect("surface lock");
        log.seeded
            .push((session_id.clone(), replay.root_messages.clone()));
        log.replayed.push((session_id.clone(), replay));
        log.prompt_explicit_at_seed.push(self.prompt_explicit);
        log.timeline.push(format!("seed-replay:{}", session_id.0));
        Ok(record_ids)
    }

    async fn hydrate_turn_footer_metrics(
        &mut self,
        session_id: &SessionId,
        metrics: Vec<TurnMetricsView>,
    ) -> CoreResult<()> {
        self.log
            .lock()
            .expect("surface lock")
            .hydrated_metrics
            .push((session_id.clone(), metrics));
        Ok(())
    }

    async fn hydrate_tool_interval_presentations(
        &mut self,
        session_id: &SessionId,
        presentations: &[ToolPresentation],
    ) -> CoreResult<()> {
        self.log
            .lock()
            .expect("surface lock")
            .hydrated_tool_intervals
            .push((session_id.clone(), presentations.to_vec()));
        Ok(())
    }

    async fn forget_session(&mut self, session_id: &SessionId) -> CoreResult<()> {
        let mut log = self.log.lock().expect("surface lock");
        log.forgotten.push(session_id.clone());
        log.session_transcripts.remove(session_id);
        log.timeline.push(format!("forget:{}", session_id.0));
        Ok(())
    }

    async fn finish_stream(&mut self) -> CoreResult<()> { Ok(()) }
    async fn show_prompt(&mut self, _prompt: &str) -> CoreResult<()> { Ok(()) }
    async fn next_input(&mut self) -> CoreResult<Option<InputEvent>> { Ok(self.input.recv().await) }

    fn sync(&mut self, view: &UiView<'_>) -> CoreResult<()> {
        self.prompt_explicit = view.prompt_explicit;
        let model_spec_candidates = view
            .model_catalog
            .specs
            .iter()
            .map(|candidate| candidate.value.clone())
            .collect::<Vec<_>>();
        #[cfg(feature = "tui")]
        let completion_source_keys = view
            .command_inputs
            .sources()
            .map(|source| source.key.to_string())
            .collect::<Vec<_>>();
        let sync_count = {
            let mut log = self.log.lock().expect("surface lock");
            let timeline_index = log.timeline.len();
            log.catalog_syncs
                .push((timeline_index, model_spec_candidates.clone()));
            #[cfg(feature = "tui")]
            log.completion_source_keys.push(completion_source_keys);
            log.sync_count += 1;
            log.timeline.push(format!(
                "sync:{}",
                view.focused.map_or("none", |session_id| session_id.0.as_str())
            ));
            log.sync_count
        };
        let _ = self.views.send(ViewSnapshot {
            focused: view.focused.cloned(),
            sessions: view.sessions.iter().map(|meta| meta.session_id.clone()).collect(),
            local_state_dir: view.config.cli.local_state_dir.clone(),
            status: (*view.status_items).clone(),
            top_status_bar: view.config.shared.top_status_bar.clone(),
            bottom_status_bar: view.config.shared.status_bar.clone(),
            sync_count,
            model_spec_candidates,
        });
        Ok(())
    }
}

struct AnswerFooterSurface {
    log: Arc<Mutex<SurfaceLog>>,
}

#[async_trait]
impl Surface for AnswerFooterSurface {
    fn accepts_input_while_busy(&self) -> bool {
        true
    }

    fn isolates_session_transcripts(&self) -> bool {
        true
    }

    fn supports_status_bar(&self) -> bool {
        true
    }

    async fn write(
        &mut self,
        _kind: OutputKind,
        content: &str,
        _stream_chunk: bool,
    ) -> CoreResult<()> {
        self.log
            .lock()
            .expect("surface log lock")
            .writes
            .push(content.to_string());
        Ok(())
    }

    async fn finish_stream(&mut self) -> CoreResult<()> {
        Ok(())
    }

    async fn show_prompt(&mut self, _prompt: &str) -> CoreResult<()> {
        Ok(())
    }

    async fn next_input(&mut self) -> CoreResult<Option<InputEvent>> {
        Ok(None)
    }

    fn sync(&mut self, _view: &UiView<'_>) -> CoreResult<()> {
        Ok(())
    }
    async fn write_answer(
        &mut self,
        origin: &crate::surface::AnswerOrigin,
        destination: Option<&SessionId>,
        content: &str,
        stream_chunk: bool,
    ) -> CoreResult<Option<crate::surface::AnswerOutputHandle>> {
        self.write_session_turn(
            destination,
            &origin.turn_id,
            OutputKind::Content,
            content,
            stream_chunk,
        )
        .await?;
        Ok(Some(crate::surface::AnswerOutputHandle {
            session_id: origin.session_id.clone(),
            transcript_id: 1,
            block_id: 1,
        }))
    }

    async fn mark_final_reply(
        &mut self,
        _handle: &crate::surface::AnswerOutputHandle,
        _anchor: TurnDisplayAnchor,
        _accepted_content: &str,
    ) -> CoreResult<bool> {
        Ok(true)
    }

    async fn hydrate_turn_footer_metrics(
        &mut self,
        session_id: &SessionId,
        metrics: Vec<TurnMetricsView>,
    ) -> CoreResult<()> {
        self.log
            .lock()
            .expect("surface log lock")
            .hydrated_metrics
            .push((session_id.clone(), metrics));
        Ok(())
    }
}

fn answer_footer_ui(
    scope: &Scope,
    controller: Arc<TestController>,
    session_id: &SessionId,
    log: Arc<Mutex<SurfaceLog>>,
) -> Ui {
    let service: Arc<dyn SessionController> = controller;
    scope
        .register_service::<dyn SessionController>(service)
        .expect("controller registers");
    let state = Arc::new(Mutex::new(CliState::default()));
    lock(&state).focused = Some(session_id.clone());
    let events = EventStreams::subscribe(scope).expect("event subscriptions");
    Ui::new(
        scope.clone(),
        state,
        Arc::new(DrainControl::new()),
        Box::new(AnswerFooterSurface { log }),
        events,
        Arc::new(ConfigResolutionContext::new(None)),
    )
}

struct PlainInjectionSurface {
    log: Arc<Mutex<SurfaceLog>>,
}

#[async_trait]
impl Surface for PlainInjectionSurface {
    fn accepts_input_while_busy(&self) -> bool {
        true
    }

    async fn write(
        &mut self,
        _kind: OutputKind,
        content: &str,
        _stream_chunk: bool,
    ) -> CoreResult<()> {
        self.log
            .lock()
            .expect("surface lock")
            .writes
            .push(content.to_string());
        Ok(())
    }

    async fn finish_stream(&mut self) -> CoreResult<()> {
        Ok(())
    }

    async fn show_prompt(&mut self, _prompt: &str) -> CoreResult<()> {
        Ok(())
    }

    async fn next_input(&mut self) -> CoreResult<Option<InputEvent>> {
        Ok(None)
    }

    fn sync(&mut self, _view: &UiView<'_>) -> CoreResult<()> {
        Ok(())
    }
}

fn replay_controller(
    scope: &Scope,
    replay: Option<SessionReplay>,
    exact_metrics: Vec<TurnMetricsView>,
) -> Arc<TestController> {
    Arc::new(TestController {
        scope: scope.clone(),
        created_event_mode: Mutex::new(CreationEventMode::Matching),
        live: Mutex::new(Vec::new()),
        live_status: Mutex::new(HashMap::new()),
        stored: Vec::new(),
        attached: Mutex::new(Vec::new()),
        loaded: Mutex::new(Vec::new()),
        created: Mutex::new(0),
        active_list_calls: Mutex::new(0),
        metric_reads: Mutex::new(Vec::new()),
        metrics: Mutex::new(HashMap::new()),
        metric_gates: Mutex::new(VecDeque::new()),
        history_gates: Mutex::new(VecDeque::new()),
        session_lease: Arc::new(tokio::sync::Mutex::new(())),
        close_waiting: Mutex::new(None),
        delete_failures: Mutex::new(HashSet::new()),
        delete_event_suppressed: Mutex::new(HashSet::new()),
        fail_attach: None,
        fail_seed: None,
        replay: Mutex::new(replay),
        replay_calls: Mutex::new(Vec::new()),
        record_id_metric_reads: Mutex::new(Vec::new()),
        exact_metrics: Mutex::new(exact_metrics),
        replay_error: false,
        exact_metric_error: false,
        exact_metrics_supported: true,
        tool_presentations: Mutex::new(None),
        tool_detail_rows: Mutex::new(HashMap::new()),
        tool_presentation_reads: Mutex::new(Vec::new()),
        injection_targets: Mutex::new(Vec::new()),
        pending_injections: Mutex::new(Vec::new()),
        injection_enqueues: Mutex::new(Vec::new()),
        injection_pops: Mutex::new(Vec::new()),
        next_injection_id: Mutex::new(0),
        retry_failure: Mutex::new(None),
        retry_gate: Mutex::new(None),
        retried_sessions: Mutex::new(Vec::new()),
        creation_trust_summary: Mutex::new("none".to_string()),
        turn_submit_outcome: Mutex::new(None),
        status_paths_directory: Mutex::new(None),
        create_return_gate: Mutex::new(None),
    })
}

fn replay_child_reply(
    session_id: &SessionId,
    agent_id: &AgentId,
    turn_id: &TurnId,
    record_id: &str,
) -> SessionReplayChildReply {
    SessionReplayChildReply {
        content: format!("reply {record_id}"),
        anchor: TurnDisplayAnchor {
            session_id: session_id.clone(),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            record_id: record_id.to_string(),
            root_record_id: "root-record".to_string(),
            parent_record_id: Some("root-record".to_string()),
            parent_agent_id: Some(AgentId::new("root-agent")),
            kind: TurnDisplayAnchorKind::FinalReply,
            root_reply_ordinal: Some(1),
            interval_index: None,
        },
    }
}

fn replay_metrics(
    record_id: &str,
    agent_id: &AgentId,
    turn_id: &TurnId,
) -> TurnMetricsView {
    TurnMetricsView {
        record: TurnMetricsRecord {
            record_id: record_id.to_string(),
            parent_record_id: Some("root-record".to_string()),
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            status: TurnCompletionStatus::Completed,
            completed_at_ms: 42,
            duration_ms: 12,
            totals: TurnMetricsTotals::default(),
            intervals: Vec::new(),
            response_ledger: false,
        },
        total_tokens: Some(5),
    }
}

fn replay_ui(
    scope: &Scope,
    controller: Arc<TestController>,
    session_id: &SessionId,
    log: Arc<Mutex<SurfaceLog>>,
    status_bar: bool,
    retained_record_ids: Option<Vec<String>>,
) -> Ui {
    let service: Arc<dyn SessionController> = controller;
    scope
        .register_service::<dyn SessionController>(service)
        .expect("controller registers");
    let state = Arc::new(Mutex::new(CliState::default()));
    lock(&state).focused = Some(session_id.clone());
    let (_input, input_rx) = mpsc::unbounded_channel();
    let (views, _views_rx) = mpsc::unbounded_channel();
    let events = EventStreams::subscribe(scope).expect("event subscriptions");
    Ui::new(
        scope.clone(),
        state,
        Arc::new(DrainControl::new()),
        Box::new(TestSurface {
            input: input_rx,
            views,
            log,
            prompt_explicit: false,
            status_bar,
            retained_replay_record_ids: retained_record_ids,
        }),
        events,
        Arc::new(ConfigResolutionContext::new(None)),
    )
}

fn test_status_declaration(key: &'static str) -> StatusVariableDeclaration {
    let mut demand = StatusValueDemand::default();
    let kind = match key {
        "session" | "role" => {
            demand.session_metadata = true;
            StatusValueKind::Text
        }
        "session_created_at_ms" => {
            demand.session_metadata = true;
            StatusValueKind::Timestamp
        }
        "turn_status" | "session_state" | "busy" => {
            demand.session_activity = true;
            StatusValueKind::Text
        }
        "model" => {
            demand.primary_model = true;
            StatusValueKind::Text
        }
        "background_busy_count" => {
            demand.background_busy_count = true;
            StatusValueKind::Count
        }
        "live_session_count" => {
            demand.live_session_count = true;
            StatusValueKind::Count
        }
        "config_version" => {
            demand.config_version = true;
            StatusValueKind::Count
        }
        "cache_rate" => {
            demand.turn_metrics_summary = true;
            StatusValueKind::Ratio
        }
        "recorded_root_turns" | "recorded_subagent_turns" => {
            demand.turn_metrics_summary = true;
            StatusValueKind::Count
        }
        "context_used_tokens"
        | "context_window_tokens"
        | "context_input_tokens"
        | "context_output_tokens"
        | "context_input_budget_tokens" => {
            demand.context = true;
            StatusValueKind::Count
        }
        "session_dir" | "session_dir_name" => {
            demand.paths = true;
            StatusValueKind::Text
        }
        _ => StatusValueKind::Text,
    };
    StatusVariableDeclaration {
        key,
        description: "test status",
        kind,
        demand,
    }
}

fn test_status_registry() -> Arc<StatusBarRegistry> {
    let registry = Arc::new(StatusBarRegistry::new());
    for key in [
        "session",
        "role",
        "session_created_at_ms",
        "turn_status",
        "session_state",
        "busy",
        "model",
        "background_busy_count",
        "live_session_count",
        "config_version",
        "cache_rate",
        "recorded_root_turns",
        "recorded_subagent_turns",
    ] {
        registry
            .register(Arc::new(TestStatus(key)))
            .expect("status provider registers");
    }
    registry
}

struct TestStatus(&'static str);

impl StatusBarItemProvider for TestStatus {
    fn declaration(&self) -> StatusVariableDeclaration {
        test_status_declaration(self.0)
    }

    fn value(&self, input: &StatusDisplayInput<'_>) -> Option<String> {
        match self.0 {
            "session" => {
                let id = input.session_id?;
                Some(match input.title {
                    Some(title) => safe_status_title(title, std::iter::once(id))
                        .map(|title| title.into_owned())
                        .unwrap_or_else(|| "session".to_string()),
                    None => "session".to_string(),
                })
            }
            "role" => input.role.map(str::to_string),
            "session_created_at_ms" => input.created_at_ms.map(|value| value.to_string()),
            "turn_status" => {
                input.session_id?;
                if input.busy == Some(true) || input.turn_active == Some(true) {
                    Some("turn running".to_string())
                } else if input.busy == Some(false) && input.turn_active == Some(false) {
                    Some(String::new())
                } else {
                    None
                }
            }
            "session_state" => {
                if input.busy == Some(true) || input.turn_active == Some(true) {
                    Some("busy".to_string())
                } else if input.session_id.is_some()
                    && input.busy == Some(false)
                    && input.turn_active == Some(false)
                {
                    Some("idle".to_string())
                } else {
                    None
                }
            }
            "busy" => input.busy.map(|busy| {
                if busy {
                    "true".to_string()
                } else {
                    "false".to_string()
                }
            }),
            "model" => input.primary_model.map(|model| model.to_string()),
            "background_busy_count" => input
                .background_busy_count
                .map(|count| count.to_string()),
            "live_session_count" => input
                .live_session_count
                .map(|count| count.to_string()),
            "config_version" => input.config_version.map(|version| version.to_string()),
            "cache_rate" => input.summary.map(|_| "0".to_string()),
            "recorded_root_turns" => input
                .summary
                .map(|summary| summary.root_turns.to_string()),
            "recorded_subagent_turns" => input
                .summary
                .map(|summary| summary.subagent_turns.to_string()),
            "context_used_tokens" => input
                .context
                .and_then(|context| context.used_tokens)
                .map(|value| value.to_string()),
            "context_window_tokens" => input
                .context
                .and_then(|context| context.observation.as_ref())
                .and_then(|observation| observation.context_window)
                .map(|value| value.to_string()),
            "context_input_tokens" => input
                .context
                .and_then(|context| context.observation.as_ref())
                .and_then(|observation| observation.input_tokens)
                .map(|value| value.to_string()),
            "context_output_tokens" => input
                .context
                .and_then(|context| context.observation.as_ref())
                .and_then(|observation| observation.output_tokens)
                .map(|value| value.to_string()),
            "context_input_budget_tokens" => input
                .context
                .and_then(|context| context.input_budget)
                .map(|value| value.to_string()),
            _ => None,
        }
    }
}


struct Harness {
    scope: Scope,
    authority: ConfigSourceAuthority,
    state: Arc<Mutex<CliState>>,
    controller: Arc<TestController>,
    log: Arc<Mutex<SurfaceLog>>,
    input: mpsc::UnboundedSender<InputEvent>,
    views: mpsc::UnboundedReceiver<ViewSnapshot>,
    task: JoinHandle<CoreResult<()>>,
    initial: ViewSnapshot,
    config_frozen: bool,
}

impl Harness {
    async fn start(
        directory: &Path,
        live: Vec<SessionMeta>,
        stored: Vec<SessionMeta>,
        fail_attach: Option<&str>,
        fail_seed: Option<&str>,
        registry: Option<Arc<CommandRegistry>>,
        status: Option<Arc<StatusBarRegistry>>,
    ) -> Self {
        Self::start_with_status_bar(
            directory,
            live,
            stored,
            fail_attach,
            fail_seed,
            registry,
            status,
            true,
        )
        .await
    }

    async fn start_with_status_bar(
        directory: &Path,
        live: Vec<SessionMeta>,
        stored: Vec<SessionMeta>,
        fail_attach: Option<&str>,
        fail_seed: Option<&str>,
        registry: Option<Arc<CommandRegistry>>,
        status: Option<Arc<StatusBarRegistry>>,
        status_bar: bool,
    ) -> Self {
        Self::start_with_shared_templates(
            directory,
            live,
            stored,
            fail_attach,
            fail_seed,
            registry,
            status,
            status_bar,
            SharedFrontendTemplates::default(),
        )
        .await
    }

    async fn start_without_summary_demand(
        directory: &Path,
        live: Vec<SessionMeta>,
        stored: Vec<SessionMeta>,
        fail_attach: Option<&str>,
        fail_seed: Option<&str>,
        registry: Option<Arc<CommandRegistry>>,
        status: Option<Arc<StatusBarRegistry>>,
    ) -> Self {
        let mut shared = SharedFrontendTemplates::default();
        shared.status_bar.clear();
        Self::start_with_shared_templates(
            directory,
            live,
            stored,
            fail_attach,
            fail_seed,
            registry,
            status,
            true,
            shared,
        )
        .await
    }

    async fn start_with_shared_templates(
        directory: &Path,
        live: Vec<SessionMeta>,
        stored: Vec<SessionMeta>,
        fail_attach: Option<&str>,
        fail_seed: Option<&str>,
        registry: Option<Arc<CommandRegistry>>,
        status: Option<Arc<StatusBarRegistry>>,
        status_bar: bool,
        shared: SharedFrontendTemplates,
    ) -> Self {
        let expected_session_ids = live.iter().chain(&stored)
            .map(|meta| meta.session_id.clone())
            .collect::<Vec<_>>();
        let config = CliConfig {
            prompt: "{bold}custom> ".to_string(),
            local_state_dir: directory.to_path_buf(),
            ..CliConfig::default()
        };
        let document = frontend_config_document(&config, &shared);
        let (scope, authority) = Scope::new_root_with_config_source(document);
        let controller = Arc::new(TestController {
            scope: scope.clone(),
            created_event_mode: Mutex::new(CreationEventMode::Matching),
            live: Mutex::new(live),
            live_status: Mutex::new(HashMap::new()),
            stored: stored.clone(),
            attached: Mutex::new(Vec::new()),
            loaded: Mutex::new(Vec::new()),
            created: Mutex::new(0),
            active_list_calls: Mutex::new(0),
            metric_reads: Mutex::new(Vec::new()),
            metrics: Mutex::new(HashMap::new()),
            metric_gates: Mutex::new(VecDeque::new()),
            history_gates: Mutex::new(VecDeque::new()),
            session_lease: Arc::new(tokio::sync::Mutex::new(())),
            close_waiting: Mutex::new(None),
            delete_failures: Mutex::new(HashSet::new()),
            delete_event_suppressed: Mutex::new(HashSet::new()),
            fail_attach: fail_attach.map(SessionId::new),
            fail_seed: fail_seed.map(SessionId::new),
            replay: Mutex::new(None),
            replay_calls: Mutex::new(Vec::new()),
            record_id_metric_reads: Mutex::new(Vec::new()),
            exact_metrics: Mutex::new(Vec::new()),
            replay_error: false,
            exact_metric_error: false,
            exact_metrics_supported: true,
            tool_presentations: Mutex::new(None),
            tool_detail_rows: Mutex::new(HashMap::new()),
            tool_presentation_reads: Mutex::new(Vec::new()),
            injection_targets: Mutex::new(Vec::new()),
            pending_injections: Mutex::new(Vec::new()),
            injection_enqueues: Mutex::new(Vec::new()),
            injection_pops: Mutex::new(Vec::new()),
            next_injection_id: Mutex::new(0),
            retry_failure: Mutex::new(None),
            retry_gate: Mutex::new(None),
            retried_sessions: Mutex::new(Vec::new()),
            creation_trust_summary: Mutex::new("none".to_string()),
            turn_submit_outcome: Mutex::new(None),
            status_paths_directory: Mutex::new(None),
        create_return_gate: Mutex::new(None),
        });
        let controller_service: Arc<dyn SessionController> = controller.clone();
        scope.register_service::<dyn SessionController>(controller_service).expect("controller registers");
        let store: Arc<dyn SessionStore> = Arc::new(TestStore { sessions: Mutex::new(stored) });
        scope.register_service::<dyn SessionStore>(store).expect("store registers");
        if let Some(registry) = registry {
            scope.register_service::<CommandRegistry>(registry).expect("registry registers");
        }
        let status = status.unwrap_or_else(test_status_registry);
        scope
            .register_service::<StatusBarRegistry>(status)
            .expect("status registers");
        let state = Arc::new(Mutex::new(CliState::default()));
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let (input, input_rx) = mpsc::unbounded_channel();
        let (views_tx, mut views) = mpsc::unbounded_channel();
        let events = EventStreams::subscribe(&scope).expect("event subscriptions");
        let ui = Ui::new(
            scope.clone(),
            Arc::clone(&state),
            Arc::new(DrainControl::new()),
            Box::new(TestSurface {
                input: input_rx,
                views: views_tx,
                log: Arc::clone(&log),
                prompt_explicit: false,
                status_bar,
                retained_replay_record_ids: None,
            }),
            events,
            Arc::new(ConfigResolutionContext::new(None)),
        );
        let task = tokio::spawn(ui.run());
        let initial = loop {
            let view = tokio::time::timeout(WAIT, views.recv()).await
                .expect("startup view arrives").expect("surface remains open");
            if expected_session_ids.iter().all(|id| view.sessions.contains(id)) {
                break view;
            }
        };
        Self { scope, authority, state, controller, log, input, views, task, initial, config_frozen: false }
    }

    fn send(&self, input: &str) {
        self.input.send(InputEvent::Line(input.to_string())).expect("surface accepts input");
    }
    fn gate_metrics(
        &self,
        session_id: &str,
    ) -> oneshot::Sender<Option<TurnMetricsSummary>> {
        let (sender, receiver) = oneshot::channel();
        self.controller
            .metric_gates
            .lock()
            .expect("metric gates lock")
            .push_back((SessionId::new(session_id), receiver));
        sender
    }

    fn gate_history(&self, session_id: &str) -> oneshot::Sender<Vec<DialogMessage>> {
        let (sender, receiver) = oneshot::channel();
        self.controller
            .history_gates
            .lock()
            .expect("history gates lock")
            .push_back((SessionId::new(session_id), receiver));
        sender
    }

    fn wait_for_close(&self) -> oneshot::Receiver<()> {
        let (sender, receiver) = oneshot::channel();
        *self.controller.close_waiting.lock().expect("close waiter lock") = Some(sender);
        receiver
    }

    fn set_metrics(&self, session_id: &str, summary: TurnMetricsSummary) {
        self.controller
            .metrics
            .lock()
            .expect("metrics lock")
            .insert(SessionId::new(session_id), summary);
    }

    fn metric_reads(&self) -> Vec<SessionId> {
        self.controller
            .metric_reads
            .lock()
            .expect("metric reads lock")
            .clone()
    }

    fn active_list_calls(&self) -> usize {
        *self
            .controller
            .active_list_calls
            .lock()
            .expect("active list lock")
    }

    async fn wait_for_metric_reads(&self, expected: usize) {
        tokio::time::timeout(WAIT, async {
            loop {
                if self.metric_reads().len() >= expected {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("metric query starts");
    }

    async fn wait_for_session_load(&self, session_id: &SessionId) {
        tokio::time::timeout(WAIT, async {
            loop {
                let loaded = self
                    .controller
                    .loaded
                    .lock()
                    .expect("loaded lock")
                    .contains(session_id);
                if loaded {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("survivor history load starts");
    }

    async fn wait_for_write(&mut self, content: &str) {
        let log = Arc::clone(&self.log);
        self.next_view(|_| {
            log.lock()
                .expect("surface lock")
                .writes
                .iter()
                .any(|line| line.contains(content))
        })
        .await;
    }
    async fn wait_for_logged_write(&self, content: &str) -> bool {
        tokio::time::timeout(WAIT, async {
            loop {
                let written = self
                    .log
                    .lock()
                    .expect("surface lock")
                    .writes
                    .iter()
                    .any(|line| line.contains(content));
                if written {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .is_ok()
    }

    async fn wait_for_forget(&self, session_id: &SessionId) {
        tokio::time::timeout(WAIT, async {
            loop {
                let forgotten = self
                    .log
                    .lock()
                    .expect("surface lock")
                    .forgotten
                    .contains(session_id);
                if forgotten {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("deletion event forgets the session");
    }
    async fn set_templates(&mut self, top: Vec<String>, bottom: Vec<String>) {
        if !self.config_frozen {
            self.scope
                .config_store()
                .freeze_startup()
                .expect("configuration freezes before template reload");
            self.config_frozen = true;
        }
        let (config, turn_footer) = {
            let state = lock(&self.state);
            (
                state.config.cli.clone(),
                state.config.shared.turn_footer.clone(),
            )
        };
        let shared = SharedFrontendTemplates {
            top_status_bar: top,
            status_bar: bottom,
            turn_footer,
        };
        let document = frontend_config_document(&config, &shared);
        self.authority
            .propose_reload(&self.scope, document)
            .await
            .expect("status templates reload");
    }

    async fn set_history_file(&mut self, history_file: &Path) {
        if !self.config_frozen {
            self.scope
                .config_store()
                .freeze_startup()
                .expect("configuration freezes before history reload");
            self.config_frozen = true;
        }
        let (config, shared) = {
            let state = lock(&self.state);
            (
                CliConfig {
                    history_file: Some(history_file.to_path_buf()),
                    ..state.config.cli.clone()
                },
                SharedFrontendTemplates {
                    top_status_bar: state.config.shared.top_status_bar.clone(),
                    status_bar: state.config.shared.status_bar.clone(),
                    turn_footer: state.config.shared.turn_footer.clone(),
                },
            )
        };
        let document = frontend_config_document(&config, &shared);
        self.authority
            .propose_reload(&self.scope, document)
            .await
            .expect("history file reloads");
        tokio::time::timeout(WAIT, async {
            loop {
                if lock(&self.state).history_path.as_deref() == Some(history_file) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("history sink becomes active");
    }

    async fn next_view(&mut self, predicate: impl Fn(&ViewSnapshot) -> bool) -> ViewSnapshot {
        loop {
            let view = tokio::time::timeout(WAIT, self.views.recv()).await
                .expect("view arrives").expect("surface remains open");
            if predicate(&view) { return view; }
        }
    }

    async fn finish(self) {
        self.send("/exit");
        tokio::time::timeout(WAIT, self.task).await
            .expect("frontend exits").expect("frontend task joins").expect("frontend succeeds");
    }
    async fn abort(self) {
        self.task.abort();
        let _ = self.task.await;
    }
}

fn frontend_config_document(
    config: &CliConfig,
    shared: &SharedFrontendTemplates,
) -> ConfigDocument {
    let mut frontend = Map::new();
    let mut cli = serde_json::to_value(config).expect("CLI config serializes");
    if config.local_state_dir.as_os_str().is_empty() {
        if let Some(object) = cli.as_object_mut() {
            object.remove("local_state_dir");
        }
    }
    frontend.insert("cli".to_string(), cli);
    frontend.insert(
        "top_status_bar".to_string(),
        serde_json::to_value(&shared.top_status_bar).expect("top template serializes"),
    );
    frontend.insert(
        "status_bar".to_string(),
        serde_json::to_value(&shared.status_bar).expect("status template serializes"),
    );
    frontend.insert(
        "turn_footer".to_string(),
        serde_json::to_value(&shared.turn_footer).expect("footer template serializes"),
    );

    let mut document = ConfigDocument::new();
    document.insert(CONFIG_NAMESPACE.to_string(), Value::Object(frontend));
    document
}

fn state_file(directory: &Path) -> PathBuf { directory.join("frontend-cli-state.json") }

fn read_state(directory: &Path) -> Value {
    serde_json::from_slice(&std::fs::read(state_file(directory)).expect("state file reads"))
        .expect("state JSON parses")
}

async fn publish_session_deleted(scope: &Scope, session_id: &SessionId) {
    scope
        .event_bus()
        .publish(
            &topics::SESSION_DELETED,
            scope,
            "frontend_cli_test",
            None,
            SessionDeletedEvent {
                operation_id: None,
                session_id: session_id.clone(),
            },
        )
        .await
        .expect("session deletion event publishes");
}

struct TestNewCommand {
    spec: CommandSpec,
}

#[async_trait]
impl SharedCommand for TestNewCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, _invocation: &CommandInvocation) -> CommandKind {
        CommandKind::Action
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
        let operation = operation.ok_or_else(fixture_error)?;
        let (title, directory, role) =
            rcode_command_contract::new_session_arguments(invocation);
        let controller = scope.require_service::<dyn SessionController>()?;
        let created = controller
            .create_session(
                operation.nested(),
                title,
                Vec::new(),
                BTreeMap::new(),
                directory,
                role,
            )
            .await;
        match created {
            Ok(created) => {
                complete_test_operation(
                    scope,
                    operation,
                    "session.create",
                    Some(operation_message_kinds::SESSION_CREATE),
                    ActivityStatus::Succeeded,
                    Some(created.outcome.meta.session_id.clone()),
                )
                .await?;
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
        }
        let mut extra = Map::new();
        extra.insert(
            "created_session_id".to_string(),
            Value::String("misleading-output-session".to_string()),
        );
        Ok(CommandOutput {
            content: "new command output points to misleading-output-session".to_string(),
            is_error: false,
            extra,
            presentation: None,
        })
    }
}

fn new_registry() -> Arc<CommandRegistry> {
    let registry = Arc::new(CommandRegistry::new());
    let spec = crate::commands::completion_specs(None, false)
        .into_iter()
        .find(|spec| spec.name == "/new")
        .expect("fallback new grammar exists");
    registry.register(Arc::new(TestNewCommand { spec }))
        .expect("new command registers");
    registry
}

struct QuietAliasCommand {
    spec: CommandSpec,
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl SharedCommand for QuietAliasCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, _invocation: &CommandInvocation) -> CommandKind {
        CommandKind::Query
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _operation: Option<OperationContext>,
        _context: &CommandContext,
        _invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(CommandOutput {
            content: "quiet command handled".to_string(),
            is_error: false,
            extra: Map::new(),
            presentation: None,
        })
    }
}

struct PresentedCommand {
    spec: CommandSpec,
}

#[async_trait]
impl SharedCommand for PresentedCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, _invocation: &CommandInvocation) -> CommandKind {
        CommandKind::Query
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _operation: Option<OperationContext>,
        _context: &CommandContext,
        _invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        Ok(CommandOutput {
            content: "shared-command-marker".to_string(),
            is_error: false,
            extra: Map::new(),
            presentation: Some(Presentation::message("shared command presentation")),
        })
    }
}

fn assert_saved_restore_order(log: &SurfaceLog, first: &SessionId, saved: &SessionId) {
    let first_seed = format!("seed:{}", first.0);
    let first_sync = format!("sync:{}", first.0);
    let saved_seed = format!("seed:{}", saved.0);
    let saved_sync = format!("sync:{}", saved.0);
    assert!(!log.timeline.iter().any(|entry| entry == &first_seed));
    assert!(!log.timeline.iter().any(|entry| entry == &first_sync));
    let saved_seed = log.timeline.iter().position(|entry| entry == &saved_seed)
        .expect("saved transcript is seeded");
    let saved_sync = log.timeline.iter().position(|entry| entry == &saved_sync)
        .expect("saved focus is synchronized");
    assert!(saved_seed < saved_sync);
}

#[tokio::test]
async fn replay_loads_once_and_hydrates_only_the_surface_retained_records() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = SessionId::new("replay-session");
    let child = AgentId::new("child-agent");
    let turn = TurnId::new("child-turn");
    let root_messages = vec![DialogMessage::user("root history", 1)];
    let replay = SessionReplay {
        root_messages: root_messages.clone(),
        child_replies: vec![
            replay_child_reply(&session, &child, &turn, "retained-child"),
            replay_child_reply(&session, &child, &turn, "unretained-child"),
        ],
        root_retries: Vec::new(),
        tool_results: BTreeMap::new(),
    };
    let retained_metrics = replay_metrics("retained-child", &child, &turn);
    let controller = replay_controller(
        &scope,
        Some(replay.clone()),
        vec![
            retained_metrics.clone(),
            replay_metrics("unretained-child", &child, &turn),
        ],
    );
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session,
        Arc::clone(&log),
        true,
        Some(vec!["retained-child".to_string()]),
    );

    ui.seed_session_history(&session)
        .await
        .expect("typed replay seeds");
    ui.seed_session_history(&session)
        .await
        .expect("seeded history is not replayed twice");

    assert_eq!(
        controller.replay_calls.lock().expect("replay calls lock").as_slice(),
        &[(session.clone(), SESSION_REPLAY_CHILD_REPLY_LIMIT)]
    );
    assert_eq!(
        controller
            .record_id_metric_reads
            .lock()
            .expect("record ID metrics lock")
            .as_slice(),
        &[(session.clone(), vec!["retained-child".to_string()])]
    );
    assert!(controller.loaded.lock().expect("loaded lock").is_empty());
    let log = log.lock().expect("surface lock");
    assert_eq!(log.replayed, vec![(session.clone(), replay)]);
    assert_eq!(
        log.seeded,
        vec![(session.clone(), root_messages)],
        "only root history seeds the parent transcript; child replies remain separate",
    );
    assert_eq!(log.hydrated_metrics, vec![(session, vec![retained_metrics])]);
}

#[tokio::test]
async fn active_replay_hydrates_only_projected_live_tool_intervals() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = SessionId::new("active-replay-session");
    let session_scope = scope.fork();
    let replay = SessionReplay {
        root_messages: vec![DialogMessage::user("root history", 1)],
        child_replies: Vec::new(),
        root_retries: Vec::new(),
        tool_results: BTreeMap::new(),
    };
    let controller = replay_controller(&scope, Some(replay), Vec::new());
    let active_row = rcode_protocol::ToolPresentation {
        session_id: session.clone(),
        agent_id: AgentId::new("agent-0"),
        turn_id: TurnId::new("turn-1"),
        execution_id: "exec-active".to_string(),
        call_id: "call-active".to_string(),
        name: "tool".to_string(),
        title: "Active tool".to_string(),
        summary: "succeeded".to_string(),
        is_root: true,
        truncated: false,
        revision: 1,
        mode: rcode_protocol::ToolPresentationMode::Collapsible,
        status: rcode_protocol::ToolPresentationStatus::Succeeded,
        references: Vec::new(),
        parent_execution_id: None,
        content: None,
        preview: None,
        result_segments: Vec::new(),
        result_header_suffix: None,
        target: None,
        hook_rewritten: false,
        duration_ms: None,
        turn_interval: Some(rcode_protocol::TurnInterval {
            record_id: "root-record".to_string(),
            index: 0,
            tool_execution_id: Some("exec-active".to_string()),
            duration_ms: 500,
            completed_at_ms: 1,
            totals: TurnMetricsTotals::default(),
        }),
        consumed_report_execution_ids: Vec::new(),
    };
    let mut inactive_row = active_row.clone();
    inactive_row.execution_id = "exec-inactive".to_string();
    inactive_row.call_id = "call-inactive".to_string();
    inactive_row.turn_interval = None;
    *controller
        .tool_presentations
        .lock()
        .expect("tool presentations lock") = Some(vec![active_row.clone(), inactive_row]);
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session,
        Arc::clone(&log),
        true,
        Some(Vec::new()),
    );
    ui.live_session_scopes.insert(
        session.clone(),
        LiveSessionScope::new(session_scope.id(), 0),
    );
    ui.seed_session_history(&session)
        .await
        .expect("active replay seeds");

    assert_eq!(
        controller
            .tool_presentation_reads
            .lock()
            .expect("tool presentation reads lock")
            .as_slice(),
        &[(session.clone(), None, TOOL_PRESENTATION_PAGE_MAX_LIMIT)]
    );
    let log = log.lock().expect("surface lock");
    assert!(log.hydrated_metrics.is_empty());
    assert_eq!(
        log.hydrated_tool_intervals,
        vec![(session, vec![active_row])]
    );
}

#[tokio::test]
async fn tools_detail_keeps_failed_reference_error_and_links_but_hides_succeeded_bridge() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = SessionId::new("tool-detail-reference-session");
    let controller = replay_controller(&scope, None, Vec::new());
    let reason = "subagent is not registered";
    let full_error = format!("{reason}\n{}\nEND-STORED-ERROR", "d".repeat(17_000));
    let build = |execution_id: &str,
                 mode: rcode_protocol::ToolPresentationMode,
                 status: rcode_protocol::ToolPresentationStatus,
                 summary: &str,
                 content: Option<&str>,
                 references: Vec<rcode_protocol::ToolReference>| -> ToolPresentation {
        ToolPresentation {
        session_id: session.clone(),
        agent_id: AgentId::new(format!("{}.agent-0", session.0)),
        turn_id: TurnId::new("tool-detail-turn"),
        execution_id: execution_id.to_string(),
        call_id: format!("call-{execution_id}"),
        name: "resume_subagent".to_string(),
        title: "Resume subagent".to_string(),
        summary: summary.to_string(),
        is_root: true,
        truncated: false,
        revision: 1,
        mode,
        status,
        references,
        parent_execution_id: None,
        content: content.map(str::to_string),
        duration_ms: Some(34),
        turn_interval: None,
        preview: None,
        result_segments: Vec::new(),
        result_header_suffix: None,
        target: None,
        hook_rewritten: false,
        consumed_report_execution_ids: Vec::new(),
        }
    };
    let failed_reference = build(
        "exec-failed-reference-detail",
        rcode_protocol::ToolPresentationMode::Reference,
        rcode_protocol::ToolPresentationStatus::Failed,
        reason,
        Some(full_error.as_str()),
        vec![rcode_protocol::ToolReference::Subagent {
            child_agent_id: AgentId::new("child-one"),
        }],
    );
    let succeeded_reference = build(
        "exec-succeeded-reference-detail",
        rcode_protocol::ToolPresentationMode::Reference,
        rcode_protocol::ToolPresentationStatus::Succeeded,
        "opened child",
        Some("PRIVATE-REFERENCE-BRIDGE"),
        Vec::new(),
    );
    {
        let mut rows = controller
            .tool_detail_rows
            .lock()
            .expect("tool detail rows lock");
        rows.insert(failed_reference.execution_id.clone(), failed_reference);
        rows.insert(
            succeeded_reference.execution_id.clone(),
            succeeded_reference,
        );
    }
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session,
        Arc::clone(&log),
        true,
        None,
    );

    let detail = ui
        .load_tool_detail(&session, "exec-failed-reference-detail")
        .await
        .expect("failed reference detail loads")
        .expect("failed reference detail exists");
    assert_eq!(detail.presentation.summary, reason);
    assert_eq!(detail.presentation.duration_ms, Some(34));
    assert_eq!(detail.presentation.content.as_deref(), Some(full_error.as_str()));
    assert_eq!(detail.next_offset_chars, None);
    assert_eq!(
        detail.presentation.references,
        vec![rcode_protocol::ToolReference::Subagent {
            child_agent_id: AgentId::new("child-one"),
        }]
    );

    let detail = ui
        .load_tool_detail(&session, "exec-succeeded-reference-detail")
        .await
        .expect("succeeded reference detail loads")
        .expect("succeeded reference detail exists");
    assert!(detail.presentation.content.is_none());
    assert_eq!(detail.next_offset_chars, None);
}

#[tokio::test]
async fn unsupported_tui_replay_uses_legacy_history() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = SessionId::new("unsupported-replay-session");
    let controller = replay_controller(&scope, None, Vec::new());
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session,
        Arc::clone(&log),
        true,
        None,
    );

    ui.seed_session_history(&session)
        .await
        .expect("unsupported replay falls back to legacy messages");

    assert_eq!(
        controller.replay_calls.lock().expect("replay calls lock").as_slice(),
        &[(session.clone(), SESSION_REPLAY_CHILD_REPLY_LIMIT)]
    );
    assert_eq!(
        controller.loaded.lock().expect("loaded lock").as_slice(),
        &[session.clone()]
    );
    let log = log.lock().expect("surface lock");
    assert!(log.replayed.is_empty());
    assert_eq!(
        log.seeded,
        vec![(
            session.clone(),
            vec![DialogMessage::user(format!("history for {}", session.0), 1)]
        )]
    );
}

#[tokio::test]
async fn authoritative_replay_errors_do_not_fall_back_to_legacy_history() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = SessionId::new("replay-error-session");
    let mut controller = replay_controller(
        &scope,
        Some(SessionReplay {
            root_messages: vec![DialogMessage::user("history", 1)],
            child_replies: Vec::new(),
            root_retries: Vec::new(),
            tool_results: BTreeMap::new(),
        }),
        Vec::new(),
    );
    Arc::get_mut(&mut controller)
        .expect("controller is uniquely owned")
        .replay_error = true;
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session,
        Arc::clone(&log),
        true,
        None,
    );

    assert!(ui.seed_session_history(&session).await.is_err());
    assert_eq!(
        controller.replay_calls.lock().expect("replay calls lock").len(),
        1
    );
    assert!(controller.loaded.lock().expect("loaded lock").is_empty());
    assert!(log.lock().expect("surface lock").replayed.is_empty());
}

#[tokio::test]
async fn exact_metric_errors_leave_replayed_answers_seeded_without_footers() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = SessionId::new("metric-error-session");
    let replay = SessionReplay {
        root_messages: vec![DialogMessage::user("history", 1)],
        child_replies: vec![replay_child_reply(
            &session,
            &AgentId::new("child-agent"),
            &TurnId::new("child-turn"),
            "child-record",
        )],
        root_retries: Vec::new(),
        tool_results: BTreeMap::new(),
    };
    let mut controller = replay_controller(&scope, Some(replay.clone()), Vec::new());
    Arc::get_mut(&mut controller)
        .expect("controller is uniquely owned")
        .exact_metric_error = true;
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session,
        Arc::clone(&log),
        true,
        Some(vec!["child-record".to_string()]),
    );

    ui.seed_session_history(&session)
        .await
        .expect("metrics failure does not undo seeded answers");

    let log = log.lock().expect("surface lock");
    assert_eq!(log.replayed, vec![(session.clone(), replay)]);
    assert_eq!(log.seeded.len(), 1);
    assert!(log.hydrated_metrics.is_empty());
}

#[tokio::test]
async fn unavailable_exact_metrics_leave_replayed_answers_seeded_without_footers() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = SessionId::new("unsupported-metrics-session");
    let replay = SessionReplay {
        root_messages: vec![DialogMessage::user("history", 1)],
        child_replies: vec![replay_child_reply(
            &session,
            &AgentId::new("child-agent"),
            &TurnId::new("child-turn"),
            "child-record",
        )],
        root_retries: Vec::new(),
        tool_results: BTreeMap::new(),
    };
    let mut controller = replay_controller(&scope, Some(replay.clone()), Vec::new());
    Arc::get_mut(&mut controller)
        .expect("controller is uniquely owned")
        .exact_metrics_supported = false;
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session,
        Arc::clone(&log),
        true,
        Some(vec!["child-record".to_string()]),
    );

    ui.seed_session_history(&session)
        .await
        .expect("missing metrics do not undo seeded answers");

    let log = log.lock().expect("surface lock");
    assert_eq!(log.replayed, vec![(session.clone(), replay)]);
    assert_eq!(log.seeded.len(), 1);
    assert!(log.hydrated_metrics.is_empty());
}

#[tokio::test]
async fn plain_surface_keeps_legacy_history_without_replay_or_exact_metric_reads() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = SessionId::new("plain-history-session");
    let controller = replay_controller(
        &scope,
        Some(SessionReplay {
            root_messages: vec![DialogMessage::user("replay history", 1)],
            child_replies: Vec::new(),
            root_retries: Vec::new(),
            tool_results: BTreeMap::new(),
        }),
        Vec::new(),
    );
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session,
        Arc::clone(&log),
        false,
        None,
    );

    ui.seed_session_history(&session)
        .await
        .expect("plain surface loads legacy history");

    assert!(controller.replay_calls.lock().expect("replay calls lock").is_empty());
    assert!(controller
        .record_id_metric_reads
        .lock()
        .expect("record ID metrics lock")
        .is_empty());
    assert_eq!(
        controller.loaded.lock().expect("loaded lock").as_slice(),
        &[session.clone()]
    );
    let log = log.lock().expect("surface lock");
    assert!(log.replayed.is_empty());
    assert_eq!(
        log.seeded,
        vec![(
            session.clone(),
            vec![DialogMessage::user(format!("history for {}", session.0), 1)]
        )]
    );
    assert!(log.hydrated_metrics.is_empty());
}

#[tokio::test]
async fn restart_restores_live_or_stored_focus_using_discovery_and_history() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", Some("first"));
    let b = meta("session-b", Some("second"));
    let first = Harness::start(directory.path(), vec![a.clone()], vec![a.clone(), b.clone()], None, None, None, None).await;
    let first_log = Arc::clone(&first.log);
    first.send("/session sw session-b");
    first.finish().await;
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-b");
    assert!(first_log.lock().expect("surface lock").prompt_explicit_at_seed.iter().all(|explicit| *explicit));

    let stored = Harness::start(directory.path(), vec![a.clone()], vec![a.clone(), b.clone()], None, None, None, None).await;
    assert_eq!(stored.initial.focused, Some(b.session_id.clone()));
    assert_eq!(*stored.controller.attached.lock().expect("attached lock"), vec![b.session_id.clone()]);
    assert!(stored.log.lock().expect("surface lock").seeded.iter().any(|(id, messages)| {
        id == &b.session_id && messages == &vec![DialogMessage::user("history for session-b", 1)]
    }));
    assert_saved_restore_order(&stored.log.lock().expect("surface lock"), &a.session_id, &b.session_id);
    assert_eq!(*stored.controller.created.lock().expect("created lock"), 0);
    stored.finish().await;

    let live = Harness::start(directory.path(), vec![a.clone(), b.clone()], vec![a.clone(), b.clone()], None, None, None, None).await;
    assert_eq!(live.initial.focused, Some(b.session_id.clone()));
    assert!(live.controller.attached.lock().expect("attached lock").is_empty());
    assert!(live.controller.loaded.lock().expect("loaded lock").contains(&b.session_id));
    assert_saved_restore_order(&live.log.lock().expect("surface lock"), &a.session_id, &b.session_id);
    live.finish().await;
}

#[tokio::test]
async fn stale_corrupt_and_failed_restore_use_normal_focus_without_creating_sessions() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    std::fs::write(state_file(directory.path()), br#"{"last_focused_session":"unknown"}"#).expect("fixture writes");
    let stale = Harness::start(directory.path(), vec![a.clone()], vec![a.clone(), b.clone()], None, None, None, None).await;
    assert_eq!(stale.initial.focused, Some(a.session_id.clone()));
    assert!(stale.controller.attached.lock().expect("attached lock").is_empty());
    assert_eq!(*stale.controller.created.lock().expect("created lock"), 0);
    stale.finish().await;

    let corrupt = br#"{"last_focused_session":42,"private":"do-not-display"}"#;
    std::fs::write(state_file(directory.path()), corrupt).expect("corrupt fixture writes");
    let broken = Harness::start(directory.path(), vec![a.clone()], vec![a.clone(), b.clone()], None, None, None, None).await;
    assert_eq!(broken.initial.focused, Some(a.session_id.clone()));
    let notices = broken.log.lock().expect("surface lock").writes.join("\n");
    assert!(notices.contains("local state"));
    assert!(!notices.contains("do-not-display"));
    let directory_text = directory.path().display().to_string();
    assert!(!notices.contains(directory_text.as_str()));
    broken.finish().await;
    assert_eq!(std::fs::read(state_file(directory.path())).expect("corrupt state remains").as_slice(), corrupt);

    for (fail_attach, fail_seed) in [(Some("session-b"), None), (None, Some("session-b"))] {
        std::fs::write(state_file(directory.path()), br#"{"last_focused_session":"session-b"}"#).expect("fixture writes");
        let failed = Harness::start(directory.path(), vec![a.clone()], vec![a.clone(), b.clone()], fail_attach, fail_seed, None, None).await;
        assert_eq!(failed.initial.focused, Some(a.session_id.clone()));
        assert_eq!(*failed.controller.created.lock().expect("created lock"), 0);
        let log = failed.log.lock().expect("surface lock");
        assert!(!log.writes.join("\n").contains("session-b"));
        let fallback_seed = log.timeline.iter().position(|entry| entry == "seed:session-a")
            .expect("original live session is seeded after restore failure");
        let fallback_sync = log.timeline.iter().position(|entry| entry == "sync:session-a")
            .expect("fallback focus is synchronized");
        let restore_notice = log.timeline.iter()
            .position(|entry| entry == "write:frontend local focus could not be restored")
            .expect("failed restore is reported");
        assert!(fallback_seed < fallback_sync && fallback_sync < restore_notice);
        assert!(!log.timeline.iter().any(|entry| entry == "sync:session-b"));
        drop(log);
        failed.finish().await;
        assert_eq!(read_state(directory.path())["last_focused_session"], "session-a");
    }
    std::fs::write(state_file(directory.path()), br#"{"last_focused_session":"session-a"}"#)
        .expect("fixture writes");
    let failed_switch = Harness::start(
        directory.path(),
        vec![a.clone()],
        vec![a.clone(), b.clone()],
        Some("session-b"),
        None,
        None,
        None,
    )
    .await;
    assert_eq!(failed_switch.initial.focused, Some(a.session_id.clone()));
    let state = Arc::clone(&failed_switch.state);
    let log = Arc::clone(&failed_switch.log);
    failed_switch.send("/session sw session-b");
    failed_switch.finish().await;
    assert_eq!(lock(&state).focused, Some(a.session_id.clone()));
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-a");
    let log = log.lock().expect("surface lock");
    assert_eq!(
        log.writes
            .iter()
            .filter(|write| write.as_str() == "failed to focus session session-b")
            .count(),
        1
    );
    let notice = log
        .timeline
        .iter()
        .position(|entry| entry.starts_with("write:failed to focus session session-b"))
        .expect("attach failure is reported");
    assert!(log.timeline[..notice].iter().any(|entry| entry == "sync:session-a"));
    assert!(!log.timeline.iter().any(|entry| entry == "sync:session-b"));
}

#[tokio::test]
async fn hot_directory_switch_does_not_migrate_state_or_change_focus() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let first = directory.path().join("first");
    let second = directory.path().join("second");
    std::fs::create_dir_all(&second).expect("destination directory exists");
    let incoming = br#"{"other":"kept","last_focused_session":"unrelated"}"#;
    std::fs::write(state_file(&second), incoming).expect("destination fixture writes");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    let mut harness = Harness::start(&first, vec![a.clone(), b.clone()], vec![a.clone(), b.clone()], None, None, None, None).await;
    let old = std::fs::read(state_file(&first)).expect("startup state exists");
    harness.scope.config_store().freeze_startup().expect("configuration freezes");
    let config = CliConfig { local_state_dir: second.clone(), ..CliConfig::default() };
    let document =
        frontend_config_document(&config, &SharedFrontendTemplates::default());
    harness.authority.propose_reload(&harness.scope, document).await.expect("directory reload commits");
    let view = harness.next_view(|view| view.local_state_dir == second).await;
    assert_eq!(view.focused, Some(a.session_id));
    assert_eq!(std::fs::read(state_file(&second)).expect("incoming remains").as_slice(), incoming);
    harness.send("/session sw session-b");
    harness.finish().await;
    assert_eq!(read_state(&second), json!({"other":"kept", "last_focused_session":"session-b"}));
    assert_eq!(std::fs::read(state_file(&first)).expect("old remains"), old);
}

#[tokio::test]
async fn tui_status_projection_hides_ids_and_preserves_shared_values() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-full-a", None);
    let b = meta("session-full-b", Some("friendly title"));
    let registry = Arc::new(StatusBarRegistry::new());
    for key in [
        "session",
        "turn_status",
        "session_state",
        "background_busy_count",
    ] {
        registry
            .register(Arc::new(TestStatus(key)))
            .expect("status provider registers");
    }
    let mut harness = Harness::start(
        directory.path(),
        vec![a.clone(), b.clone()],
        vec![a.clone(), b.clone()],
        None,
        None,
        None,
        Some(registry),
    )
    .await;
    harness
        .set_templates(
            vec!["{session}".to_string(), "{session_state}".to_string()],
            vec![
                "{turn_status}".to_string(),
                "{background_busy_count|hide_zero} background busy".to_string(),
            ],
        )
        .await;
    let initial = harness
        .next_view(|view| {
            view.focused.as_ref() == Some(&a.session_id)
                && view.status.get("session").map(String::as_str) == Some("session")
                && view
                    .status
                    .get("session_state")
                    .map(String::as_str)
                    == Some("idle")
        })
        .await;
    assert_eq!(
        initial.status.get("session").map(String::as_str),
        Some("session")
    );
    assert_eq!(
        initial.status.get("turn_status").map(String::as_str),
        Some("")
    );
    assert_eq!(
        initial.status.get("session_state").map(String::as_str),
        Some("idle")
    );
    assert!(!initial
        .status
        .values()
        .any(|value| value.contains(a.session_id.0.as_str())));
    assert!(!initial.status.contains_key("background_busy"));
    assert!(!initial.status.contains_key("context"));

    let mut b_status = live_status(harness.scope.id());
    b_status.title = Some("friendly title".to_string());
    b_status.background_busy_count = Some(1);
    harness
        .controller
        .live_status
        .lock()
        .expect("live status lock")
        .insert(b.session_id.clone(), b_status);
    harness.send("/session sw session-full-b");
    let idle = harness
        .next_view(|view| {
            view.focused.as_ref() == Some(&b.session_id)
                && view.status.get("session").map(String::as_str) == Some("friendly title")
                && view
                    .status
                    .get("background_busy_count")
                    .map(String::as_str)
                    == Some("1")
        })
        .await;
    assert_eq!(idle.status.get("session").map(String::as_str), Some("friendly title"));
    assert_eq!(idle.status.get("turn_status").map(String::as_str), Some(""));
    assert_eq!(idle.status.get("session_state").map(String::as_str), Some("idle"));
    assert_eq!(
        idle.status
            .get("background_busy_count")
            .map(String::as_str),
        Some("1")
    );
    assert!(!idle
        .status
        .values()
        .any(|value| value.contains(b.session_id.0.as_str())));
    harness.finish().await;
}

#[tokio::test]
async fn registered_new_focus_is_displayed_persisted_and_submits_to_created_session() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", Some("first"));
    let mut harness = Harness::start(
        directory.path(),
        vec![a.clone()],
        vec![a.clone()],
        None,
        None,
        Some(new_registry()),
        None,
    ).await;
    *harness
        .controller
        .created_event_mode
        .lock()
        .expect("creation event mode lock") = CreationEventMode::Matching;
    assert_eq!(harness.initial.focused, Some(a.session_id.clone()));
    let mut submitted = harness.scope.event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");

    let mut created_events = harness
        .scope
        .event_bus()
        .subscribe(&topics::SESSION_CREATED, ScopeFilter::All)
        .expect("creation topic subscribes");
    let mut operation_messages = harness
        .scope
        .event_bus()
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("operation message topic subscribes");
    let created = SessionId::new("session-created-1");
    harness.send("/new beta --role reviewer");
    let view = harness.next_view(|view| {
        view.focused.as_ref() == Some(&created) && view.sessions.contains(&created)
    }).await;
    assert_eq!(view.focused, Some(created.clone()));
    let receipt = tokio::time::timeout(WAIT, operation_messages.recv())
        .await
        .expect("creation receipt is published")
        .expect("operation message channel is open");
    let created_event = tokio::time::timeout(WAIT, created_events.recv())
        .await
        .expect("creation event is published")
        .expect("creation event channel is open");
    assert_eq!(created_event.payload.meta.main_role(), Some("reviewer"));
    assert_eq!(receipt.payload.source.kind(), local_operation_source_kind());
    assert_eq!(receipt.payload.status, ActivityStatus::Succeeded);
    assert_eq!(receipt.payload.kind, operation_message_kinds::SESSION_CREATE);
    assert_eq!(
        receipt.payload.content,
        "created session session-created-1"
    );
    assert_eq!(receipt.payload.operation_id, created_event.payload.operation_id);
    assert!(receipt.payload.operation_id.is_some());
    assert!(
        harness
            .wait_for_logged_write(&local_operation_receipt(
                "created session session-created-1"
            ))
            .await
    );
    assert_eq!(*harness.controller.loaded.lock().expect("loaded lock"), vec![a.session_id.clone(), created.clone()]);

    harness.send("target created session");
    let submitted = tokio::time::timeout(WAIT, submitted.recv())
        .await.expect("submission is published").expect("submitted channel is open");
    assert_eq!(submitted.payload.session_id, created);
    assert_eq!(submitted.payload.input, "target created session");
    let writes = lock(&harness.log).writes.clone();
    assert_eq!(
        writes
            .iter()
            .filter(|write| {
                write.as_str()
                    == local_operation_receipt("created session session-created-1").as_str()
            })
            .count(),
        1
    );
    assert!(writes.iter().all(|write| !write.contains("misleading-output-session")));
    assert!(writes.iter().all(|write| !write.contains("beta")));
    harness.finish().await;
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-created-1");
}

#[tokio::test]
async fn independent_creation_discovers_session_without_stealing_next_prompt() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", Some("focused"));
    let b = meta("session-b", Some("independent"));
    let mut harness = Harness::start(
        directory.path(),
        vec![a.clone()],
        vec![a.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    assert_eq!(harness.initial.focused, Some(a.session_id.clone()));

    let mut submitted = harness
        .scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");
    harness.controller.live.lock().expect("live lock").push(b.clone());
    harness
        .scope
        .require_service::<dyn SessionStore>()
        .expect("store service")
        .create_session(b.clone())
        .await
        .expect("independent session is stored");
    harness
        .scope
        .event_bus()
        .publish(
            &topics::SESSION_CREATED,
            &harness.scope,
            "frontend_cli_test",
            None,
            SessionCreatedEvent {
                meta: b.clone(),
                scope_id: harness.scope.id(),
                operation_id: None,
            },
        )
        .await
        .expect("independent creation event publishes");

    let discovered = harness
        .next_view(|view| view.sessions.contains(&b.session_id))
        .await;
    assert_eq!(discovered.focused, Some(a.session_id.clone()));
    assert!(
        lock(&harness.log)
            .writes
            .iter()
            .all(|write| !write.contains("created session"))
    );

    let input = "prompt stays on the focused session";
    harness.send(input);
    let submitted = tokio::time::timeout(WAIT, submitted.recv())
        .await
        .expect("prompt submission is published")
        .expect("submitted channel is open");
    assert_eq!(submitted.payload.session_id, a.session_id);
    assert_eq!(submitted.payload.input, input);
    harness.finish().await;
}


#[tokio::test]
async fn registered_new_receipt_does_not_focus_without_a_matching_creation_event() {
    for event_mode in [CreationEventMode::Missing, CreationEventMode::Mismatched] {
        let directory = tempfile::tempdir().expect("temporary directory");
        let a = meta("session-a", Some("first"));
        let mut harness = Harness::start(
            directory.path(),
            vec![a.clone()],
            vec![a.clone()],
            None,
            None,
            Some(new_registry()),
            None,
        )
        .await;
        *harness
            .controller
            .created_event_mode
            .lock()
            .expect("creation event mode lock") = event_mode;
        let mut submitted = harness
            .scope
            .event_bus()
            .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
            .expect("submitted topic subscribes");
        let mut operation_messages = harness
            .scope
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("operation message topic subscribes");

        harness.send("/new beta");
        assert!(
            harness
                .wait_for_logged_write(&local_operation_receipt(
                    "created session session-created-1"
                ))
                .await
        );
        let receipt = tokio::time::timeout(WAIT, operation_messages.recv())
            .await
            .expect("creation receipt is published")
            .expect("operation message channel is open");
        assert_eq!(receipt.payload.source.kind(), local_operation_source_kind());
        assert_eq!(receipt.payload.status, ActivityStatus::Succeeded);
        assert_eq!(receipt.payload.kind, operation_message_kinds::SESSION_CREATE);
        assert_eq!(
            receipt.payload.content,
            "created session session-created-1"
        );
        let writes = lock(&harness.log).writes.clone();
        assert_eq!(
            writes
                .iter()
                .filter(|write| {
                    write.as_str()
                        == local_operation_receipt("created session session-created-1").as_str()
                })
                .count(),
            1
        );
        assert!(writes.iter().all(|write| !write.contains("misleading-output-session")));
        let created = SessionId::new("session-created-1");
        if event_mode == CreationEventMode::Mismatched {
            let view = harness
                .next_view(|view| view.sessions.contains(&created))
                .await;
            assert_eq!(view.focused, Some(a.session_id.clone()));
        } else {
            assert!(!lock(&harness.state)
                .sessions
                .iter()
                .any(|meta| meta.session_id == created));
        }
        assert_eq!(lock(&harness.state).focused, Some(a.session_id.clone()));

        harness.send("still on previous session");
        let submitted = tokio::time::timeout(WAIT, submitted.recv())
            .await
            .expect("prompt submits to previous focus")
            .expect("submitted channel is open");
        assert_eq!(submitted.payload.session_id, a.session_id);
        harness.finish().await;
    }
}

#[tokio::test]
async fn local_delete_receipts_are_owner_driven_and_partial_failure_preserves_history() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    let mut deleted = Harness::start(
        directory.path(),
        vec![a.clone(), b.clone()],
        vec![a.clone(), b.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    let state = Arc::clone(&deleted.state);
    let log = Arc::clone(&deleted.log);
    let mut operation_messages = deleted
        .scope
        .event_bus()
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("operation message topic subscribes");
    deleted
        .controller
        .delete_event_suppressed
        .lock()
        .expect("delete event suppression lock")
        .insert(a.session_id.clone());
    deleted.send("/session rm confirm");
    deleted
        .wait_for_write(&local_operation_receipt("session deleted"))
        .await;
    let receipt = tokio::time::timeout(WAIT, operation_messages.recv())
        .await
        .expect("delete receipt is published")
        .expect("operation message channel is open");
    assert_eq!(receipt.payload.source.kind(), local_operation_source_kind());
    assert_eq!(receipt.payload.status, ActivityStatus::Succeeded);
    assert_eq!(receipt.payload.kind, operation_message_kinds::SESSION_DELETE);
    assert_eq!(receipt.payload.content, "session deleted");
    assert!(receipt.payload.operation_id.is_some());
    assert_eq!(
        log.lock()
            .expect("surface lock")
            .writes
            .iter()
            .filter(|write| {
                write.as_str() == local_operation_receipt("session deleted").as_str()
            })
            .count(),
        1
    );
    assert!(lock(&state)
        .sessions
        .iter()
        .any(|meta| meta.session_id == a.session_id));
    assert!(log.lock().expect("surface lock").forgotten.is_empty());

    publish_session_deleted(&deleted.scope, &a.session_id).await;
    deleted.wait_for_forget(&a.session_id).await;
    assert!(!lock(&state)
        .sessions
        .iter()
        .any(|meta| meta.session_id == a.session_id));
    assert_eq!(lock(&state).focused, Some(b.session_id.clone()));
    assert_eq!(log.lock().expect("surface lock").forgotten, vec![a.session_id.clone()]);
    deleted.finish().await;
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-b");

    std::fs::write(state_file(directory.path()), br#"{"last_focused_session":"session-a"}"#)
        .expect("fixture writes");
    let mut partial = Harness::start(
        directory.path(),
        vec![a.clone()],
        vec![a.clone(), b.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    partial
        .controller
        .live_status
        .lock()
        .expect("live status lock")
        .insert(a.session_id.clone(), live_status(partial.scope.id()));
    partial.send("/session sw session-b");
    partial
        .next_view(|view| view.focused.as_ref() == Some(&b.session_id))
        .await;
    partial.send("/session sw session-a");
    partial
        .next_view(|view| view.focused.as_ref() == Some(&a.session_id))
        .await;
    let state = Arc::clone(&partial.state);
    let log = Arc::clone(&partial.log);
    let mut partial_messages = partial
        .scope
        .event_bus()
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("operation message topic subscribes");
    let mut closed_events = partial
        .scope
        .event_bus()
        .subscribe(&topics::SESSION_CLOSED, ScopeFilter::All)
        .expect("closed topic subscribes");
    let store = partial
        .scope
        .require_service::<dyn SessionStore>()
        .expect("store service");
    partial
        .controller
        .delete_failures
        .lock()
        .expect("delete failure lock")
        .insert(a.session_id.clone());
    partial.send("/session rm confirm");
    partial
        .wait_for_write(&local_operation_receipt(
            "session closed, but stored data could not be deleted"
        ))
        .await;
    let receipt = tokio::time::timeout(WAIT, partial_messages.recv())
        .await
        .expect("partial delete receipt is published")
        .expect("operation message channel is open");
    let closed_event = tokio::time::timeout(WAIT, closed_events.recv())
        .await
        .expect("close event is published")
        .expect("closed event channel is open");
    assert_eq!(receipt.payload.source.kind(), local_operation_source_kind());
    assert_eq!(receipt.payload.status, ActivityStatus::Partial);
    assert_eq!(receipt.payload.kind, operation_message_kinds::SESSION_DELETE);
    assert_eq!(
        receipt.payload.content,
        "session closed, but stored data could not be deleted"
    );
    assert_eq!(
        receipt.payload.operation_id,
        closed_event.payload.operation_id
    );
    assert_eq!(
        log.lock()
            .expect("surface lock")
            .writes
            .iter()
            .filter(|write| {
                write.as_str()
                    == local_operation_receipt("session closed, but stored data could not be deleted")
            })
            .count(),
        1
    );
    assert!(lock(&state)
        .sessions
        .iter()
        .any(|meta| meta.session_id == a.session_id));
    assert!(store.load_session(&a.session_id).await.is_ok());
    assert!(log.lock().expect("surface lock").forgotten.is_empty());
    partial
        .next_view(|view| view.focused.as_ref() == Some(&b.session_id))
        .await;
    partial.send("/session sw session-a");
    partial
        .next_view(|view| view.focused.as_ref() == Some(&a.session_id))
        .await;
    let history = log
        .lock()
        .expect("surface lock")
        .seeded
        .iter()
        .rev()
        .find(|(session_id, _)| session_id == &a.session_id)
        .map(|(_, messages)| messages.clone())
        .expect("closed live session history is restored");
    assert_eq!(
        history,
        vec![DialogMessage::user(
            format!("history for {}", a.session_id.0),
            1
        )]
    );
    assert!(log.lock().expect("surface lock").forgotten.is_empty());
}

#[tokio::test]
async fn local_delete_releases_summary_lease_and_clears_before_deferred_survivor_commit() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    let mut harness = Harness::start_without_summary_demand(
        directory.path(),
        vec![a.clone(), b.clone()],
        vec![a.clone(), b.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    let mut closed_events = harness
        .scope
        .event_bus()
        .subscribe(&topics::SESSION_CLOSED, ScopeFilter::All)
        .expect("closed topic subscribes");
    let mut deleted_events = harness
        .scope
        .event_bus()
        .subscribe(&topics::SESSION_DELETED, ScopeFilter::All)
        .expect("deleted topic subscribes");
    let mut operation_messages = harness
        .scope
        .event_bus()
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("operation message topic subscribes");
    let release_summary = harness.gate_metrics(&a.session_id.0);
    harness
        .set_templates(vec!["{recorded_root_turns}".to_string()], Vec::new())
        .await;
    harness.wait_for_metric_reads(1).await;
    let release_history = harness.gate_history(&b.session_id.0);
    let close_waiting = harness.wait_for_close();
    let timeline_start = harness.log.lock().expect("surface lock").timeline.len();
    let state = Arc::clone(&harness.state);
    let log = Arc::clone(&harness.log);

    harness.send("/session rm confirm");
    tokio::time::timeout(WAIT, close_waiting)
        .await
        .expect("close starts while summary owns its lease")
        .expect("close wait signal arrives");
    release_summary
        .send(Some(metric_summary(3, 0)))
        .expect("held summary completes");
    let neutral = harness
        .next_view(|view| view.focused.is_none())
        .await;
    assert_eq!(neutral.focused, None);
    harness.wait_for_session_load(&b.session_id).await;
    assert_eq!(lock(&state).focused, None);
    assert!(lock(&state)
        .sessions
        .iter()
        .any(|meta| meta.session_id == a.session_id));
    let closed_event = tokio::time::timeout(WAIT, closed_events.recv())
        .await
        .expect("close event is published")
        .expect("closed event channel is open");
    assert_eq!(closed_event.payload.session_id, a.session_id);
    assert_eq!(closed_event.payload.reason, "confirmed delete");
    let delete_operation_id = closed_event
        .payload
        .operation_id
        .clone()
        .expect("closed event carries the controller root operation");

    let (before_survivor, sync_count_before_survivor) = {
        let log = log.lock().expect("surface lock");
        (log.timeline.clone(), log.sync_count)
    };
    let before_release_timeline = &before_survivor[timeline_start..];
    assert!(!before_release_timeline
        .iter()
        .any(|entry| entry == "sync:session-b"));
    assert!(!before_release_timeline
        .iter()
        .any(|entry| entry == "forget:session-a"));
    release_history
        .send(vec![DialogMessage::user("survivor history", 2)])
        .expect("survivor history is released");
    let committed = harness
        .next_view(|view| view.focused.as_ref() == Some(&b.session_id))
        .await;
    assert!(committed.sync_count > sync_count_before_survivor);
    let deleted_event = tokio::time::timeout(WAIT, deleted_events.recv())
        .await
        .expect("delete event is published")
        .expect("deleted event channel is open");
    assert_eq!(deleted_event.payload.session_id, a.session_id);
    assert_eq!(
        deleted_event.payload.operation_id.as_ref(),
        Some(&delete_operation_id)
    );
    harness.wait_for_forget(&a.session_id).await;
    assert!(
        harness
            .wait_for_logged_write(&local_operation_receipt("session deleted"))
            .await,
        "owner receipt is written"
    );
    let receipt = tokio::time::timeout(WAIT, operation_messages.recv())
        .await
        .expect("delete receipt is published")
        .expect("operation message channel is open");
    assert_eq!(receipt.payload.source.kind(), "tui");
    assert_eq!(receipt.payload.status, ActivityStatus::Succeeded);
    assert_eq!(receipt.payload.operation_id.as_ref(), Some(&delete_operation_id));
    let final_timeline = log.lock().expect("surface lock").timeline.clone();
    let timeline = &final_timeline[timeline_start..];
    let neutral = timeline
        .iter()
        .position(|entry| entry == "sync:none")
        .expect("no-focus view clears the closed transcript");
    let seed = timeline
        .iter()
        .position(|entry| entry == "seed:session-b")
        .expect("survivor history is seeded");
    let target_sync = timeline
        .iter()
        .position(|entry| entry == "sync:session-b")
        .expect("survivor view commits");
    let forgotten = timeline
        .iter()
        .position(|entry| entry == "forget:session-a")
        .expect("deletion event forgets the closed transcript");
    let command_output = timeline
        .iter()
        .position(|entry| entry == &format!("write:{}", local_operation_receipt("session deleted")))
        .expect("delete command output is written");
    assert!(neutral < seed && seed < target_sync && target_sync < forgotten && forgotten < command_output);

    harness.finish().await;
    assert_eq!(lock(&state).focused, Some(b.session_id.clone()));
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-b");
}

#[tokio::test]
async fn same_id_recreation_accepts_new_content_after_deletion_event() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    let mut harness = Harness::start(
        directory.path(),
        vec![a.clone(), b.clone()],
        vec![a.clone(), b.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    let state = Arc::clone(&harness.state);
    let log = Arc::clone(&harness.log);
    harness
        .controller
        .delete_event_suppressed
        .lock()
        .expect("delete event suppression lock")
        .insert(a.session_id.clone());
    harness.send("/session rm confirm");
    harness.wait_for_write(&local_operation_receipt("session deleted")).await;
    assert!(lock(&state)
        .sessions
        .iter()
        .any(|meta| meta.session_id == a.session_id));
    publish_session_deleted(&harness.scope, &a.session_id).await;
    harness.wait_for_forget(&a.session_id).await;
    assert!(!lock(&state)
        .sessions
        .iter()
        .any(|meta| meta.session_id == a.session_id));

    let mut recreated = a.clone();
    recreated.created_at_ms = a.created_at_ms + 1;
    harness.controller.live.lock().expect("live lock").push(recreated.clone());
    harness.scope.require_service::<dyn SessionStore>().expect("store service")
        .create_session(recreated.clone()).await.expect("session recreated");
    harness.scope.event_bus().publish(
        &topics::SESSION_CREATED,
        &harness.scope,
        "frontend_cli_test",
        None,
        SessionCreatedEvent {
            meta: recreated,
            scope_id: harness.scope.id(),
            operation_id: None,
        },
    ).await.expect("creation event publishes");
    harness.next_view(|view| view.sessions.contains(&a.session_id)).await;
    harness.scope.event_bus().publish(
        &topics::LLM_RESPONSE_CHUNK,
        &harness.scope,
        "frontend_cli_test",
        None,
        LlmResponseChunkEvent {
            session_id: a.session_id.clone(),
            agent_id: AgentId::new("agent-new"),
            llm_call_id: None,
            turn_id: TurnId::new("turn-new"),
            delta: "new incarnation content".to_string(),
        },
    ).await.expect("new content publishes");
    assert!(harness.wait_for_logged_write("new incarnation content").await);
    harness.finish().await;
    assert!(lock(&log).writes.iter().any(|line| line.contains("new incarnation content")));
}

#[tokio::test]
async fn stored_only_deletion_is_event_driven_and_does_not_change_unrelated_focus() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    let mut stored = Harness::start(
        directory.path(),
        vec![a.clone()],
        vec![a.clone(), b.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    let state = Arc::clone(&stored.state);
    let log = Arc::clone(&stored.log);
    let controller = Arc::clone(&stored.controller);
    stored.send("/session rm session-b confirm");
    stored.wait_for_write(&local_operation_receipt("session deleted")).await;
    stored.wait_for_forget(&b.session_id).await;
    assert!(!lock(&state)
        .sessions
        .iter()
        .any(|meta| meta.session_id == b.session_id));
    assert_eq!(lock(&state).focused, Some(a.session_id.clone()));
    assert!(controller.attached.lock().expect("attached lock").is_empty());
    publish_session_deleted(&stored.scope, &SessionId::new("unrelated-session")).await;
    assert_eq!(lock(&state).focused, Some(a.session_id.clone()));
    assert_eq!(log.lock().expect("surface lock").forgotten, vec![b.session_id.clone()]);
    assert!(controller.attached.lock().expect("attached lock").is_empty());
    stored.finish().await;
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-a");

    let mut last = Harness::start(
        directory.path(),
        vec![a.clone()],
        vec![a.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    let state = Arc::clone(&last.state);
    last.send("/session rm confirm");
    last.wait_for_write(&local_operation_receipt("session deleted")).await;
    last.wait_for_forget(&a.session_id).await;
    assert!(!lock(&state)
        .sessions
        .iter()
        .any(|meta| meta.session_id == a.session_id));
    last.finish().await;
    assert!(lock(&state).focused.is_none());
    assert!(read_state(directory.path()).get("last_focused_session").is_none());
}

#[tokio::test]
async fn state_io_failure_does_not_block_a_focus_change() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    let harness = Harness::start(directory.path(), vec![a.clone(), b.clone()], vec![a, b.clone()], None, None, None, None).await;
    std::fs::remove_file(state_file(directory.path())).expect("startup state removed");
    std::fs::create_dir(state_file(directory.path())).expect("unreadable state fixture");
    let state = Arc::clone(&harness.state);
    let log = Arc::clone(&harness.log);
    harness.send("/session sw session-b");
    harness.finish().await;
    assert_eq!(lock(&state).focused, Some(b.session_id));
    assert!(state_file(directory.path()).is_dir());
    let log = log.lock().expect("surface lock");
    let diagnostic = log.writes.iter().find(|line| line.contains("local state")).expect("diagnostic shown");
    assert!(!diagnostic.contains("session-b"));
    let directory_text = directory.path().display().to_string();
    assert!(!diagnostic.contains(directory_text.as_str()));
}

#[tokio::test]
async fn bare_and_invalid_local_delete_requests_do_not_change_frontend_focus() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let harness = Harness::start(directory.path(), vec![a.clone()], vec![a.clone()], None, None, None, None).await;
    let state = Arc::clone(&harness.state);
    let log = Arc::clone(&harness.log);
    let controller = Arc::clone(&harness.controller);
    let store = harness
        .scope
        .require_service::<dyn SessionStore>()
        .expect("store service");
    harness.send("/session rm");
    harness.send("/session rm session-a");
    harness.send("/session rm session-a confirm extra");
    harness.send("/session rm \"session-a confirm");
    harness.finish().await;
    assert_eq!(lock(&state).focused, Some(a.session_id.clone()));
    assert!(controller.live.lock().expect("live lock").iter().any(|meta| meta.session_id == a.session_id));
    assert!(store.load_session(&a.session_id).await.is_ok());
    assert!(log.lock().expect("surface lock").forgotten.is_empty());
    assert_eq!(read_state(directory.path())["last_focused_session"], "session-a");
}

#[tokio::test]
async fn default_bottom_cache_rate_demands_summary_for_focused_session() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-default-rate", None);
    let harness = Harness::start(
        directory.path(),
        vec![a.clone()],
        vec![a.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    harness.wait_for_metric_reads(1).await;
    assert_eq!(harness.metric_reads(), vec![a.session_id.clone()]);
    harness.finish().await;
}

#[tokio::test]
async fn status_hydration_is_demand_driven_and_refreshes_only_requested_data() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-metrics-a", None);
    let b = meta("session-metrics-b", None);
    let mut harness = Harness::start_without_summary_demand(
        directory.path(),
        vec![a.clone(), b.clone()],
        vec![a.clone(), b.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    let active_list_calls = harness.active_list_calls();
    harness.set_metrics(&a.session_id.0, metric_summary(4, 2));

    harness
        .set_templates(vec!["{{recorded_root_turns}}".to_string()], Vec::new())
        .await;
    harness
        .next_view(|view| view.top_status_bar == vec!["{{recorded_root_turns}}"])
        .await;
    assert!(harness.metric_reads().is_empty());
    assert_eq!(harness.active_list_calls(), active_list_calls);

    harness
        .set_templates(
            vec!["{session}".to_string()],
            vec!["{recorded_root_turns}".to_string()],
        )
        .await;
    harness.wait_for_metric_reads(1).await;
    let fetched = harness
        .next_view(|view| {
            view.bottom_status_bar == vec!["{recorded_root_turns}"]
                && view.status.get("recorded_root_turns").map(String::as_str) == Some("4")
        })
        .await;
    assert_eq!(harness.metric_reads(), vec![a.session_id.clone()]);
    assert_eq!(harness.active_list_calls(), active_list_calls);

    harness
        .scope
        .event_bus()
        .publish(
            &topics::STATUS_BAR_UPDATED,
            &harness.scope,
            "frontend_cli_test",
            None,
            StatusBarUpdatedEvent {
                session_id: Some(a.session_id.clone()),
                key: Some("model".to_string()),
            },
        )
        .await
        .expect("status refresh publishes");
    harness
        .next_view(|view| view.sync_count > fetched.sync_count)
        .await;
    assert_eq!(harness.metric_reads(), vec![a.session_id.clone()]);

    harness
        .set_templates(vec!["{live_session_count}".to_string()], Vec::new())
        .await;
    let live_count = harness
        .next_view(|view| {
            view.top_status_bar == vec!["{live_session_count}"]
                && view.status.get("live_session_count").map(String::as_str) == Some("2")
        })
        .await;
    assert!(live_count.sync_count > fetched.sync_count);
    assert_eq!(harness.metric_reads(), vec![a.session_id.clone()]);
    assert_eq!(harness.active_list_calls(), active_list_calls + 1);
    harness.finish().await;
}

#[tokio::test]
async fn focused_background_busy_count_refreshes_for_other_session_transitions_and_close() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-busy-focus", None);
    let b = meta("session-busy-background", None);
    let mut harness = Harness::start(
        directory.path(),
        vec![a.clone(), b.clone()],
        vec![a.clone(), b.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    harness
        .set_templates(Vec::new(), vec!["{background_busy_count}".to_string()])
        .await;
    harness
        .next_view(|view| {
            view.focused.as_ref() == Some(&a.session_id)
                && view
                    .status
                    .get("background_busy_count")
                    .map(String::as_str)
                    == Some("0")
        })
        .await;
    let baseline_metrics = harness.metric_reads();

    let mut b_status = live_status(harness.scope.id());
    b_status.busy = true;
    harness
        .controller
        .live_status
        .lock()
        .expect("live status lock")
        .insert(b.session_id.clone(), b_status);
    harness
        .scope
        .event_bus()
        .publish(
            &topics::SESSION_TURN_STARTED,
            &harness.scope,
            "frontend_cli_test",
            None,
            rcode_protocol::TurnStartedEvent {
                session_id: b.session_id.clone(),
                agent_id: AgentId::new("agent-b"),
                turn_id: TurnId::new("turn-b-1"),
                config_version: 0,
                operation_id: None,
            },
        )
        .await
        .expect("background turn start publishes");
    harness
        .next_view(|view| {
            view.focused.as_ref() == Some(&a.session_id)
                && view
                    .status
                    .get("background_busy_count")
                    .map(String::as_str)
                    == Some("1")
        })
        .await;

    harness
        .controller
        .live_status
        .lock()
        .expect("live status lock")
        .get_mut(&b.session_id)
        .expect("background status exists")
        .busy = false;
    harness
        .scope
        .event_bus()
        .publish(
            &topics::SESSION_TURN_COMPLETED,
            &harness.scope,
            "frontend_cli_test",
            None,
            rcode_protocol::TurnCompletedEvent {
                session_id: b.session_id.clone(),
                agent_id: AgentId::new("agent-b"),
                turn_id: TurnId::new("turn-b-1"),
                status: TurnCompletionStatus::Completed,
                final_content: None,
                error: None,
                total_usage: rcode_protocol::TokenUsage::default(),
                turn_metrics: None,
                operation_id: None,
            },
        )
        .await
        .expect("background turn completion publishes");
    harness
        .next_view(|view| {
            view.focused.as_ref() == Some(&a.session_id)
                && view
                    .status
                    .get("background_busy_count")
                    .map(String::as_str)
                    == Some("0")
        })
        .await;

    harness
        .controller
        .live_status
        .lock()
        .expect("live status lock")
        .get_mut(&b.session_id)
        .expect("background status exists")
        .busy = true;
    harness
        .scope
        .event_bus()
        .publish(
            &topics::SESSION_TURN_STARTED,
            &harness.scope,
            "frontend_cli_test",
            None,
            rcode_protocol::TurnStartedEvent {
                session_id: b.session_id.clone(),
                agent_id: AgentId::new("agent-b"),
                turn_id: TurnId::new("turn-b-2"),
                config_version: 0,
                operation_id: None,
            },
        )
        .await
        .expect("second background turn start publishes");
    harness
        .next_view(|view| {
            view.focused.as_ref() == Some(&a.session_id)
                && view
                    .status
                    .get("background_busy_count")
                    .map(String::as_str)
                    == Some("1")
        })
        .await;

    harness
        .controller
        .live
        .lock()
        .expect("live lock")
        .retain(|meta| meta.session_id != b.session_id);
    harness
        .controller
        .live_status
        .lock()
        .expect("live status lock")
        .remove(&b.session_id);
    harness
        .scope
        .event_bus()
        .publish(
            &topics::SESSION_CLOSED,
            &harness.scope,
            "frontend_cli_test",
            None,
            SessionClosedEvent {
                session_id: b.session_id.clone(),
                reason: "background close".to_string(),
                operation_id: None,
            },
        )
        .await
        .expect("background close publishes");
    let closed = harness
        .next_view(|view| {
            view.focused.as_ref() == Some(&a.session_id)
                && view
                    .status
                    .get("background_busy_count")
                    .map(String::as_str)
                    == Some("0")
        })
        .await;
    assert_eq!(closed.focused, Some(a.session_id.clone()));
    assert_eq!(harness.metric_reads(), baseline_metrics);
    harness.finish().await;
}

#[tokio::test]
async fn focused_attach_hint_refreshes_summary_without_unrelated_requeries() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-attach-hint", None);
    let mut harness = Harness::start(
        directory.path(),
        vec![a.clone()],
        vec![a.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    harness.set_metrics(&a.session_id.0, metric_summary(4, 0));
    harness
        .set_templates(
            vec!["{session}".to_string()],
            vec!["{recorded_root_turns}".to_string()],
        )
        .await;
    harness
        .next_view(|view| {
            view.focused.as_ref() == Some(&a.session_id)
                && view.status.get("recorded_root_turns").map(String::as_str) == Some("4")
        })
        .await;
    let baseline_metrics = harness.metric_reads();
    assert_eq!(baseline_metrics.last(), Some(&a.session_id));

    harness.set_metrics(&a.session_id.0, metric_summary(8, 0));
    harness
        .scope
        .event_bus()
        .publish(
            &topics::STATUS_BAR_UPDATED,
            &harness.scope,
            "frontend_cli_test",
            None,
            StatusBarUpdatedEvent {
                session_id: Some(a.session_id.clone()),
                key: None,
            },
        )
        .await
        .expect("attach hint publishes");
    harness
        .next_view(|view| {
            view.focused.as_ref() == Some(&a.session_id)
                && view.status.get("recorded_root_turns").map(String::as_str) == Some("8")
        })
        .await;
    let attach_metrics = harness.metric_reads();
    assert_eq!(attach_metrics.len(), baseline_metrics.len() + 1);
    assert_eq!(attach_metrics.last(), Some(&a.session_id));

    harness.set_metrics(&a.session_id.0, metric_summary(15, 0));
    let current = harness
        .next_view(|view| {
            view.focused.as_ref() == Some(&a.session_id)
                && view.status.get("recorded_root_turns").map(String::as_str) == Some("8")
        })
        .await;
    harness
        .scope
        .event_bus()
        .publish(
            &topics::STATUS_BAR_UPDATED,
            &harness.scope,
            "frontend_cli_test",
            None,
            StatusBarUpdatedEvent {
                session_id: Some(a.session_id.clone()),
                key: Some("model".to_string()),
            },
        )
        .await
        .expect("unrelated status event publishes");
    harness
        .next_view(|view| {
            view.focused.as_ref() == Some(&a.session_id)
                && view.sync_count > current.sync_count
        })
        .await;
    assert_eq!(harness.metric_reads(), attach_metrics);
    harness.finish().await;
}

#[tokio::test]
async fn status_hydration_ignores_styles_escapes_and_unknown_placeholders() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-status-demand", None);
    let mut harness = Harness::start_without_summary_demand(
        directory.path(),
        vec![a.clone()],
        vec![a.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    let active_list_calls = harness.active_list_calls();
    harness.set_metrics(&a.session_id.0, metric_summary(4, 2));
    let top = "{bold}{#CE412B}{{recorded_root_turns}}".to_string();
    let bottom = "{bg:#A0b1C2}{{live_session_count}}{unknown_status}".to_string();
    harness
        .set_templates(vec![top.clone()], vec![bottom.clone()])
        .await;
    harness
        .next_view(|view| {
            view.top_status_bar == vec![top.clone()]
                && view.bottom_status_bar == vec![bottom.clone()]
        })
        .await;

    assert!(harness.metric_reads().is_empty());
    assert_eq!(harness.active_list_calls(), active_list_calls);
    harness.finish().await;
}

#[tokio::test]
async fn status_hydration_strips_placeholder_format_suffixes_for_demand() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-format-demand", None);
    let mut harness = Harness::start_without_summary_demand(
        directory.path(),
        vec![a.clone()],
        vec![a.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    let active_list_calls = harness.active_list_calls();
    harness.set_metrics(&a.session_id.0, metric_summary(5, 2));
    harness
        .set_templates(
            vec!["{recorded_root_turns|grouped}".to_string()],
            vec!["{live_session_count|compact}".to_string()],
        )
        .await;
    harness.wait_for_metric_reads(1).await;
    harness
        .next_view(|view| {
            view.top_status_bar == vec!["{recorded_root_turns|grouped}"]
                && view.bottom_status_bar == vec!["{live_session_count|compact}"]
                && view.status.get("recorded_root_turns").map(String::as_str) == Some("5")
                && view.status.get("live_session_count").map(String::as_str) == Some("1")
        })
        .await;
    assert_eq!(harness.metric_reads(), vec![a.session_id.clone()]);
    assert_eq!(harness.active_list_calls(), active_list_calls + 1);
    harness.finish().await;
}

#[tokio::test]
async fn status_hydration_cancels_stale_a_to_b_to_a_results() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-hydrate-a", None);
    let b = meta("session-hydrate-b", None);
    let mut harness = Harness::start_without_summary_demand(
        directory.path(),
        vec![a.clone(), b.clone()],
        vec![a.clone(), b.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    let stale = harness.gate_metrics(&a.session_id.0);
    harness.set_metrics(&a.session_id.0, metric_summary(22, 0));
    harness
        .set_templates(vec!["{recorded_root_turns}".to_string()], Vec::new())
        .await;
    harness
        .next_view(|view| view.top_status_bar == vec!["{recorded_root_turns}"])
        .await;
    harness.wait_for_metric_reads(1).await;

    harness.send("/session sw session-hydrate-b");
    harness.send("/session sw session-hydrate-a");
    let returned_to_a = harness
        .next_view(|view| {
            view.focused.as_ref() == Some(&a.session_id)
                && view.status.get("recorded_root_turns").map(String::as_str) == Some("22")
        })
        .await;
    assert!(returned_to_a.sync_count > 0);
    assert!(stale.send(Some(metric_summary(99, 0))).is_err());
    assert_eq!(
        harness.metric_reads(),
        vec![a.session_id.clone(), a.session_id.clone()]
    );
    harness.finish().await;
}

#[tokio::test]
async fn status_template_change_cancels_the_previous_hydration() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-template", None);
    let mut harness = Harness::start_without_summary_demand(
        directory.path(),
        vec![a.clone()],
        vec![a.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    let stale = harness.gate_metrics(&a.session_id.0);
    harness.set_metrics(&a.session_id.0, metric_summary(4, 0));
    harness
        .set_templates(vec!["{recorded_root_turns}".to_string()], Vec::new())
        .await;
    harness
        .next_view(|view| view.top_status_bar == vec!["{recorded_root_turns}"])
        .await;
    harness.wait_for_metric_reads(1).await;

    harness.set_metrics(&a.session_id.0, metric_summary(0, 8));
    harness
        .set_templates(vec!["{recorded_subagent_turns}".to_string()], Vec::new())
        .await;
    harness.wait_for_metric_reads(2).await;
    harness
        .next_view(|view| {
            view.top_status_bar == vec!["{recorded_subagent_turns}"]
                && view.status.get("recorded_subagent_turns").map(String::as_str) == Some("8")
        })
        .await;
    assert!(stale.send(Some(metric_summary(99, 0))).is_err());
    assert_eq!(
        harness.metric_reads(),
        vec![a.session_id.clone(), a.session_id.clone()]
    );
    harness.finish().await;
}

#[tokio::test]
async fn plain_surface_does_not_hydrate_status_placeholders() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-plain-status", None);
    let mut harness = Harness::start_with_status_bar(
        directory.path(),
        vec![a.clone()],
        vec![a.clone()],
        None,
        None,
        None,
        None,
        false,
    )
    .await;
    let active_list_calls = harness.active_list_calls();
    harness.set_metrics(&a.session_id.0, metric_summary(3, 0));
    harness
        .set_templates(
            vec!["{recorded_root_turns}".to_string()],
            vec!["{live_session_count}".to_string()],
        )
        .await;
    harness
        .next_view(|view| view.top_status_bar == vec!["{recorded_root_turns}"])
        .await;
    tokio::task::yield_now().await;
    assert!(harness.metric_reads().is_empty());
    assert_eq!(harness.active_list_calls(), active_list_calls);
    harness.finish().await;
}

#[tokio::test]
async fn focus_switch_commits_seeded_transcript_and_projected_status_before_notice() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("focus-a", Some("Alpha"));
    let b = meta("focus-b", Some("Bravo"));
    let registry = Arc::new(StatusBarRegistry::new());
    for key in ["session", "recorded_root_turns"] {
        registry
            .register(Arc::new(TestStatus(key)))
            .expect("status provider registers");
    }
    let mut harness = Harness::start(
        directory.path(),
        vec![a.clone(), b.clone()],
        vec![a.clone(), b.clone()],
        None,
        None,
        None,
        Some(registry),
    )
    .await;
    harness.set_metrics(&a.session_id.0, metric_summary(7, 0));
    harness
        .set_templates(vec!["{session}".to_string()], vec!["{recorded_root_turns}".to_string()])
        .await;
    harness.wait_for_metric_reads(1).await;
    harness
        .next_view(|view| view.status.get("recorded_root_turns").map(String::as_str) == Some("7"))
        .await;

    harness.send("/session sw focus-b");
    let committed = harness
        .next_view(|view| {
            view.focused.as_ref() == Some(&b.session_id)
                && view.status.get("session").map(String::as_str) == Some("Bravo")
        })
        .await;
    assert_eq!(committed.status.get("session").map(String::as_str), Some("Bravo"));
    assert_eq!(committed.status.get("recorded_root_turns"), None);
    harness
        .next_view(|view| {
            view.focused.as_ref() == Some(&b.session_id)
                && view.sync_count > committed.sync_count
        })
        .await;
    let log = harness.log.lock().expect("surface lock");
    let seeded = log.timeline.iter().position(|entry| entry == "seed:focus-b")
        .expect("target history is seeded");
    let focused = log.timeline.iter().position(|entry| entry == "sync:focus-b")
        .filter(|index| *index > seeded)
        .expect("target view commits after history seeding");
    let notice = log.timeline.iter().position(|entry| entry == "write:focused session focus-b")
        .expect("focus notice is written");
    assert!(focused < notice, "the focused view commits before its notice");
    drop(log);
    harness.finish().await;
}

#[tokio::test]
async fn live_count_hydrates_without_focus_and_displays_supported_empty() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let mut harness = Harness::start(
        directory.path(),
        Vec::new(),
        Vec::new(),
        None,
        None,
        None,
        None,
    )
    .await;
    let startup_sync = harness.initial.sync_count;
    harness.next_view(|view| view.sync_count > startup_sync).await;
    let active_list_calls = harness.active_list_calls();
    harness
        .set_templates(vec!["{live_session_count}".to_string()], Vec::new())
        .await;
    let empty = harness
        .next_view(|view| {
            view.focused.is_none()
                && view.status.get("live_session_count").map(String::as_str) == Some("0")
        })
        .await;
    assert!(empty.sync_count > startup_sync);
    assert_eq!(harness.active_list_calls(), active_list_calls + 1);
    assert!(harness.metric_reads().is_empty());
    harness.finish().await;
}

#[tokio::test]
async fn live_count_completes_while_focused_summary_read_is_held() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("held-summary", None);
    let mut harness = Harness::start_without_summary_demand(
        directory.path(),
        vec![a.clone()],
        vec![a.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    let startup_sync = harness.initial.sync_count;
    harness.next_view(|view| view.sync_count > startup_sync).await;
    let active_list_calls = harness.active_list_calls();
    let release_summary = harness.gate_metrics(&a.session_id.0);
    harness
        .set_templates(
            vec!["{recorded_root_turns}".to_string()],
            vec!["{live_session_count}".to_string()],
        )
        .await;
    let count_view = harness
        .next_view(|view| {
            view.top_status_bar == vec!["{recorded_root_turns}"]
                && view.status.get("live_session_count").map(String::as_str) == Some("1")
        })
        .await;
    assert_eq!(count_view.status.get("recorded_root_turns"), None);
    assert_eq!(harness.metric_reads(), vec![a.session_id.clone()]);
    assert_eq!(harness.active_list_calls(), active_list_calls + 1);

    release_summary
        .send(Some(metric_summary(5, 0)))
        .expect("held summary is still requested");
    let hydrated = harness
        .next_view(|view| {
            view.status.get("recorded_root_turns").map(String::as_str) == Some("5")
                && view.status.get("live_session_count").map(String::as_str) == Some("1")
        })
        .await;
    assert!(hydrated.sync_count > count_view.sync_count);
    assert_eq!(harness.active_list_calls(), active_list_calls + 1);
    harness.finish().await;
}

#[tokio::test]
async fn only_exact_root_global_count_hint_requeries_live_sessions() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("status-hints", None);
    let mut harness = Harness::start(
        directory.path(),
        vec![a.clone()],
        vec![a],
        None,
        None,
        None,
        None,
    )
    .await;
    let startup_sync = harness.initial.sync_count;
    harness.next_view(|view| view.sync_count > startup_sync).await;
    harness
        .set_templates(vec!["{live_session_count}".to_string()], Vec::new())
        .await;
    let counted = harness
        .next_view(|view| view.status.get("live_session_count").map(String::as_str) == Some("1"))
        .await;
    let baseline_calls = harness.active_list_calls();
    harness.controller.live.lock().expect("live session lock")
        .push(meta("status-hints-second", None));

    let publish = |scope: &Scope, session_id: Option<SessionId>, key: Option<&str>| {
        let scope = scope.clone();
        let key = key.map(str::to_string);
        async move {
            scope
                .event_bus()
                .publish(
                    &topics::STATUS_BAR_UPDATED,
                    &scope,
                    "frontend_cli_test",
                    None,
                    StatusBarUpdatedEvent { session_id, key },
                )
                .await
                .expect("status hint publishes");
        }
    };
    publish(&harness.scope, None, Some("model")).await;
    let unrelated = harness
        .next_view(|view| view.sync_count > counted.sync_count)
        .await;
    assert_eq!(harness.active_list_calls(), baseline_calls);
    assert_eq!(unrelated.status.get("live_session_count").map(String::as_str), Some("1"));

    publish(
        &harness.scope,
        Some(SessionId::new("status-hints")),
        Some("live_session_count"),
    )
    .await;
    let scoped = harness
        .next_view(|view| view.sync_count > unrelated.sync_count)
        .await;
    assert_eq!(harness.active_list_calls(), baseline_calls);
    assert_eq!(scoped.status.get("live_session_count").map(String::as_str), Some("1"));

    publish(&harness.scope, None, None).await;
    let no_key = harness
        .next_view(|view| view.sync_count > scoped.sync_count)
        .await;
    assert_eq!(harness.active_list_calls(), baseline_calls);

    let child = harness.scope.fork();
    publish(&child, None, Some("live_session_count")).await;
    let child_hint = harness
        .next_view(|view| view.sync_count > no_key.sync_count)
        .await;
    assert_eq!(harness.active_list_calls(), baseline_calls);
    assert_eq!(child_hint.status.get("live_session_count").map(String::as_str), Some("1"));

    publish(&harness.scope, None, Some("live_session_count")).await;
    let refreshed = harness
        .next_view(|view| view.status.get("live_session_count").map(String::as_str) == Some("2"))
        .await;
    assert!(refreshed.sync_count > child_hint.sync_count);
    assert_eq!(harness.active_list_calls(), baseline_calls + 1);
    harness.finish().await;
}


#[tokio::test]
async fn switch_attaches_internal_store_session_and_binds_current_scope() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = meta("switch-internal-store", None);
    let session_scope = scope.id();
    let mut controller = replay_controller(&scope, None, Vec::new());
    {
        let controller = Arc::get_mut(&mut controller).expect("controller is uniquely owned");
        controller.stored = vec![session.clone()];
        controller
            .live_status
            .lock()
            .expect("live status lock")
            .insert(session.session_id.clone(), live_status(session_scope));
    }
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session.session_id,
        Arc::new(Mutex::new(SurfaceLog::default())),
        true,
        None,
    );

    ui.switch_session(session.session_id.clone(), test_operation(&scope))
        .await
        .expect("stored session attaches through switch");

    assert_eq!(
        controller.attached.lock().expect("attached lock").as_slice(),
        &[session.session_id.clone()]
    );
    assert_eq!(
        ui.live_session_scopes
            .get(&session.session_id)
            .map(|live| live.scope_id),
        Some(session_scope)
    );
}

#[tokio::test]
async fn scoped_status_event_binds_only_after_external_official_attach() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = meta("external-status-attach", None);
    let session_scope = scope.id();
    let mut controller = replay_controller(&scope, None, Vec::new());
    {
        let controller = Arc::get_mut(&mut controller).expect("controller is uniquely owned");
        controller.stored = vec![session.clone()];
        controller
            .live_status
            .lock()
            .expect("live status lock")
            .insert(session.session_id.clone(), live_status(session_scope));
    }
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session.session_id,
        Arc::new(Mutex::new(SurfaceLog::default())),
        true,
        None,
    );
    let status_event = || BusEvent::StatusBarUpdated {
        payload: Arc::new(StatusBarUpdatedEvent {
            session_id: Some(session.session_id.clone()),
            key: Some("turn_status".to_string()),
        }),
        scope_id: session_scope,
    };

    assert!(!ui
        .handle_event_in_scope(1, status_event(), session_scope, scope.lineage())
        .await
        .expect("status without a live attach is handled"));
    assert!(!ui.live_session_scopes.contains_key(&session.session_id));

    controller
        .attach_session(test_operation(&scope), &session.session_id)
        .await
        .expect("external official attach succeeds");
    assert!(!ui
        .handle_event_in_scope(2, status_event(), session_scope, scope.lineage())
        .await
        .expect("external attach status event is handled"));
    assert_eq!(
        ui.live_session_scopes
            .get(&session.session_id)
            .map(|live| live.scope_id),
        Some(session_scope)
    );
}

#[tokio::test]
async fn first_external_attach_answer_and_terminal_bind_before_status_event() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = meta("external-answer-before-status", None);
    let session_scope = scope.fork();
    let mut controller = replay_controller(&scope, None, Vec::new());
    {
        let controller = Arc::get_mut(&mut controller).expect("controller is uniquely owned");
        controller.stored = vec![session.clone()];
        controller
            .live_status
            .lock()
            .expect("live status lock")
            .insert(session.session_id.clone(), live_status(session_scope.id()));
    }
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = answer_footer_ui(
        &scope,
        Arc::clone(&controller),
        &session.session_id,
        Arc::clone(&log),
    );
    controller
        .attach_session(test_operation(&scope), &session.session_id)
        .await
        .expect("external official attach succeeds");

    let agent_id = AgentId::new("external-agent");
    let turn_id = TurnId::new("external-turn");
    let agent_scope = session_scope.fork();
    let turn_scope = agent_scope.fork();
    let anchor = TurnDisplayAnchor {
        session_id: session.session_id.clone(),
        agent_id: agent_id.clone(),
        turn_id: turn_id.clone(),
        record_id: "external-record".to_string(),
        root_record_id: "external-record".to_string(),
        parent_record_id: None,
        parent_agent_id: None,
        kind: TurnDisplayAnchorKind::FinalReply,
        root_reply_ordinal: None,
        interval_index: None,
    };
    let mut message = DialogMessage::assistant("first external answer", Vec::new(), 1);
    message.extra.insert(
        rcode_protocol::TURN_DISPLAY_ANCHOR_KEY.to_string(),
        serde_json::to_value(anchor).expect("answer anchor serializes"),
    );
    turn_scope
        .event_bus()
        .publish(
            &rcode_protocol::topics::LLM_RESPONSE_COMPLETED,
            &turn_scope,
            "focus-test",
            None,
            rcode_protocol::LlmResponseCompletedEvent {
                session_id: session.session_id.clone(),
                agent_id: agent_id.clone(),
                turn_id: turn_id.clone(),
                llm_call_id: None,
                message,
                finish_reason: rcode_protocol::FinishReason::Stop,
                usage: rcode_protocol::TokenUsage::default(),
            },
        )
        .await
        .expect("first answer publishes");
    let answer = ui.events.next().await.expect("event stream remains open")
        .expect("first answer is dequeued before status");
    ui.handle_enveloped_event(answer)
        .await
        .expect("first answer binds the external scope");
    assert_eq!(
        ui.live_session_scopes
            .get(&session.session_id)
            .map(|live| live.scope_id),
        Some(session_scope.id())
    );

    let metrics = TurnMetricsView {
        record: TurnMetricsRecord {
            record_id: "external-record".to_string(),
            parent_record_id: None,
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            status: TurnCompletionStatus::Completed,
            completed_at_ms: 42,
            duration_ms: 12,
            totals: TurnMetricsTotals::default(),
            intervals: Vec::new(),
            response_ledger: false,
        },
        total_tokens: Some(5),
    };
    turn_scope
        .event_bus()
        .publish(
            &rcode_protocol::topics::SESSION_TURN_COMPLETED,
            &turn_scope,
            "focus-test",
            None,
            rcode_protocol::TurnCompletedEvent {
                session_id: session.session_id.clone(),
                agent_id,
                turn_id,
                status: TurnCompletionStatus::Completed,
                final_content: Some("first external answer".to_string()),
                error: None,
                total_usage: rcode_protocol::TokenUsage::default(),
                turn_metrics: Some(metrics.clone()),
                operation_id: None,
            },
        )
        .await
        .expect("terminal publishes");
    let terminal = ui.events.next().await.expect("event stream remains open")
        .expect("terminal is dequeued before status");
    ui.handle_enveloped_event(terminal)
        .await
        .expect("terminal joins the first answer footer");
    assert_eq!(
        log.lock()
            .expect("surface log lock")
            .hydrated_metrics
            .as_slice(),
        &[(session.session_id.clone(), vec![metrics])]
    );

    session_scope
        .event_bus()
        .publish(
            &rcode_protocol::topics::STATUS_BAR_UPDATED,
            &session_scope,
            "focus-test",
            None,
            StatusBarUpdatedEvent {
                session_id: Some(session.session_id.clone()),
                key: Some("turn_status".to_string()),
            },
        )
        .await
        .expect("later status event publishes");
    let status = ui.events.next().await.expect("event stream remains open")
        .expect("later status is dequeued");
    assert!(!ui
        .handle_enveloped_event(status)
        .await
        .expect("later status is processed"));
}

#[tokio::test]
async fn deletion_events_fence_queued_content_and_stale_deletions_across_recreation() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = meta("deleted-live-session", None);
    let session_id = session.session_id.clone();
    let session_scope = scope.id();
    let mut controller = replay_controller(&scope, None, Vec::new());
    {
        let controller = Arc::get_mut(&mut controller).expect("controller is uniquely owned");
        controller.live.lock().expect("live lock").push(session.clone());
        controller
            .live_status
            .lock()
            .expect("live status lock")
            .insert(session_id.clone(), live_status(session_scope));
    }
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session_id,
        Arc::clone(&log),
        true,
        None,
    );
    lock(&ui.state).upsert_session_with_focus(session.clone(), false);
    ui.bind_live_session_scope(&session_id, session_scope, 1)
        .await
        .expect("scope binds");
    controller
        .live
        .lock()
        .expect("live lock")
        .retain(|meta| &meta.session_id != &session_id);

    let deletion_event_id = 5;
    assert!(!ui
        .handle_event_in_scope(
            deletion_event_id,
            BusEvent::SessionDeleted(Arc::new(SessionDeletedEvent {
                session_id: session_id.clone(),
                operation_id: None,
            })),
            scope.id(),
            scope.lineage(),
        )
        .await
        .expect("deletion event applies"));
    assert_eq!(ui.deleted_sessions[&session_id], deletion_event_id);
    assert!(!ui.live_session_scopes.contains_key(&session_id));
    assert!(!ui
        .handle_event_in_scope(
            deletion_event_id,
            BusEvent::SessionDeleted(Arc::new(SessionDeletedEvent {
                session_id: session_id.clone(),
                operation_id: None,
            })),
            scope.id(),
            scope.lineage(),
        )
        .await
        .expect("duplicate deletion event is ignored"));
    assert!(!ui
        .handle_event_in_scope(
            deletion_event_id,
            BusEvent::LlmChunk(Arc::new(LlmResponseChunkEvent {
                session_id: session_id.clone(),
                agent_id: AgentId::new("agent-0"),
                turn_id: TurnId::new("turn-old"),
                delta: "late deleted content".to_string(),
                llm_call_id: None,
            })),
            session_scope,
            scope.lineage(),
        )
        .await
        .expect("queued deleted content is ignored"));
    assert!(!ui
        .handle_event_in_scope(
            deletion_event_id,
            BusEvent::StatusBarUpdated {
                payload: Arc::new(StatusBarUpdatedEvent {
                    session_id: Some(session_id.clone()),
                    key: Some("turn_status".to_string()),
                }),
                scope_id: session_scope,
            },
            session_scope,
            scope.lineage(),
        )
        .await
        .expect("stale status event is ignored"));
    assert!(!ui
        .handle_event_in_scope(
            deletion_event_id,
            BusEvent::SessionClosed(Arc::new(SessionClosedEvent {
                session_id: session_id.clone(),
                reason: "deleted".to_string(),
                operation_id: None,
            })),
            session_scope,
            scope.lineage(),
        )
        .await
        .expect("queued close is ignored"));
    assert_eq!(
        log.lock().expect("surface lock").forgotten,
        vec![session_id.clone()]
    );

    let mut recreated = session;
    recreated.created_at_ms += 1;
    controller.live.lock().expect("live lock").push(recreated.clone());
    assert!(!ui
        .handle_event_in_scope(
            10,
            BusEvent::SessionCreated(Arc::new(SessionCreatedEvent {
                meta: recreated,
                scope_id: session_scope,
                operation_id: None,
            })),
            session_scope,
            scope.lineage(),
        )
        .await
        .expect("same ID session is recreated"));
    assert!(!ui.deleted_sessions.contains_key(&session_id));
    assert!(!ui
        .handle_event_in_scope(
            9,
            BusEvent::SessionDeleted(Arc::new(SessionDeletedEvent {
                session_id: session_id.clone(),
                operation_id: None,
            })),
            scope.id(),
            scope.lineage(),
        )
        .await
        .expect("stale deletion event is ignored"));
    assert!(!ui
        .handle_event_in_scope(
            9,
            BusEvent::LlmChunk(Arc::new(LlmResponseChunkEvent {
                session_id: session_id.clone(),
                agent_id: AgentId::new("agent-old"),
                turn_id: TurnId::new("turn-old"),
                delta: "stale incarnation content".to_string(),
                llm_call_id: None,
            })),
            session_scope,
            scope.lineage(),
        )
        .await
        .expect("stale incarnation content is ignored"));
    assert!(
        ui.focus_session_target(&session_id)
            .await
            .expect("recreated session can be explicitly focused")
    );
    assert_eq!(lock(&ui.state).focused, Some(session_id.clone()));
    assert!(ui
        .handle_event_in_scope(
            11,
            BusEvent::LlmChunk(Arc::new(LlmResponseChunkEvent {
                session_id: session_id.clone(),
                agent_id: AgentId::new("agent-new"),
                turn_id: TurnId::new("turn-new"),
                delta: "new incarnation content".to_string(),
                llm_call_id: None,
            })),
            session_scope,
            scope.lineage(),
        )
        .await
        .expect("new incarnation content is accepted"));
    assert!(log
        .lock()
        .expect("surface lock")
        .writes
        .iter()
        .any(|line| line.contains("new incarnation content")));
    assert!(!log
        .lock()
        .expect("surface lock")
        .writes
        .iter()
        .any(|line| line.contains("late deleted content") || line.contains("stale incarnation content")));
}

#[tokio::test]
async fn queued_old_lifecycle_events_reset_same_id_turn_and_transcript_before_recreation() {
    let scope = Scope::new_root(ConfigDocument::new());
    let old_scope = scope.fork();
    let new_scope = scope.fork();
    let session = meta("reused-session-id", Some("old generation"));
    let session_id = session.session_id.clone();
    let mut controller = replay_controller(&scope, None, Vec::new());
    {
        let controller = Arc::get_mut(&mut controller).expect("controller is uniquely owned");
        controller.live.lock().expect("live lock").push(session.clone());
        controller
            .live_status
            .lock()
            .expect("live status lock")
            .insert(session_id.clone(), live_status(old_scope.id()));
    }
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session_id,
        Arc::clone(&log),
        true,
        None,
    );
    lock(&ui.state).upsert_session_with_focus(session.clone(), false);
    ui.bind_live_session_scope(&session_id, old_scope.id(), 0)
        .await
        .expect("old generation scope binds");
    let old_chunk_id = old_scope
        .event_bus()
        .publish(
            &topics::LLM_RESPONSE_CHUNK,
            &old_scope,
            "frontend_cli_test",
            None,
            LlmResponseChunkEvent {
                session_id: session_id.clone(),
                agent_id: AgentId::new("agent-old"),
                llm_call_id: None,
                turn_id: TurnId::new("turn-old"),
                delta: "old generation transcript".to_string(),
            },
        )
        .await
        .expect("old transcript event publishes");
    let old_chunk = ui
        .events
        .next()
        .await
        .expect("event stream remains open")
        .expect("old transcript event arrives");
    assert_eq!(old_chunk.id, old_chunk_id);
    ui.handle_enveloped_event(old_chunk)
        .await
        .expect("old transcript event handles");
    {
        let mut state = lock(&ui.state);
        state
            .active_turns
            .insert(session_id.clone(), TurnId::new("turn-old"));
        state.busy.insert(session_id.clone());
    }

    let mut recreated = session;
    recreated.title = Some("new generation".to_string());
    recreated.created_at_ms += 1;
    let closed_id = old_scope
        .event_bus()
        .publish(
            &topics::SESSION_CLOSED,
            &old_scope,
            "frontend_cli_test",
            None,
            SessionClosedEvent {
                session_id: session_id.clone(),
                reason: "old generation closed".to_string(),
                operation_id: None,
            },
        )
        .await
        .expect("old close queues");
    let deleted_id = scope
        .event_bus()
        .publish(
            &topics::SESSION_DELETED,
            &scope,
            "frontend_cli_test",
            None,
            SessionDeletedEvent {
                session_id: session_id.clone(),
                operation_id: None,
            },
        )
        .await
        .expect("old deletion queues");
    let created_id = new_scope
        .event_bus()
        .publish(
            &topics::SESSION_CREATED,
            &new_scope,
            "frontend_cli_test",
            None,
            SessionCreatedEvent {
                meta: recreated.clone(),
                scope_id: new_scope.id(),
                operation_id: None,
            },
        )
        .await
        .expect("new generation queues");

    let mut delivered_ids = Vec::with_capacity(3);
    for _ in 0..3 {
        let event = ui
            .events
            .next()
            .await
            .expect("event stream remains open")
            .expect("queued lifecycle event arrives");
        delivered_ids.push(event.id);
        ui.handle_enveloped_event(event)
            .await
            .expect("queued lifecycle event handles");
    }

    let state = lock(&ui.state);
    let current = state
        .sessions
        .iter()
        .find(|meta| meta.session_id == session_id)
        .expect("recreated generation remains known");
    assert_eq!(current.title.as_deref(), Some("new generation"));
    assert!(!state.active_turns.contains_key(&session_id));
    assert!(!state.busy.contains(&session_id));
    drop(state);
    let log = log.lock().expect("surface lock");
    assert_eq!(
        log.forgotten,
        vec![session_id.clone(), session_id.clone()]
    );
    assert!(!log.session_transcripts.contains_key(&session_id));
    assert_eq!(delivered_ids, vec![closed_id, deleted_id, created_id]);
}

#[tokio::test]
async fn late_prior_scope_metadata_cannot_replace_recreated_session_title() {
    let scope = Scope::new_root(ConfigDocument::new());
    let prior_scope = scope.fork();
    let new_scope = scope.fork();
    let prior_meta = meta("metadata-reused-session", Some("prior title"));
    let session_id = prior_meta.session_id.clone();
    let mut controller = replay_controller(&scope, None, Vec::new());
    {
        let controller = Arc::get_mut(&mut controller).expect("controller is uniquely owned");
        controller.live.lock().expect("live lock").push(prior_meta.clone());
        controller
            .live_status
            .lock()
            .expect("live status lock")
            .insert(session_id.clone(), live_status(prior_scope.id()));
    }
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        controller,
        &session_id,
        log,
        true,
        None,
    );
    lock(&ui.state).upsert_session_with_focus(prior_meta.clone(), false);
    ui.bind_live_session_scope(&session_id, prior_scope.id(), 0)
        .await
        .expect("prior generation scope binds");

    let mut recreated = prior_meta.clone();
    recreated.title = Some("new generation title".to_string());
    recreated.created_at_ms += 1;
    new_scope
        .event_bus()
        .publish(
            &topics::SESSION_CREATED,
            &new_scope,
            "frontend_cli_test",
            None,
            SessionCreatedEvent {
                meta: recreated,
                scope_id: new_scope.id(),
                operation_id: None,
            },
        )
        .await
        .expect("new generation publishes");
    let created = ui
        .events
        .next()
        .await
        .expect("event stream remains open")
        .expect("new generation event arrives");
    ui.handle_enveloped_event(created)
        .await
        .expect("new generation event handles");
    assert_eq!(
        lock(&ui.state)
            .sessions
            .iter()
            .find(|meta| meta.session_id == session_id)
            .and_then(|meta| meta.title.as_deref()),
        Some("new generation title")
    );

    let mut stale_meta = prior_meta;
    stale_meta.title = Some("late prior-scope title".to_string());
    prior_scope
        .event_bus()
        .publish(
            &topics::SESSION_METADATA_UPDATED,
            &prior_scope,
            "frontend_cli_test",
            None,
            SessionMetadataUpdatedEvent {
                meta: stale_meta,
                operation_id: None,
            },
        )
        .await
        .expect("late prior-scope metadata publishes");
    let metadata = ui
        .events
        .next()
        .await
        .expect("event stream remains open")
        .expect("late metadata event arrives");
    ui.handle_enveloped_event(metadata)
        .await
        .expect("late metadata event is processed");
    assert_eq!(
        lock(&ui.state)
            .sessions
            .iter()
            .find(|meta| meta.session_id == session_id)
            .and_then(|meta| meta.title.as_deref()),
        Some("new generation title")
    );
}

#[tokio::test]
async fn pending_local_delete_drains_full_reliable_deletion_queue() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let target = meta("pending-close-target", None);
    let first_filler = meta("stored-only-first-filler", None);
    let last_filler = meta("stored-only-last-filler", None);
    let queued_fillers = (0..RELIABLE_EVENT_CAPACITY)
        .map(|index| meta(&format!("stored-only-queued-filler-{index}"), None))
        .collect::<Vec<_>>();
    let mut harness = Harness::start_without_summary_demand(
        directory.path(),
        vec![target.clone()],
        vec![target.clone(), first_filler.clone(), last_filler.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    let store = harness
        .scope
        .require_service::<dyn SessionStore>()
        .expect("store service");
    for filler in &queued_fillers {
        store
            .create_session(filler.clone())
            .await
            .expect("stored-only queue filler is created");
    }
    {
        let mut state = lock(&harness.state);
        state.sessions = queued_fillers
            .iter()
            .cloned()
            .chain([
                target.clone(),
                first_filler.clone(),
                last_filler.clone(),
            ])
            .collect();
    }

    let last_loads_before = harness
        .controller
        .loaded
        .lock()
        .expect("loaded lock")
        .iter()
        .filter(|session_id| **session_id == last_filler.session_id)
        .count();
    let release_history = harness.gate_history(&last_filler.session_id.0);
    let switch_input = format!("/session sw {}", first_filler.session_id.0);
    harness.send(&switch_input);
    harness
        .next_view(|view| view.focused.as_ref() == Some(&first_filler.session_id))
        .await;

    let release_summary = harness.gate_metrics(&target.session_id.0);
    let summary_controller = Arc::clone(&harness.controller);
    let summary_target = target.session_id.clone();
    let summary_read = tokio::spawn(async move {
        summary_controller
            .load_turn_metrics_summary(&summary_target)
            .await
    });
    harness.wait_for_metric_reads(1).await;

    let close_waiting = harness.wait_for_close();
    let close_input = format!("/session rm {} confirm", target.session_id.0);
    harness.send(&close_input);
    tokio::time::timeout(WAIT, close_waiting)
        .await
        .expect("local delete reaches its lease wait")
        .expect("close wait signal arrives");
    store
        .delete_session(&first_filler.session_id)
        .await
        .expect("focused stored-only session is deleted");
    publish_session_deleted(&harness.scope, &first_filler.session_id).await;

    let handler_entered_history_gate = tokio::time::timeout(WAIT, async {
        loop {
            let loads = harness
                .controller
                .loaded
                .lock()
                .expect("loaded lock")
                .iter()
                .filter(|session_id| **session_id == last_filler.session_id)
                .count();
            if loads > last_loads_before {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .is_ok();
    if !handler_entered_history_gate {
        harness.abort().await;
        let _ = release_summary.send(Some(metric_summary(1, 0)));
        let _ = summary_read.await;
        panic!("stored-only deletion does not enter the gated survivor history load");
    }

    let mut filled_reliable_queue = true;
    for filler in &queued_fillers {
        store
            .delete_session(&filler.session_id)
            .await
            .expect("stored-only queue filler is deleted");
        if tokio::time::timeout(
            WAIT,
            publish_session_deleted(&harness.scope, &filler.session_id),
        )
        .await
        .is_err()
        {
            filled_reliable_queue = false;
            break;
        }
    }
    if !filled_reliable_queue {
        harness.abort().await;
        let _ = release_summary.send(Some(metric_summary(1, 0)));
        let _ = summary_read.await;
        panic!("stored-only deletion events do not fill the reliable queue");
    }

    release_summary
        .send(Some(metric_summary(1, 0)))
        .expect("held summary completes");
    summary_read
        .await
        .expect("summary lease reader joins")
        .expect("summary lease reader succeeds");
    assert!(!harness
        .log
        .lock()
        .expect("surface lock")
        .writes
        .iter()
        .any(|line| line.contains(local_operation_receipt("session deleted").as_str())));
    release_history
        .send(vec![DialogMessage::user("surviving history", 1)])
        .expect("history gate releases");

    if !harness
        .wait_for_logged_write(&local_operation_receipt("session deleted"))
        .await
    {
        harness.abort().await;
        panic!("local delete does not finish after reliable delivery resumes");
    }
    let target_removed = tokio::time::timeout(WAIT, async {
        loop {
            let removed = !lock(&harness.state)
                .sessions
                .iter()
                .any(|meta| meta.session_id == target.session_id);
            let forgotten = harness
                .log
                .lock()
                .expect("surface lock")
                .forgotten
                .contains(&target.session_id);
            if removed && forgotten {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .is_ok();
    if !target_removed {
        harness.abort().await;
        panic!("target is not removed by its deletion event");
    }
    harness.finish().await;
    assert!(handler_entered_history_gate);
    assert!(filled_reliable_queue);
}


#[tokio::test]
async fn tui_late_shared_alias_policy_gates_echo_and_preserves_history_bytes() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let history_file = directory.path().join("history");
    let session = meta("tui-history-policy-session", Some("active"));
    let registry = Arc::new(CommandRegistry::new());
    let mut harness = Harness::start(
        directory.path(),
        vec![session.clone()],
        vec![session.clone()],
        None,
        None,
        Some(Arc::clone(&registry)),
        None,
    )
    .await;
    harness.set_history_file(&history_file).await;

    let mut presentation_spec = crate::commands::completion_specs(None, true)
        .into_iter()
        .find(|spec| spec.name == "/exit")
        .expect("local exit grammar exists");
    presentation_spec.name = "/presentation".to_string();
    presentation_spec.aliases.clear();
    registry
        .register(Arc::new(PresentedCommand {
            spec: presentation_spec,
        }))
        .expect("presentation command registers");
    harness.send("/presentation");
    harness
        .wait_for_logged_write("shared-command-marker")
        .await;

    let mut spec = crate::commands::completion_specs(None, true)
        .into_iter()
        .find(|spec| spec.name == "/session")
        .expect("local session grammar exists");
    spec.aliases = vec!["/quiet".to_string(), "/q".to_string()];
    spec.input_policy = rcode_protocol::CommandInputPolicy {
        history: rcode_protocol::CommandHistory::Process,
        echo: false,
    };
    let calls = Arc::new(AtomicUsize::new(0));
    registry
        .register(Arc::new(QuietAliasCommand {
            spec,
            calls: Arc::clone(&calls),
        }))
        .expect("late shared command registers");

    let quiet_input = "/quiet sw quiet-target";
    let escaped_space_input = "/quiet show path\\ ";
    let malformed_multiline_input = "/quiet status\n";
    harness.send(quiet_input);
    let quiet_handled = tokio::time::timeout(WAIT, async {
        loop {
            if calls.load(Ordering::SeqCst) != 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .is_ok();
    assert!(quiet_handled);

    let mut submitted_events = harness
        .scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");
    let padded_prompt = "  ordinary prompt  ";
    harness.send(padded_prompt);
    let submitted = tokio::time::timeout(WAIT, submitted_events.recv())
        .await
        .expect("ordinary prompt is submitted")
        .expect("submitted channel remains open");
    assert_eq!(submitted.payload.input, "ordinary prompt");
    harness
        .scope
        .event_bus()
        .publish(
            &topics::SESSION_TURN_COMPLETED,
            &harness.scope,
            "frontend_cli_history_policy_test",
            None,
            rcode_protocol::TurnCompletedEvent {
                session_id: submitted.payload.session_id.clone(),
                agent_id: AgentId::new("agent-1"),
                turn_id: submitted.payload.turn_id.clone(),
                status: TurnCompletionStatus::Completed,
                final_content: None,
                error: None,
                total_usage: rcode_protocol::TokenUsage::default(),
                turn_metrics: None,
                operation_id: None,
            },
        )
        .await
        .expect("ordinary prompt completion publishes");
    tokio::time::timeout(WAIT, async {
        loop {
            if lock(&harness.state).active_turns.is_empty() {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("ordinary prompt completion is handled");
    harness.send(escaped_space_input);
    harness.send(malformed_multiline_input);

    harness.send("/q");
    let run_completed = matches!(
        tokio::time::timeout(WAIT, &mut harness.task).await,
        Ok(Ok(Ok(())))
    );
    if !run_completed {
        harness.task.abort();
        let _ = harness.task.await;
    }
    assert!(run_completed);

    let (history, persistent_history, echoes, presentation_outputs) = {
        let state = lock(&harness.state);
        let log = harness.log.lock().expect("surface lock");
        (
            state
                .history
                .entries()
                .iter()
                .map(|entry| entry.to_string())
                .collect::<Vec<_>>(),
            state
                .history
                .persistent_entries()
                .iter()
                .map(|entry| entry.to_string())
                .collect::<Vec<_>>(),
            log.echoed_submissions.clone(),
            log.presentation_outputs.clone(),
        )
    };
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(presentation_outputs.iter().any(|(content, presented)| {
        content == "shared-command-marker" && *presented
    }));
    assert!(history.iter().any(|entry| entry == quiet_input));
    assert!(history.iter().any(|entry| entry == escaped_space_input));
    assert!(history
        .iter()
        .any(|entry| entry == malformed_multiline_input));
    assert!(history.iter().any(|entry| entry == "ordinary prompt"));
    assert!(!history.iter().any(|entry| entry == padded_prompt));
    assert!(persistent_history
        .iter()
        .any(|entry| entry == "ordinary prompt"));
    assert!(!persistent_history.iter().any(|entry| entry == quiet_input));
    assert!(!persistent_history
        .iter()
        .any(|entry| entry == escaped_space_input));
    assert!(!persistent_history
        .iter()
        .any(|entry| entry == malformed_multiline_input));
    assert!(echoes.iter().any(|entry| entry.trim() == "ordinary prompt"));
    assert!(!echoes.iter().any(|entry| entry == quiet_input));
    assert!(!echoes.iter().any(|entry| entry == escaped_space_input));
    assert!(!echoes
        .iter()
        .any(|entry| entry == malformed_multiline_input));
    lock(&harness.state)
        .history
        .save(&history_file)
        .expect("persistent history saves");
    let saved_history = std::fs::read_to_string(&history_file).expect("history file is readable");
    assert!(saved_history.contains("ordinary prompt\n"));
    assert!(!saved_history.contains(escaped_space_input));
    assert!(!saved_history.contains(malformed_multiline_input));
    let descriptors = crate::commands::completion_specs(Some(&registry), true);
    let loaded_history = crate::history::History::load(&history_file, &descriptors)
        .expect("history file loads");
    assert!(loaded_history
        .entries()
        .iter()
        .any(|entry| entry.as_ref() == "ordinary prompt"));
    assert!(!loaded_history
        .entries()
        .iter()
        .any(|entry| entry.as_ref() == quiet_input));
    assert!(!loaded_history
        .entries()
        .iter()
        .any(|entry| entry.as_ref() == escaped_space_input));
    assert!(!loaded_history
        .entries()
        .iter()
        .any(|entry| entry.as_ref() == malformed_multiline_input));
}


const PRIVATE_HISTORY_SOURCE: &str = "vault.private_fields";
const OTHER_HISTORY_SOURCE: &str = "other.private_fields";

struct GenericHistoryInputCaller {
    spec: CommandSpec,
    source_key: &'static str,
    private_field: &'static str,
    metadata_available: Arc<AtomicBool>,
    source_refreshes: Arc<AtomicUsize>,
    calls: Arc<AtomicUsize>,
}

impl GenericHistoryInputCaller {
    fn new(
        name: &str,
        source_key: &'static str,
        private_field: &'static str,
        metadata_available: Arc<AtomicBool>,
        source_refreshes: Arc<AtomicUsize>,
        calls: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            spec: CommandSpec {
                name: name.to_string(),
                aliases: Vec::new(),
                summary: "store a value".to_string(),
                grammar: rcode_protocol::CommandGrammar {
                    alternatives: vec![rcode_protocol::CommandAlternative {
                        arguments: vec![
                            rcode_protocol::CommandArgSpec {
                                name: "action".to_string(),
                                syntax_label: None,
                                kind: rcode_protocol::CommandArgKind::Literal {
                                    value: "set".to_string(),
                                    description: "store a value".to_string(),
                                },
                                cardinality: rcode_protocol::CommandArgCardinality::Required,
                                candidate_source: None,
                                raw_syntax: None,
                            },
                            rcode_protocol::CommandArgSpec {
                                name: "field".to_string(),
                                syntax_label: None,
                                kind: rcode_protocol::CommandArgKind::Token,
                                cardinality: rcode_protocol::CommandArgCardinality::Required,
                                candidate_source: Some(
                                    rcode_protocol::CommandCandidateSource::Context {
                                        key: source_key.to_string(),
                                    },
                                ),
                                raw_syntax: None,
                            },
                            rcode_protocol::CommandArgSpec {
                                name: "value".to_string(),
                                syntax_label: None,
                                kind: rcode_protocol::CommandArgKind::RawRemainder,
                                cardinality: rcode_protocol::CommandArgCardinality::Required,
                                candidate_source: None,
                                raw_syntax: None,
                            },
                        ],
                        options: Vec::new(),
                        input_policy: None,
                    }],
                },
                input_policy: rcode_protocol::CommandInputPolicy {
                    history: rcode_protocol::CommandHistory::Persistent,
                    echo: false,
                },
            },
            source_key,
            metadata_available,
            private_field,
            source_refreshes,
            calls,
        }
    }

    fn sources(&self) -> Vec<rcode_protocol::CommandInputSource> {
        if !self.metadata_available.load(Ordering::SeqCst) {
            return Vec::new();
        }
        vec![rcode_protocol::CommandInputSource {
            key: self.source_key,
            candidates: vec![rcode_protocol::SegmentedCandidate {
                value: self.private_field.to_string(),
                boundaries: Vec::new(),
                label: self.private_field.to_string(),
                description: "private field".to_string(),
            }],
            list_separator: None,
        }]
    }
}

#[async_trait]
impl rcode_protocol::CallerCommand for GenericHistoryInputCaller {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn checkpoint_sources(&self, _scope: &Scope) -> Vec<rcode_protocol::CommandInputSource> {
        self.sources()
    }

    async fn input_sources(&self, _scope: &Scope) -> Vec<rcode_protocol::CommandInputSource> {
        self.source_refreshes.fetch_add(1, Ordering::SeqCst);
        self.sources()
    }

    fn refine_history(
        &self,
        input: &str,
        sources: &[rcode_protocol::CommandInputSource],
        eligibility: rcode_protocol::CommandHistory,
    ) -> rcode_protocol::CommandHistory {
        let Ok(invocation) =
            rcode_protocol::parse_command(input, std::slice::from_ref(&self.spec))
        else {
            return eligibility;
        };
        let field = invocation
            .arguments
            .iter()
            .find(|argument| argument.name == "field")
            .map(|argument| argument.value.as_str());
        if eligibility == rcode_protocol::CommandHistory::None {
            return eligibility;
        }
        let Some(source) = sources.iter().find(|source| source.key == self.source_key) else {
            return rcode_protocol::CommandHistory::Process;
        };
        let private_field = source.candidates.iter().any(|candidate| {
            Some(candidate.value.as_str()) == field && candidate.value == self.private_field
        });
        if eligibility == rcode_protocol::CommandHistory::Persistent && private_field {
            rcode_protocol::CommandHistory::Process
        } else {
            eligibility
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _caller: &mut rcode_protocol::CommandCaller,
        _operation: Option<rcode_protocol::OperationContext>,
        _context: &rcode_protocol::CommandContext,
        _invocation: &CommandInvocation,
    ) -> rcode_core::CoreResult<rcode_protocol::CallerCommandResult> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(rcode_protocol::CallerCommandResult {
            operation_id: None,
            output: CommandOutput {
                content: "generic history caller handled".to_string(),
                is_error: false,
                extra: Default::default(),
                presentation: None,
            },
        })
    }
}

struct GenericConfirmationToken;

struct GenericConfirmationCommand {
    spec: CommandSpec,
    confirmations: Arc<Mutex<Vec<bool>>>,
    confirmation_calls: Option<Arc<AtomicUsize>>,
}

fn generic_confirmation_spec() -> CommandSpec {
    CommandSpec {
        name: "/approve".to_string(),
        aliases: Vec::new(),
        summary: "preview or confirm a generic operation".to_string(),
        grammar: rcode_protocol::CommandGrammar {
            alternatives: vec![
                rcode_protocol::CommandAlternative {
                    arguments: Vec::new(),
                    options: Vec::new(),
                    input_policy: None,
                },
                rcode_protocol::CommandAlternative {
                    arguments: vec![rcode_protocol::CommandArgSpec {
                        name: "confirm".to_string(),
                        syntax_label: None,
                        kind: rcode_protocol::CommandArgKind::Choice {
                            values: vec![rcode_protocol::CommandChoice {
                                value: "confirm".to_string(),
                                description: "confirm the preview".to_string(),
                            }],
                        },
                        cardinality: rcode_protocol::CommandArgCardinality::Required,
                        candidate_source: None,
                        raw_syntax: None,
                    }],
                    options: Vec::new(),
                    input_policy: None,
                },
            ],
        },
        input_policy: Default::default(),
    }
}

#[async_trait]
impl rcode_protocol::CallerCommand for GenericConfirmationCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn confirmation(
        &self,
        invocation: &CommandInvocation,
    ) -> rcode_protocol::CommandConfirmation {
        if let Some(calls) = &self.confirmation_calls {
            calls.fetch_add(1, Ordering::SeqCst);
        }
        if invocation
            .arguments
            .iter()
            .any(|argument| argument.name == "confirm")
        {
            rcode_protocol::CommandConfirmation::Confirm
        } else {
            rcode_protocol::CommandConfirmation::Preview
        }
    }

    async fn execute(
        &self,
        _scope: &rcode_core::Scope,
        caller: &mut rcode_protocol::CommandCaller,
        _operation: Option<rcode_protocol::OperationContext>,
        _context: &rcode_protocol::CommandContext,
        invocation: &CommandInvocation,
    ) -> rcode_core::CoreResult<rcode_protocol::CallerCommandResult> {
        let confirming = invocation
            .arguments
            .iter()
            .any(|argument| argument.name == "confirm");
        let accepted = if confirming {
            caller
                .take_confirmation::<GenericConfirmationToken>()
                .is_some()
        } else {
            caller.set_confirmation(GenericConfirmationToken);
            false
        };
        self.confirmations
            .lock()
            .expect("confirmation observations lock")
            .push(accepted);
        let text = if confirming && accepted {
            "confirmed"
        } else if confirming {
            "confirmation missing"
        } else {
            "preview"
        };
        Ok(rcode_protocol::CallerCommandResult {
            operation_id: None,
            output: CommandOutput::presented(
                rcode_protocol::Presentation::message(text),
                confirming && !accepted,
            ),
        })
    }
}

fn generic_confirmation_ui(
    scope: &rcode_core::Scope,
    log: Arc<Mutex<SurfaceLog>>,
) -> Ui {
    let (_input_sender, input) = mpsc::unbounded_channel();
    let (views, _views_rx) = mpsc::unbounded_channel();
    let events = EventStreams::subscribe(scope).expect("event subscriptions");
    Ui::new(
        scope.clone(),
        Arc::new(Mutex::new(CliState::default())),
        Arc::new(DrainControl::new()),
        Box::new(TestSurface {
            input,
            views,
            log,
            prompt_explicit: false,
            status_bar: false,
            retained_replay_record_ids: None,
        }),
        events,
        Arc::new(ConfigResolutionContext::new(None)),
    )
}

#[tokio::test]
async fn caller_confirmation_is_bound_to_command_origin_and_displayed_generation() {
    let scope = Scope::new_root(ConfigDocument::new());
    let confirmations = Arc::new(Mutex::new(Vec::new()));
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register_caller(Arc::new(GenericConfirmationCommand {
            spec: generic_confirmation_spec(),
            confirmations: Arc::clone(&confirmations),
            confirmation_calls: None,
        }))
        .expect("generic caller command registers");
    let mut other_spec = generic_confirmation_spec();
    other_spec.name = "/other-approve".to_string();
    registry
        .register_caller(Arc::new(GenericConfirmationCommand {
            spec: other_spec,
            confirmations: Arc::clone(&confirmations),
            confirmation_calls: None,
        }))
        .expect("second generic caller command registers");
    scope
        .register_service::<CommandRegistry>(Arc::clone(&registry))
        .expect("command registry registers");

    let first_log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut first = generic_confirmation_ui(&scope, Arc::clone(&first_log));
    first.refresh_command_view().expect("command view refreshes");
    first.handle_input(InputEvent::Line("/approve".to_string()))
        .await
        .expect("first preview is delivered");
    let first_generation = first
        .pending_confirmation
        .as_ref()
        .expect("first preview is armed after delivery")
        .generation;

    first.handle_input(InputEvent::Line("/approve".to_string()))
        .await
        .expect("replacement preview is delivered");
    let current_generation = first
        .pending_confirmation
        .as_ref()
        .expect("replacement preview is armed")
        .generation;
    assert_ne!(first_generation, current_generation);

    let mut independent = generic_confirmation_ui(
        &scope,
        Arc::new(Mutex::new(SurfaceLog::default())),
    );
    independent
        .refresh_command_view()
        .expect("independent command view refreshes");
    independent
        .handle_input(InputEvent::SubmittedLine {
            line: "/approve confirm".to_string(),
            preview_generation: Some(current_generation),
        })
        .await
        .expect("another caller cannot claim the preview");
    first.handle_input(InputEvent::SubmittedLine {
        line: "/other-approve confirm".to_string(),
        preview_generation: Some(current_generation),
    })
    .await
    .expect("another command cannot claim the preview");
    first.handle_input(InputEvent::SubmittedLine {
        line: "/approve confirm".to_string(),
        preview_generation: Some(first_generation),
    })
    .await
    .expect("an older preview generation is rejected");
    assert_eq!(
        *confirmations.lock().expect("confirmation observations lock"),
        vec![false, false]
    );
    assert_eq!(
        first
            .pending_confirmation
            .as_ref()
            .map(|pending| pending.generation),
        Some(current_generation)
    );

    first.handle_input(InputEvent::SubmittedLine {
        line: "/approve confirm".to_string(),
        preview_generation: Some(current_generation),
    })
    .await
    .expect("the exact displayed preview is accepted once");
    first.handle_input(InputEvent::SubmittedLine {
        line: "/approve confirm".to_string(),
        preview_generation: Some(current_generation),
    })
    .await
    .expect("the confirmation cannot be replayed");
    assert!(first.pending_confirmation.is_none());
    assert_eq!(
        *confirmations.lock().expect("confirmation observations lock"),
        vec![false, false, true]
    );
    let timeline = first_log
        .lock()
        .expect("surface lock")
        .timeline
        .clone();
    for generation in [first_generation, current_generation] {
        let marker = format!("input-preview:Some({generation})");
        let index = timeline
            .iter()
            .position(|entry| entry == &marker)
            .expect("preview generation follows display");
        assert_eq!(
            timeline.get(index - 1).map(String::as_str),
            Some("presentation:local")
        );
    }
}

// CLI-API-06: reload reacquires the active cursor's sources without retaining stale IDs.
#[tokio::test]
async fn config_reload_refreshes_unchanged_completion_draft() {
    let scope = Scope::new_root(ConfigDocument::new());
    let registry = Arc::new(CommandRegistry::new());
    scope.register_service::<CommandRegistry>(Arc::clone(&registry)).unwrap();
    let available = Arc::new(AtomicBool::new(true));
    let refreshes = Arc::new(AtomicUsize::new(0));
    registry.register_caller(Arc::new(GenericHistoryInputCaller::new(
        "/vault",
        PRIVATE_HISTORY_SOURCE,
        "private",
        Arc::clone(&available),
        Arc::clone(&refreshes),
        Arc::new(AtomicUsize::new(0)),
    ))).unwrap();
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let draft = "/vault set pri trailing";
    let cursor = "/vault set pri".len();
    log.lock().unwrap().completion_draft = Some((draft.to_string(), cursor));
    let mut ui = generic_confirmation_ui(&scope, Arc::clone(&log));
    ui.handle_input(InputEvent::InputChanged { input: draft.to_string(), cursor }).await.unwrap();
    assert_eq!(ui.command_inputs.completion_sources(draft).len(), 1);

    available.store(false, Ordering::SeqCst);
    ui.handle_event(BusEvent::ConfigReloaded).await.unwrap();
    assert_eq!(refreshes.load(Ordering::SeqCst), 2);
    assert_eq!(ui.command_inputs_key, Some((draft.to_string(), cursor)));
    assert!(ui.command_inputs.completion_sources(draft).is_empty());

    available.store(true, Ordering::SeqCst);
    ui.handle_event(BusEvent::ConfigReloaded).await.unwrap();
    assert_eq!(refreshes.load(Ordering::SeqCst), 3);
    assert_eq!(ui.command_inputs.completion_sources(draft).len(), 1);
}

#[tokio::test]
async fn late_registered_caller_refreshes_only_its_inputs_and_history() {
    let scope = Scope::new_root(ConfigDocument::new());
    let registry = Arc::new(CommandRegistry::new());
    scope
        .register_service::<CommandRegistry>(Arc::clone(&registry))
        .expect("command registry registers");
    let vault_refreshes = Arc::new(AtomicUsize::new(0));
    let vault_calls = Arc::new(AtomicUsize::new(0));
    let vault_metadata_available = Arc::new(AtomicBool::new(true));
    let other_refreshes = Arc::new(AtomicUsize::new(0));
    let other_calls = Arc::new(AtomicUsize::new(0));
    let other_metadata_available = Arc::new(AtomicBool::new(true));
    registry
        .register_caller(Arc::new(GenericHistoryInputCaller::new(
            "/other",
            OTHER_HISTORY_SOURCE,
            "other-private",
            Arc::clone(&other_metadata_available),
            Arc::clone(&other_refreshes),
            Arc::clone(&other_calls),
        )))
        .expect("unrelated caller registers before frontend startup");

    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = generic_confirmation_ui(&scope, Arc::clone(&log));
    ui.refresh_command_view().expect("initial command view refreshes");
    assert!(!ui.command_view.is_registered_spelling("/vault"));
    assert!(ui.command_view.is_registered_caller_spelling("/other"));
    assert_eq!(other_refreshes.load(Ordering::SeqCst), 0);

    registry
        .register_caller(Arc::new(GenericHistoryInputCaller::new(
            "/vault",
            PRIVATE_HISTORY_SOURCE,
            "private",
            Arc::clone(&vault_metadata_available),
            Arc::clone(&vault_refreshes),
            Arc::clone(&vault_calls),
        )))
        .expect("late vault caller registers");
    assert_eq!(vault_refreshes.load(Ordering::SeqCst), 0);
    assert_eq!(other_refreshes.load(Ordering::SeqCst), 0);

    ui.handle_input(InputEvent::InputChanged { input: "/vault set ".to_string(), cursor: "/vault set ".len() })
        .await
        .expect("selected completion sources refresh");
    assert!(ui.command_view.is_registered_caller_spelling("/vault"));
    assert_eq!(vault_refreshes.load(Ordering::SeqCst), 1);
    assert_eq!(other_refreshes.load(Ordering::SeqCst), 0);
    let sources = ui.command_inputs.completion_sources("/vault set ");
    assert_eq!(sources.len(), 1);
    assert_eq!(sources[0].key, PRIVATE_HISTORY_SOURCE);
    assert_eq!(sources[0].candidates[0].value, "private");
    drop(sources);
    ui.sync().expect("selected completion sources reach the surface");
    #[cfg(feature = "tui")]
    assert_eq!(
        log.lock()
            .expect("surface lock")
            .completion_source_keys
            .last()
            .cloned()
            .expect("completion source projection is recorded"),
        vec![PRIVATE_HISTORY_SOURCE.to_string()]
    );
    assert!(lock(&ui.state).history.entries().is_empty());
    let surface_log = log.lock().expect("surface lock");
    assert!(surface_log.echoed_submissions.is_empty());
    assert!(surface_log.writes.is_empty());
    drop(surface_log);

    vault_metadata_available.store(false, Ordering::SeqCst);
    lock(&ui.state).history_path = Some(PathBuf::from("history"));
    ui.handle_input(InputEvent::SubmittedLine {
        line: "/vault set private confidential".to_string(),
        preview_generation: None,
    })
    .await
    .expect("late caller submission is refined");

    assert_eq!(vault_refreshes.load(Ordering::SeqCst), 2);
    assert_eq!(other_refreshes.load(Ordering::SeqCst), 0);
    assert_eq!(vault_calls.load(Ordering::SeqCst), 1);
    assert_eq!(other_calls.load(Ordering::SeqCst), 0);
    let state = lock(&ui.state);
    assert!(state
        .history
        .entries()
        .iter()
        .any(|entry| entry.as_ref() == "/vault set private confidential"));
    assert!(!state
        .history
        .persistent_entries()
        .iter()
        .any(|entry| entry.as_ref() == "/vault set private confidential"));
}

#[tokio::test]
async fn malformed_ambiguous_and_unarmed_caller_rejections_are_private() {
    let scope = Scope::new_root(ConfigDocument::new());
    let confirmations = Arc::new(Mutex::new(Vec::new()));
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register_caller(Arc::new(GenericConfirmationCommand {
            spec: generic_confirmation_spec(),
            confirmations: Arc::clone(&confirmations),
            confirmation_calls: None,
        }))
        .expect("generic caller command registers");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("command registry registers");
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = generic_confirmation_ui(&scope, Arc::clone(&log));

    for line in [
        "/approve private-value",
        "/approve \"private-value",
        "/approve confirm",
    ] {
        ui.handle_input(InputEvent::Line(line.to_string()))
            .await
            .expect("caller rejection is handled");
    }

    let log = log.lock().expect("surface lock");
    assert_eq!(
        log.timeline
            .iter()
            .filter(|entry| entry.as_str() == "presentation:local")
            .count(),
        3
    );
    assert!(log.timeline.iter().all(|entry| !entry.starts_with("write:")));
    assert!(!log.writes.iter().any(|entry| entry.contains("private-value")));
    assert!(confirmations
        .lock()
        .expect("confirmation observations lock")
        .is_empty());
}

#[tokio::test]
async fn retry_rejections_are_private_and_do_not_echo() {
    let scope = Scope::new_root(ConfigDocument::new());
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = generic_confirmation_ui(&scope, Arc::clone(&log));
    ui.refresh_command_view().expect("command view refreshes");
    let mut displayed = scope
        .event_bus()
        .subscribe(&topics::FRONTEND_OUTPUT_DISPLAY, ScopeFilter::All)
        .expect("display topic subscribes");

    ui.handle_input(InputEvent::Line("/retry".to_string()))
        .await
        .expect("no-focus rejection is handled");
    ui.handle_input(InputEvent::Line("/retry extra".to_string()))
        .await
        .expect("malformed rejection is handled");

    let log = log.lock().expect("surface lock");
    assert!(
        log.echoed_submissions.is_empty(),
        "/retry must not echo: {:?}",
        log.echoed_submissions
    );
    assert!(
        log.presentation_targets.is_empty(),
        "/retry rejections must not open a popup: {:?}",
        log.presentation_targets
    );
    assert!(
        log.presentations.is_empty(),
        "/retry rejections must not use a private presentation: {:?}",
        log.presentations
    );
    assert!(
        log.timeline.iter().all(|entry| !entry.starts_with("presentation:")),
        "rejections must not present a popup: {:?}",
        log.timeline
    );
    assert!(
        log.session_transcripts.is_empty(),
        "no-focus rejections must not attach to a session: {:?}",
        log.session_transcripts
    );
    assert_eq!(log.session_notices.len(), 2, "{:?}", log.session_notices);
    for notice in &log.session_notices {
        assert_eq!(notice.session_id, None, "no-focus feedback has no session");
        assert_eq!(notice.kind, OutputKind::Error);
        assert_eq!(notice.origin, SessionNoticeOrigin::TurnFailed);
        assert!(!notice.stream_chunk);
    }
    assert!(
        log.session_notices[0].content.contains("no focused session"),
        "{:?}",
        log.session_notices
    );
    assert!(
        log.session_notices[1].content.contains("/retry"),
        "{:?}",
        log.session_notices
    );
    drop(log);
    let published = tokio::select! {
        biased;
        event = displayed.recv() => Some(event),
        _ = tokio::task::yield_now() => None,
    };
    assert!(
        published.is_none(),
        "/retry rejections must not publish output: {published:?}"
    );
}

#[tokio::test]
async fn retry_rejection_stays_with_the_initiating_session_after_focus_switch() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let b = meta("session-b", None);
    let mut harness = Harness::start(
        directory.path(),
        vec![a.clone(), b.clone()],
        vec![a.clone(), b.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    assert_eq!(harness.initial.focused, Some(a.session_id.clone()));
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    *harness
        .controller
        .retry_gate
        .lock()
        .expect("retry gate lock") = Some((Arc::clone(&entered), Arc::clone(&release)));
    *harness
        .controller
        .retry_failure
        .lock()
        .expect("retry failure lock") =
        Some("agent retry rejected: unsafe phase".to_string());
    let mut submitted = harness
        .scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");
    let mut completed = harness
        .scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)
        .expect("completed topic subscribes");

    harness.send("/retry");
    tokio::time::timeout(WAIT, entered.notified())
        .await
        .expect("retry reaches the controller gate");
    assert_eq!(
        harness
            .controller
            .retried_sessions
            .lock()
            .expect("retried sessions lock")
            .as_slice(),
        &[a.session_id.clone()]
    );

    harness.send("/session sw session-b");
    let view = harness
        .next_view(|view| view.focused.as_ref() == Some(&b.session_id))
        .await;
    assert_eq!(view.focused, Some(b.session_id.clone()));
    let mut displayed = harness
        .scope
        .event_bus()
        .subscribe(&topics::FRONTEND_OUTPUT_DISPLAY, ScopeFilter::All)
        .expect("display topic subscribes");

    release.notify_one();
    let log_handle = Arc::clone(&harness.log);
    tokio::time::timeout(WAIT, async {
        loop {
            if !log_handle
                .lock()
                .expect("surface lock")
                .session_notices
                .is_empty()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("retry rejection settles as a session notice");

    let log = harness.log.lock().expect("surface lock");
    assert!(
        log.presentation_targets.is_empty(),
        "async retry rejection must not popup: {:?}",
        log.presentation_targets
    );
    assert!(
        log.presentations.is_empty(),
        "async retry rejection must not present: {:?}",
        log.presentations
    );
    assert_eq!(
        log.echoed_submissions,
        vec!["/session sw session-b".to_string()],
        "only the focus switch command echoes; /retry must not echo: {:?}",
        log.echoed_submissions
    );
    assert_eq!(log.session_notices.len(), 1, "{:?}", log.session_notices);
    let notice = &log.session_notices[0];
    assert_eq!(notice.session_id, Some(a.session_id.clone()));
    assert_eq!(notice.kind, OutputKind::Error);
    assert_eq!(notice.origin, SessionNoticeOrigin::TurnFailed);
    assert!(!notice.stream_chunk);
    assert!(
        notice
            .content
            .contains("failed to retry turn: agent retry rejected: unsafe phase"),
        "{:?}",
        notice.content
    );
    assert!(log
        .session_transcripts
        .get(&a.session_id)
        .is_some_and(|lines| lines.iter().any(|line| line.contains("unsafe phase"))));
    assert!(!log.session_transcripts.contains_key(&b.session_id));
    assert_eq!(lock(&harness.state).focused, Some(b.session_id.clone()));
    drop(log);
    let published = tokio::select! {
        biased;
        event = displayed.recv() => Some(event),
        _ = tokio::task::yield_now() => None,
    };
    assert!(
        published.is_none(),
        "async retry rejection must not publish output: {published:?}"
    );
    let unexpected_submission = tokio::select! {
        biased;
        event = submitted.recv() => Some(event),
        _ = tokio::task::yield_now() => None,
    };
    assert!(
        unexpected_submission.is_none(),
        "/retry must not submit a prompt"
    );
    let unexpected_completion = tokio::select! {
        biased;
        event = completed.recv() => Some(event),
        _ = tokio::task::yield_now() => None,
    };
    assert!(
        unexpected_completion.is_none(),
        "/retry must not fabricate a turn"
    );
    harness.finish().await;
}

#[tokio::test]
async fn focused_retry_surplus_argument_rejection_uses_the_focused_session_notice() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let a = meta("session-a", None);
    let harness = Harness::start(
        directory.path(),
        vec![a.clone()],
        vec![a.clone()],
        None,
        None,
        None,
        None,
    )
    .await;
    assert_eq!(harness.initial.focused, Some(a.session_id.clone()));
    harness.send("/retry extra");
    let log_handle = Arc::clone(&harness.log);
    tokio::time::timeout(WAIT, async {
        loop {
            if !log_handle
                .lock()
                .expect("surface lock")
                .session_notices
                .is_empty()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("surplus argument rejection settles as a session notice");
    assert!(
        harness
            .controller
            .retried_sessions
            .lock()
            .expect("retried sessions lock")
            .is_empty(),
        "rejected syntax must not dispatch a retry"
    );
    let log = harness.log.lock().expect("surface lock");
    assert!(
        log.presentation_targets.is_empty(),
        "surplus arguments must not popup: {:?}",
        log.presentation_targets
    );
    assert!(
        log.echoed_submissions.is_empty(),
        "/retry must not echo: {:?}",
        log.echoed_submissions
    );
    assert_eq!(log.session_notices.len(), 1, "{:?}", log.session_notices);
    let notice = &log.session_notices[0];
    assert_eq!(notice.session_id, Some(a.session_id.clone()));
    assert_eq!(notice.kind, OutputKind::Error);
    assert_eq!(notice.origin, SessionNoticeOrigin::TurnFailed);
    assert!(!notice.stream_chunk);
    assert!(notice.content.contains("/retry"), "{:?}", notice.content);
    assert!(log
        .session_transcripts
        .get(&a.session_id)
        .is_some_and(|lines| lines.iter().any(|line| line.contains("/retry"))));
    drop(log);
    harness.finish().await;
}

#[tokio::test]
async fn local_quit_alias_does_not_route_to_a_shadowed_caller() {
    let scope = Scope::new_root(ConfigDocument::new());
    let confirmations = Arc::new(Mutex::new(Vec::new()));
    let confirmation_calls = Arc::new(AtomicUsize::new(0));
    let registry = Arc::new(CommandRegistry::new());
    let mut spec = generic_confirmation_spec();
    spec.aliases.push("/q".to_string());
    registry
        .register_caller(Arc::new(GenericConfirmationCommand {
            spec,
            confirmations: Arc::clone(&confirmations),
            confirmation_calls: Some(Arc::clone(&confirmation_calls)),
        }))
        .expect("caller with shadowed alias registers");
    scope
        .register_service::<CommandRegistry>(registry)
        .expect("command registry registers");
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = generic_confirmation_ui(&scope, Arc::clone(&log));
    ui.refresh_command_view().expect("command view refreshes");
    assert!(ui.command_view.is_local_spelling("/q"));
    assert!(!ui.command_view.is_registered_caller_spelling("/q"));
    lock(&ui.state).history_path = Some(PathBuf::from("history"));
    ui.handle_input(InputEvent::Line(
        "/q set private confidential".to_string(),
    ))
    .await
    .expect("shadowed caller arguments use local command parsing");
    let state = lock(&ui.state);
    let malformed = "/q set private confidential";
    assert_eq!(
        state
            .history
            .entries()
            .iter()
            .map(|entry| entry.as_ref())
            .collect::<Vec<_>>(),
        vec![malformed],
        "recognized malformed /q follows the effective local Persistent policy in recall"
    );
    assert_eq!(
        state
            .history
            .persistent_entries()
            .iter()
            .map(|entry| entry.as_ref())
            .collect::<Vec<_>>(),
        vec![malformed],
        "recognized malformed /q follows the effective local Persistent policy in durable history"
    );
    drop(state);
    assert!(!log
        .lock()
        .expect("surface lock")
        .writes
        .iter()
        .any(|entry| entry.contains("confidential")));

    let outcome = ui
        .handle_input(InputEvent::Line("/q".to_string()))
        .await
        .expect("local quit alias is dispatched");
    assert!(matches!(outcome, LineOutcome::Exit));
    assert!(confirmations
        .lock()
        .expect("confirmation observations lock")
        .is_empty());
    assert_eq!(confirmation_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn missing_root_registry_keeps_fallback_command_completion() {
    let scope = Scope::new_root(ConfigDocument::new());
    let state = Arc::new(Mutex::new(CliState::default()));
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let (_input, input) = mpsc::unbounded_channel();
    let (views, _views_rx) = mpsc::unbounded_channel();
    let events = EventStreams::subscribe(&scope).expect("event subscriptions");
    let mut ui = Ui::new(
        scope.clone(),
        state,
        Arc::new(DrainControl::new()),
        Box::new(TestSurface {
            input,
            views,
            log,
            prompt_explicit: false,
            status_bar: false,
            retained_replay_record_ids: None,
        }),
        events,
        Arc::new(ConfigResolutionContext::new(None)),
    );

    ui.refresh_command_view().expect("fallback command view builds");
    for fallback in ["/new", "/session", "/model"] {
        assert!(
            ui.command_view.specs().iter().any(|spec| spec.name == fallback),
            "fallback descriptor missing for {fallback}"
        );
    }
    assert!(!ui.command_view.specs().iter().any(|spec| spec.name == "/reload"));
    assert!(!ui.command_view.specs().iter().any(|spec| spec.name == "/config"));
    assert!(parse("/config status", ui.command_view.specs()).is_err());
    assert!(!ui.command_view.is_registered_spelling("/config"));
    assert!(!ui.command_view.is_registered_spelling("/new"));
}

#[tokio::test]
async fn frontend_presentations_require_the_exact_live_session_scope() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session_scope = scope.fork();
    let nested_scope = session_scope.fork();
    let session_id = SessionId::new("targeted-session");
    let session_meta = meta("targeted-session", None);
    let controller = replay_controller(&scope, None, Vec::new());
    controller
        .live
        .lock()
        .expect("live sessions lock")
        .push(session_meta.clone());
    controller
        .live_status
        .lock()
        .expect("live status lock")
        .insert(session_id.clone(), live_status(session_scope.id()));
    let service: Arc<dyn SessionController> = controller;
    scope
        .register_service::<dyn SessionController>(service)
        .expect("controller registers");

    let state = Arc::new(Mutex::new(CliState::default()));
    {
        let mut state = lock(&state);
        state.sessions.push(session_meta);
        state.focused = Some(session_id.clone());
    }
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let (_input, input) = mpsc::unbounded_channel();
    let (views, _views_rx) = mpsc::unbounded_channel();
    let events = EventStreams::subscribe(&scope).expect("event subscriptions");
    let mut ui = Ui::new(
        scope.clone(),
        state,
        Arc::new(DrainControl::new()),
        Box::new(TestSurface {
            input,
            views,
            log: Arc::clone(&log),
            prompt_explicit: false,
            status_bar: false,
            retained_replay_record_ids: None,
        }),
        events,
        Arc::new(ConfigResolutionContext::new(None)),
    );

    for origin in [&scope, &nested_scope, &session_scope] {
        origin
            .event_bus()
            .publish(
                &topics::FRONTEND_PRESENTATION,
                origin,
                "presentation-test",
                None,
                FrontendPresentationEvent {
                    session_id: session_id.clone(),
                    presentation: Presentation::message("session-scoped message"),
                },
            )
            .await
            .expect("presentation publishes");
        let event = ui
            .events
            .next()
            .await
            .expect("event stream is open")
            .expect("presentation is delivered");
        ui.handle_enveloped_event(event)
            .await
            .expect("presentation handling succeeds");
    }

    let presentations = log
        .lock()
        .expect("surface log lock")
        .presentations
        .clone();
    assert_eq!(presentations, vec![(Some(session_id), true)]);
}

#[tokio::test]
async fn empty_session_listings_use_popup_presentations() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let harness = Harness::start(
        directory.path(),
        Vec::new(),
        Vec::new(),
        None,
        None,
        None,
        None,
    )
    .await;
    let log = Arc::clone(&harness.log);

    harness.send("/session ls all");
    harness.send("/session ls");
    harness.finish().await;

    assert_eq!(
        log.lock().expect("surface lock").presentation_targets,
        vec![PresentationTarget::Popup, PresentationTarget::Popup]
    );
}

#[tokio::test]
async fn session_listings_show_full_ids_on_tui_surface() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let stored = meta("session-full-id-123456789", Some("visible title"));
    let session_id = stored.session_id.0.clone();
    let harness = Harness::start(
        directory.path(),
        Vec::new(),
        vec![stored],
        None,
        None,
        None,
        None,
    )
    .await;

    let log = Arc::clone(&harness.log);

    harness.send("/session ls all");
    assert!(
        harness.wait_for_logged_write(&session_id).await,
        "full session ID appears in the TUI listing"
    );
    harness.finish().await;

    let log = log.lock().expect("surface lock");
    assert!(log.presentation_outputs.iter().any(|(output, presented)| {
        *presented && output.contains(&session_id)
    }));
}
struct FocusCatalogProvider {
    id: &'static str,
}

#[async_trait]
impl LlmProvider for FocusCatalogProvider {
    fn id(&self) -> &str {
        self.id
    }

    async fn complete(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmResponse> {
        Err(CoreError::External {
            extension: "frontend_cli_focus_test".to_string(),
            message: "catalog fixture does not complete requests".to_string(),
        })
    }

    async fn stream(&self, _scope: &Scope, _request: &LlmRequest) -> CoreResult<LlmEventStream> {
        Err(CoreError::External {
            extension: "frontend_cli_focus_test".to_string(),
            message: "catalog fixture does not stream requests".to_string(),
        })
    }
}

fn focus_catalog_provider(
    provider_id: &str,
    model_id: &str,
    status: ModelCatalogStatus,
    generation: Option<u64>,
) -> ProviderModelCatalog {
    ProviderModelCatalog {
        provider_id: provider_id.to_string(),
        status,
        generation,
        models: vec![ProviderModelInfo {
            id: model_id.to_string(),
            display_name: Some(model_id.to_string()),
            context_window: Some(8_192),
            max_output_tokens: None,
            thinking_levels: None,
            vision: None,
            tool_calling: None,
        }],
        refreshed_at_ms: generation,
    }
}

fn focus_catalog_snapshot(
    focus_model: &str,
    focus_status: ModelCatalogStatus,
    focus_generation: Option<u64>,
    second_model: &str,
) -> ModelCatalogSnapshot {
    ModelCatalogSnapshot {
        providers: vec![
            focus_catalog_provider(
                "focus-provider",
                focus_model,
                focus_status,
                focus_generation,
            ),
            focus_catalog_provider(
                "second-provider",
                second_model,
                ModelCatalogStatus::Available,
                Some(1),
            ),
        ],
    }
}

struct FocusCatalogProducer {
    snapshot: Mutex<ModelCatalogSnapshot>,
    next_snapshot: Mutex<Option<ModelCatalogSnapshot>>,
    registry: Arc<ProviderRegistry>,
    refreshes: Mutex<Vec<Option<String>>>,
}

impl FocusCatalogProducer {
    fn replace_snapshot(&self, snapshot: ModelCatalogSnapshot) {
        *self.snapshot.lock().expect("catalog snapshot lock") = snapshot;
    }

    fn set_next_snapshot(&self, snapshot: ModelCatalogSnapshot) {
        *self.next_snapshot.lock().expect("next catalog snapshot lock") = Some(snapshot);
    }

    fn refreshes(&self) -> Vec<Option<String>> {
        self.refreshes
            .lock()
            .expect("catalog refresh log lock")
            .clone()
    }
}

#[async_trait]
impl ModelCatalogProducer for FocusCatalogProducer {
    fn snapshot(&self) -> ModelCatalogSnapshot {
        let snapshot = self.snapshot.lock().expect("catalog snapshot lock").clone();
        if let Some(next_snapshot) = self
            .next_snapshot
            .lock()
            .expect("next catalog snapshot lock")
            .take()
        {
            self.replace_snapshot(next_snapshot);
            self.registry.notify_model_catalog_changed();
        }
        snapshot
    }

    async fn refresh(
        &self,
        scope: &Scope,
        provider_id: Option<&str>,
    ) -> CoreResult<ModelCatalogSnapshot> {
        assert_eq!(provider_id, Some("focus-provider"));
        self.refreshes
            .lock()
            .expect("catalog refresh log lock")
            .push(provider_id.map(str::to_string));
        let snapshot = focus_catalog_snapshot(
            "refreshed-model",
            ModelCatalogStatus::Available,
            Some(2),
            "second-model",
        );
        self.replace_snapshot(snapshot.clone());
        scope
            .event_bus()
            .publish(
                &rcode_protocol::topics::MODELS_UPDATED,
                scope,
                "frontend_cli_focus_test",
                None,
                rcode_protocol::ModelCatalogUpdatedEvent {
                    provider_id: "focus-provider".to_string(),
                    generation: 2,
                    count: 1,
                },
            )
            .await?;
        self.registry.notify_model_catalog_changed();
        Ok(ModelCatalogSnapshot {
            providers: snapshot
                .providers
                .into_iter()
                .filter(|provider| provider.provider_id.as_str() == "focus-provider")
                .collect(),
        })
    }
}

fn install_focus_catalog(scope: &Scope) -> Arc<FocusCatalogProducer> {
    let registry = scope.get_or_init_service::<ProviderRegistry, _>(|| {
        Arc::new(ProviderRegistry::new(scope))
    });
    let owner = registry
        .claim_owner("focus_catalog_test", rcode_protocol::ProviderDeclaration::physical(|_| {
            Ok(["focus-provider", "second-provider"].into_iter().map(|id| (id.to_string(), id.to_string())).collect())
        }))
        .expect("claim focus catalog provider owner");
    let providers: Vec<Arc<dyn LlmProvider>> = ["focus-provider", "second-provider"]
        .into_iter()
        .map(|id| Arc::new(FocusCatalogProvider { id }) as Arc<dyn LlmProvider>)
        .collect();
    registry.publish_initial().expect("publish provider declarations");
    owner
        .replace_all(registry.generation(), providers)
        .expect("install focus catalog providers");
    let producer = Arc::new(FocusCatalogProducer {
        snapshot: Mutex::new(focus_catalog_snapshot(
            "initial-model",
            ModelCatalogStatus::Available,
            Some(1),
            "second-model",
        )),
        next_snapshot: Mutex::new(None),
        registry: Arc::clone(&registry),
        refreshes: Mutex::new(Vec::new()),
    });
    let producer_handle: Arc<dyn ModelCatalogProducer> = producer.clone();
    owner
        .install_catalog(Arc::downgrade(&producer_handle))
        .expect("install focus catalog producer");
    producer
}

#[tokio::test]
async fn catalog_watch_rebuilds_manual_only_models_and_targeted_refresh_keeps_other_provider() {
    let directory = tempfile::tempdir().expect("local state directory");
    let config = CliConfig {
        local_state_dir: directory.path().to_path_buf(),
        ..CliConfig::default()
    };
    let scope = Scope::new_root(frontend_config_document(
        &config,
        &SharedFrontendTemplates::default(),
    ));
    let producer = install_focus_catalog(&scope);
    producer.set_next_snapshot(focus_catalog_snapshot(
        "manual-only-model",
        ModelCatalogStatus::ManualOnly,
        None,
        "second-model",
    ));
    let mut messages = scope
        .event_bus()
        .subscribe(
            &rcode_protocol::topics::OPERATION_MESSAGE,
            ScopeFilter::All,
        )
        .expect("operation message subscription");
    let state = Arc::new(Mutex::new(CliState::default()));
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let (input, input_rx) = mpsc::unbounded_channel();
    let (views_tx, mut views) = mpsc::unbounded_channel();
    let events = EventStreams::subscribe(&scope).expect("event subscriptions");
    let ui = Ui::new(
        scope.clone(),
        state,
        Arc::new(DrainControl::new()),
        Box::new(TestSurface {
            input: input_rx,
            views: views_tx,
            log: Arc::clone(&log),
            prompt_explicit: false,
            status_bar: true,
            retained_replay_record_ids: None,
        }),
        events,
        Arc::new(ConfigResolutionContext::new(None)),
    );
    let task = tokio::spawn(ui.run());
    let initial = tokio::time::timeout(WAIT, views.recv())
        .await
        .expect("initial TUI view arrives")
        .expect("surface remains open");
    assert!(initial
        .model_spec_candidates
        .contains(&"focus-provider/initial-model:default".to_string()));
    assert!(initial
        .model_spec_candidates
        .contains(&"second-provider/second-model:default".to_string()));

    let manual_only = tokio::time::timeout(WAIT, async {
        loop {
            let view = views.recv().await.expect("surface remains open");
            if view
                .model_spec_candidates
                .contains(&"focus-provider/manual-only-model:default".to_string())
            {
                break view;
            }
        }
    })
    .await
    .expect("manual-only catalog invalidation wakes the TUI");
    assert!(!manual_only
        .model_spec_candidates
        .contains(&"focus-provider/initial-model:default".to_string()));
    assert!(manual_only
        .model_spec_candidates
        .contains(&"second-provider/second-model:default".to_string()));

    input
        .send(InputEvent::Line(
            "/model refresh focus-provider".to_string(),
        ))
        .expect("surface accepts targeted refresh");
    input
        .send(InputEvent::Line("/exit".to_string()))
        .expect("surface accepts exit");
    let message = tokio::time::timeout(WAIT, messages.recv())
        .await
        .expect("targeted refresh publishes its operation message")
        .expect("operation message subscription stays open");
    assert_eq!(message.payload.kind, operation_message_kinds::MODEL_CATALOG_REFRESH);
    assert_eq!(message.payload.status, ActivityStatus::Succeeded);
    assert_eq!(
        message.payload.content,
        "Model catalog refresh: 1 succeeded, 0 failed, 0 stale, 0 unsupported, 0 manual-only, 0 loading; model rows: 1."
    );
    assert_eq!(message.payload.source.kind(), "tui");
    tokio::time::timeout(WAIT, task)
        .await
        .expect("TUI exits")
        .expect("TUI task joins")
        .expect("TUI run succeeds");

    assert_eq!(
        producer.refreshes(),
        vec![Some("focus-provider".to_string())]
    );
    let refreshed = "focus-provider/refreshed-model:default";
    let other = "second-provider/second-model:default";
    let log = log.lock().expect("surface lock");
    let operation_receipt = local_operation_receipt(&message.payload.content);
    let operation_write = log
        .timeline
        .iter()
        .position(|entry| entry == &format!("write:{operation_receipt}"))
        .expect("operation message reaches the TUI surface");
    assert!(log.catalog_syncs.iter().any(|(index, candidates)| {
        *index < operation_write
            && candidates.iter().any(|candidate| candidate == refreshed)
            && candidates.iter().any(|candidate| candidate == other)
    }));
}

#[tokio::test]
async fn models_updated_reloads_tui_model_candidates_from_registry_snapshot() {
    let directory = tempfile::tempdir().expect("local state directory");
    let config = CliConfig {
        local_state_dir: directory.path().to_path_buf(),
        ..CliConfig::default()
    };
    let scope = Scope::new_root(frontend_config_document(
        &config,
        &SharedFrontendTemplates::default(),
    ));
    let producer = install_focus_catalog(&scope);
    let state = Arc::new(Mutex::new(CliState::default()));
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let (input, input_rx) = mpsc::unbounded_channel();
    let (views_tx, mut views) = mpsc::unbounded_channel();
    let events = EventStreams::subscribe(&scope).expect("event subscriptions");
    let ui = Ui::new(
        scope.clone(),
        state,
        Arc::new(DrainControl::new()),
        Box::new(TestSurface {
            input: input_rx,
            views: views_tx,
            log,
            prompt_explicit: false,
            status_bar: true,
            retained_replay_record_ids: None,
        }),
        events,
        Arc::new(ConfigResolutionContext::new(None)),
    );
    let task = tokio::spawn(ui.run());
    let initial = tokio::time::timeout(WAIT, views.recv())
        .await
        .expect("initial TUI view arrives")
        .expect("surface remains open");
    assert!(initial
        .model_spec_candidates
        .contains(&"focus-provider/initial-model:default".to_string()));
    assert!(initial
        .model_spec_candidates
        .contains(&"second-provider/second-model:default".to_string()));

    producer.replace_snapshot(focus_catalog_snapshot(
        "updated-model",
        ModelCatalogStatus::Available,
        Some(2),
        "second-model",
    ));
    scope
        .event_bus()
        .publish(
            &rcode_protocol::topics::MODELS_UPDATED,
            &scope,
            "frontend_cli_focus_test",
            None,
            rcode_protocol::ModelCatalogUpdatedEvent {
                provider_id: "focus-provider".to_string(),
                generation: 2,
                count: 1,
            },
        )
        .await
        .expect("catalog update publishes");
    let updated = tokio::time::timeout(WAIT, async {
        loop {
            let view = views.recv().await.expect("surface remains open");
            if view
                .model_spec_candidates
                .contains(&"focus-provider/updated-model:default".to_string())
            {
                break view;
            }
        }
    })
    .await
    .expect("TUI receives the refreshed catalog projection");
    assert!(!updated
        .model_spec_candidates
        .contains(&"focus-provider/initial-model:default".to_string()));
    assert!(updated
        .model_spec_candidates
        .contains(&"second-provider/second-model:default".to_string()));

    input
        .send(InputEvent::Line("/exit".to_string()))
        .expect("surface accepts exit");
    tokio::time::timeout(WAIT, task)
        .await
        .expect("TUI exits")
        .expect("TUI task joins")
        .expect("TUI run succeeds");
}

#[tokio::test]
async fn busy_ordinary_input_enqueues_root_user_injection_and_restores_rejected_draft() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let session_id = SessionId::new("session-inject");
    let session = meta("session-inject", Some("focused"));
    let harness = Harness::start(
        directory.path(),
        vec![session.clone()],
        vec![session],
        None,
        None,
        None,
        None,
    )
    .await;
    let root_target = InjectionTarget {
        session_id: session_id.clone(),
        agent_id: root_agent_id(&session_id),
        execution_id: "exec-root".to_string(),
    };
    {
        *harness
            .controller
            .injection_targets
            .lock()
            .expect("injection targets lock") = vec![root_target.clone()];
        *harness
            .controller
            .pending_injections
            .lock()
            .expect("pending injections lock") = vec![
            PendingInjection {
                id: "system-1".to_string(),
                sequence: 1,
                role: InjectionRole::System,
                content: "system-secret".to_string(),
                timeout_ms: None,
                created_at_ms: 1,
                source_id: "daemon".to_string(),
            },
            PendingInjection {
                id: "user-1".to_string(),
                sequence: 2,
                role: InjectionRole::User,
                content: "pending-user".to_string(),
                timeout_ms: None,
                created_at_ms: 2,
                source_id: "daemon".to_string(),
            },
        ];
    }
    harness
        .scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_UPDATED,
            &harness.scope,
            "frontend_cli_focus_test",
            None,
            TurnInjectionUpdatedEvent {
                target: root_target.clone(),
                id: None,
                source_id: None,
                status: TurnInjectionStatus::Opened,
            },
        )
        .await
        .expect("injection update publishes");
    tokio::time::timeout(WAIT, async {
        loop {
            let projected = harness
                .log
                .lock()
                .expect("surface lock")
                .injection_views
                .iter()
                .any(|(projected_session, targets, pending)| {
                    projected_session == &session_id
                        && targets == &vec![root_target.clone()]
                        && pending.len() == 1
                        && pending[0].content == "pending-user"
                });
            if projected {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("focused view projects root user entries without system entries");

    let mut submitted = harness
        .scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");
    harness.send("queued input");
    tokio::time::timeout(WAIT, async {
        loop {
            let enqueued = harness
                .controller
                .injection_enqueues
                .lock()
                .expect("injection enqueue lock")
                .len();
            if enqueued == 1 {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("busy ordinary input enqueues an injection");
    {
        let calls = harness
            .controller
            .injection_enqueues
            .lock()
            .expect("injection enqueue lock");
        let (source, target, request) = &calls[0];
        assert_eq!(source.kind(), local_operation_source_kind());
        assert_eq!(target, &root_target);
        assert_eq!(request.role, InjectionRole::User);
        assert_eq!(request.content, "queued input");
        assert_eq!(request.timeout_ms, None);
    }
    assert!(
        harness
            .log
            .lock()
            .expect("surface lock")
            .echoed_submissions
            .is_empty(),
        "busy input must not echo before commit"
    );
    assert!(harness
        .log
        .lock()
        .expect("surface lock")
        .committed_injections
        .is_empty());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), submitted.recv())
            .await
            .is_err(),
        "busy input must not submit a new turn"
    );

    let committed = UserInjectionCommittedEvent {
        target: root_target.clone(),
        id: "injection-1".to_string(),
        source_id: "daemon".to_string(),
        content: "queued input".to_string(),
    };
    harness
        .scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_USER_COMMITTED,
            &harness.scope,
            "daemon",
            None,
            committed.clone(),
        )
        .await
        .expect("committed event publishes");
    tokio::time::timeout(WAIT, async {
        loop {
            if harness
                .log
                .lock()
                .expect("surface lock")
                .committed_injections
                .len()
                == 1
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("committed root user content is displayed");
    let views_before_duplicate = harness
        .log
        .lock()
        .expect("surface lock")
        .injection_views
        .len();
    harness
        .scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_USER_COMMITTED,
            &harness.scope,
            "daemon",
            None,
            committed,
        )
        .await
        .expect("duplicate committed event publishes");
    harness
        .scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_UPDATED,
            &harness.scope,
            "frontend_cli_focus_test",
            None,
            TurnInjectionUpdatedEvent {
                target: root_target.clone(),
                id: Some("injection-1".to_string()),
                source_id: Some("daemon".to_string()),
                status: TurnInjectionStatus::Inserted,
            },
        )
        .await
        .expect("invalidation follows duplicate commit");
    tokio::time::timeout(WAIT, async {
        loop {
            if harness
                .log
                .lock()
                .expect("surface lock")
                .injection_views
                .len()
                > views_before_duplicate
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("duplicate commit is processed before the invalidation refresh");
    assert_eq!(
        harness
            .log
            .lock()
            .expect("surface lock")
            .committed_injections,
        vec![(
            session_id.clone(),
            InjectionRole::User,
            "queued input".to_string()
        )]
    );

    let views_before_child = harness
        .log
        .lock()
        .expect("surface lock")
        .injection_views
        .len();
    harness
        .scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_USER_COMMITTED,
            &harness.scope,
            "daemon",
            None,
            UserInjectionCommittedEvent {
                target: InjectionTarget {
                    session_id: session_id.clone(),
                    agent_id: AgentId::new(format!("{}.agent-0.child-1", session_id.0)),
                    execution_id: "exec-child".to_string(),
                },
                id: "child-1".to_string(),
                source_id: "daemon".to_string(),
                content: "child-secret".to_string(),
            },
        )
        .await
        .expect("child committed event publishes");
    harness
        .scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_UPDATED,
            &harness.scope,
            "frontend_cli_focus_test",
            None,
            TurnInjectionUpdatedEvent {
                target: root_target.clone(),
                id: None,
                source_id: None,
                status: TurnInjectionStatus::Opened,
            },
        )
        .await
        .expect("invalidation follows child commit");
    tokio::time::timeout(WAIT, async {
        loop {
            if harness
                .log
                .lock()
                .expect("surface lock")
                .injection_views
                .len()
                > views_before_child
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("child commit is processed before the invalidation refresh");
    assert_eq!(
        harness
            .log
            .lock()
            .expect("surface lock")
            .committed_injections
            .len(),
        1,
        "child committed content never enters the root transcript"
    );

    harness
        .controller
        .injection_targets
        .lock()
        .expect("injection targets lock")
        .clear();
    harness.send("start local turn");
    let started = tokio::time::timeout(WAIT, submitted.recv())
        .await
        .expect("local turn submission publishes")
        .expect("submitted channel stays open")
        .payload
        .clone();
    assert_eq!(started.input, "start local turn");
    assert!(lock(&harness.state).active_turns.contains_key(&session_id));
    harness.send("rejected draft");
    tokio::time::timeout(WAIT, async {
        loop {
            if harness
                .log
                .lock()
                .expect("surface lock")
                .restored_drafts
                .iter()
                .any(|draft| draft == "rejected draft")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("stale busy target restores the draft");
    assert_eq!(
        harness
            .controller
            .injection_enqueues
            .lock()
            .expect("injection enqueue lock")
            .len(),
        1
    );
    assert!(harness
        .log
        .lock()
        .expect("surface lock")
        .writes
        .iter()
        .any(|write| write.contains("a turn is already running")));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), submitted.recv())
            .await
            .is_err(),
        "rejected busy input must not submit a new turn"
    );
    harness.finish().await;
}

#[tokio::test]
async fn pop_injection_restores_latest_root_user_draft_with_cli_source() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let session_id = SessionId::new("session-pop");
    let session = meta("session-pop", Some("focused"));
    let harness = Harness::start(
        directory.path(),
        vec![session.clone()],
        vec![session],
        None,
        None,
        None,
        None,
    )
    .await;
    let root_target = InjectionTarget {
        session_id: session_id.clone(),
        agent_id: root_agent_id(&session_id),
        execution_id: "exec-root".to_string(),
    };
    *harness
        .controller
        .injection_targets
        .lock()
        .expect("injection targets lock") = vec![root_target.clone()];
    *harness
        .controller
        .pending_injections
        .lock()
        .expect("pending injections lock") = vec![
        PendingInjection {
            id: "user-1".to_string(),
            sequence: 1,
            role: InjectionRole::User,
            content: "first input".to_string(),
            timeout_ms: None,
            created_at_ms: 1,
            source_id: "daemon".to_string(),
        },
        PendingInjection {
            id: "user-2".to_string(),
            sequence: 2,
            role: InjectionRole::User,
            content: "latest input".to_string(),
            timeout_ms: None,
            created_at_ms: 2,
            source_id: "daemon".to_string(),
        },
        PendingInjection {
            id: "system-1".to_string(),
            sequence: 3,
            role: InjectionRole::System,
            content: "system-secret".to_string(),
            timeout_ms: None,
            created_at_ms: 3,
            source_id: "daemon".to_string(),
        },
    ];
    harness
        .input
        .send(InputEvent::PopInjection(Some(root_target.clone())))
        .expect("surface accepts pop");
    tokio::time::timeout(WAIT, async {
        loop {
            let popped = harness
                .controller
                .injection_pops
                .lock()
                .expect("injection pop lock")
                .len();
            if popped == 1
                && harness
                    .log
                    .lock()
                    .expect("surface lock")
                    .restored_drafts
                    .iter()
                    .any(|draft| draft == "latest input")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("pop restores the latest root user entry");
    {
        let calls = harness
            .controller
            .injection_pops
            .lock()
            .expect("injection pop lock");
        let (source, target, role) = &calls[0];
        assert_eq!(source.kind(), local_operation_source_kind());
        assert_eq!(target, &root_target);
        assert_eq!(*role, InjectionRole::User);
    }
    let pending = harness
        .controller
        .pending_injections
        .lock()
        .expect("pending injections lock")
        .clone();
    assert!(pending.iter().any(|entry| entry.content == "first input"));
    assert!(pending.iter().any(|entry| entry.role == InjectionRole::System));
    assert!(!pending.iter().any(|entry| entry.content == "latest input"));
    harness.finish().await;
}

fn uppercase_output_hook<'a>(
    _scope: &'a Scope,
    payload: &'a mut FrontendOutputHookPayload,
) -> rcode_core::BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.content = payload.content.to_uppercase();
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn inject_line_fences_exact_target_and_never_falls_back_to_new_turn() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let session_id = SessionId::new("session-exact-inject");
    let session = meta("session-exact-inject", Some("focused"));
    let harness = Harness::start(
        directory.path(),
        vec![session.clone()],
        vec![session],
        None,
        None,
        None,
        None,
    )
    .await;
    let root_target = InjectionTarget {
        session_id: session_id.clone(),
        agent_id: root_agent_id(&session_id),
        execution_id: "exec-old".to_string(),
    };
    let replacement = InjectionTarget {
        session_id: session_id.clone(),
        agent_id: root_agent_id(&session_id),
        execution_id: "exec-new".to_string(),
    };
    *harness
        .controller
        .injection_targets
        .lock()
        .expect("injection targets lock") = vec![root_target.clone()];
    let mut submitted = harness
        .scope
        .event_bus()
        .subscribe(&topics::SESSION_TURN_SUBMITTED, ScopeFilter::All)
        .expect("submitted topic subscribes");

    harness
        .input
        .send(InputEvent::InjectLine {
            target: Some(root_target.clone()),
            content: "exact line".to_string(),
        })
        .expect("surface accepts busy ordinary line");
    tokio::time::timeout(WAIT, async {
        while harness
            .controller
            .injection_enqueues
            .lock()
            .expect("injection enqueue lock")
            .is_empty()
        {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("captured target receives the injection");
    assert_eq!(
        harness
            .controller
            .injection_enqueues
            .lock()
            .expect("injection enqueue lock")[0]
            .1,
        root_target
    );

    *harness
        .controller
        .injection_targets
        .lock()
        .expect("injection targets lock") = vec![replacement];
    harness
        .input
        .send(InputEvent::InjectLine {
            target: Some(root_target),
            content: "stale line".to_string(),
        })
        .expect("surface accepts stale ordinary line");
    tokio::time::timeout(WAIT, async {
        loop {
            if harness
                .log
                .lock()
                .expect("surface lock")
                .restored_drafts
                .iter()
                .any(|draft| draft == "stale line")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("stale exact target restores the draft");
    harness
        .input
        .send(InputEvent::InjectLine {
            target: None,
            content: "missing target line".to_string(),
        })
        .expect("surface accepts missing-target line");
    tokio::time::timeout(WAIT, async {
        loop {
            if harness
                .log
                .lock()
                .expect("surface lock")
                .restored_drafts
                .iter()
                .any(|draft| draft == "missing target line")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("missing busy target restores the draft");
    assert_eq!(
        harness
            .controller
            .injection_enqueues
            .lock()
            .expect("injection enqueue lock")
            .len(),
        1,
        "neither stale nor missing targets resolve a replacement injection"
    );
    assert!(harness
        .log
        .lock()
        .expect("surface lock")
        .writes
        .iter()
        .any(|write| write.contains("failed to queue input against the active turn")));
    assert!(harness
        .log
        .lock()
        .expect("surface lock")
        .writes
        .iter()
        .any(|write| write.contains("a turn is already running; wait for it to finish")));
    assert!(
        tokio::time::timeout(Duration::from_millis(50), submitted.recv())
            .await
            .is_err(),
        "busy input intents never fall back to a new turn"
    );
    harness.finish().await;
}

#[tokio::test]
async fn pop_injection_uses_exact_captured_target_without_replacement() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let session_id = SessionId::new("session-exact-pop");
    let session = meta("session-exact-pop", Some("focused"));
    let harness = Harness::start(
        directory.path(),
        vec![session.clone()],
        vec![session],
        None,
        None,
        None,
        None,
    )
    .await;
    let root_target = InjectionTarget {
        session_id: session_id.clone(),
        agent_id: root_agent_id(&session_id),
        execution_id: "exec-old".to_string(),
    };
    let replacement = InjectionTarget {
        session_id: session_id.clone(),
        agent_id: root_agent_id(&session_id),
        execution_id: "exec-new".to_string(),
    };
    *harness
        .controller
        .injection_targets
        .lock()
        .expect("injection targets lock") = vec![root_target.clone()];
    *harness
        .controller
        .pending_injections
        .lock()
        .expect("pending injections lock") = vec![PendingInjection {
        id: "user-1".to_string(),
        sequence: 1,
        role: InjectionRole::User,
        content: "first input".to_string(),
        timeout_ms: None,
        created_at_ms: 1,
        source_id: "daemon".to_string(),
    }];
    harness
        .input
        .send(InputEvent::PopInjection(Some(root_target.clone())))
        .expect("surface accepts pop");
    tokio::time::timeout(WAIT, async {
        loop {
            if harness
                .controller
                .injection_pops
                .lock()
                .expect("injection pop lock")
                .len()
                == 1
                && harness
                    .log
                    .lock()
                    .expect("surface lock")
                    .restored_drafts
                    .iter()
                    .any(|draft| draft == "first input")
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("captured target pops and restores its input");
    *harness
        .controller
        .pending_injections
        .lock()
        .expect("pending injections lock") = vec![PendingInjection {
        id: "user-2".to_string(),
        sequence: 2,
        role: InjectionRole::User,
        content: "replacement input".to_string(),
        timeout_ms: None,
        created_at_ms: 2,
        source_id: "daemon".to_string(),
    }];
    *harness
        .controller
        .injection_targets
        .lock()
        .expect("injection targets lock") = vec![replacement];
    harness
        .input
        .send(InputEvent::PopInjection(Some(root_target)))
        .expect("surface accepts stale pop");
    harness
        .input
        .send(InputEvent::PopInjection(None))
        .expect("surface accepts empty pop");
    tokio::time::timeout(WAIT, async {
        loop {
            let log = harness.log.lock().expect("surface lock");
            if log.writes.iter().any(|write| write.contains("failed to withdraw injected input"))
                && log
                    .writes
                    .iter()
                    .any(|write| write.contains("no pending injected input to withdraw"))
            {
                break;
            }
            drop(log);
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("stale and empty pop requests are visibly rejected");
    assert_eq!(
        harness
            .controller
            .injection_pops
            .lock()
            .expect("injection pop lock")
            .len(),
        1,
        "pop fences the captured target and never targets a replacement"
    );
    assert!(harness
        .controller
        .pending_injections
        .lock()
        .expect("pending injections lock")
        .iter()
        .any(|entry| entry.content == "replacement input"));
    assert!(!harness
        .log
        .lock()
        .expect("surface lock")
        .restored_drafts
        .iter()
        .any(|draft| draft == "replacement input"));
    harness.finish().await;
}

#[tokio::test]
async fn deferred_busy_focus_commits_before_replay_and_replays_when_idle() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = SessionId::new("busy-replay");
    let replay = SessionReplay {
        root_messages: vec![DialogMessage::user("history", 1)],
        child_replies: Vec::new(),
        root_retries: Vec::new(),
        tool_results: BTreeMap::new(),
    };
    let controller = replay_controller(&scope, Some(replay), Vec::new());
    controller
        .live
        .lock()
        .expect("live lock")
        .push(meta("busy-replay", None));
    {
        let mut status = live_status(scope.id());
        status.busy = true;
        status.turn_active = true;
        controller
            .live_status
            .lock()
            .expect("live status lock")
            .insert(session.clone(), status);
    }
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session,
        Arc::clone(&log),
        true,
        None,
    );
    lock(&ui.state).focused = None;

    ui.seed_and_commit_focus(&session)
        .await
        .expect("busy focus commits");
    assert_eq!(lock(&ui.state).focused, Some(session.clone()));
    assert!(lock(&ui.state).busy.contains(&session));
    assert!(controller
        .replay_calls
        .lock()
        .expect("replay calls lock")
        .is_empty());
    assert!(ui.deferred_history_replay.contains(&session));

    {
        let mut live_status = controller.live_status.lock().expect("live status lock");
        let status = live_status
            .get_mut(&session)
            .expect("live status exists");
        status.busy = false;
        status.turn_active = false;
    }
    ui.retry_deferred_history_replays()
        .await
        .expect("deferred replay retries");
    assert_eq!(
        controller
            .replay_calls
            .lock()
            .expect("replay calls lock")
            .len(),
        1
    );
    assert_eq!(log.lock().expect("surface lock").replayed.len(), 1);
    assert!(!lock(&ui.state).busy.contains(&session));
    assert!(ui.deferred_history_replay.is_empty());
    assert!(ui.seeded_history.contains(&session));
}

#[tokio::test]
async fn replay_and_live_committed_injections_reconcile_by_id_and_use_output_hook() {
    let session = SessionId::new("reconcile-live-first");
    let root_target = InjectionTarget {
        session_id: session.clone(),
        agent_id: root_agent_id(&session),
        execution_id: "exec-root".to_string(),
    };
    let durable_injection = {
        let mut message = DialogMessage::user("durable injected", 2);
        message.extra.insert(
            "turn_injection".to_string(),
            json!({"id": "inj-live", "source_id": "daemon"}),
        );
        message
    };
    let scope = Scope::new_root(ConfigDocument::new());
    scope
        .hooks()
        .register(&hooks::FRONTEND_ON_OUTPUT_DISPLAY, 0, uppercase_output_hook)
        .expect("hook registers");
    let replay = SessionReplay {
        root_messages: vec![DialogMessage::user("old", 1), durable_injection],
        child_replies: Vec::new(),
        root_retries: Vec::new(),
        tool_results: BTreeMap::new(),
    };
    let controller = replay_controller(&scope, Some(replay), Vec::new());
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session,
        Arc::clone(&log),
        true,
        None,
    );

    ui.handle_event(BusEvent::UserInjectionCommitted(Arc::new(
        UserInjectionCommittedEvent {
            target: root_target.clone(),
            id: "inj-live".to_string(),
            source_id: "daemon".to_string(),
            content: "live injected".to_string(),
        },
    )))
    .await
    .expect("live commit processes");
    assert_eq!(
        log.lock().expect("surface lock").committed_injections,
        vec![(
            session.clone(),
            InjectionRole::User,
            "LIVE INJECTED".to_string()
        )],
        "isolated TUI commits pass through the output hook"
    );
    ui.seed_session_history(&session)
        .await
        .expect("replay seeds after live commit");
    let log_guard = log.lock().expect("surface lock");
    let replayed = log_guard.replayed.clone();
    assert_eq!(replayed.len(), 1);
    assert_eq!(
        replayed[0].1.root_messages.len(),
        2,
        "durable replay keeps the injection at its persisted position"
    );
    assert_eq!(replayed[0].1.root_messages[0].content, "old");
    assert_eq!(replayed[0].1.root_messages[1].content, "durable injected");
    assert_eq!(
        log_guard.forgotten_committed_injections,
        vec![(
            session.clone(),
            CommittedInjectionIdentity {
                target: root_target,
                injection_id: "inj-live".to_string(),
            }
        )],
        "live block dedup uses the full target and injection identity"
    );
    drop(log_guard);

    let replay_first_session = SessionId::new("reconcile-replay-first");
    let replay_first_target = InjectionTarget {
        session_id: replay_first_session.clone(),
        agent_id: root_agent_id(&replay_first_session),
        execution_id: "exec-root".to_string(),
    };
    let replay_scope = Scope::new_root(ConfigDocument::new());
    let durable_replay = {
        let mut message = DialogMessage::user("durable replay injected", 2);
        message.extra.insert(
            "turn_injection".to_string(),
            json!({"id": "inj-replay", "source_id": "daemon"}),
        );
        message
    };
    let replay = SessionReplay {
        root_messages: vec![DialogMessage::user("old", 1), durable_replay],
        child_replies: Vec::new(),
        root_retries: Vec::new(),
        tool_results: BTreeMap::new(),
    };
    let controller = replay_controller(&replay_scope, Some(replay), Vec::new());
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &replay_scope,
        Arc::clone(&controller),
        &replay_first_session,
        Arc::clone(&log),
        true,
        None,
    );
    ui.seed_session_history(&replay_first_session)
        .await
        .expect("replay seeds first");
    ui.handle_event(BusEvent::UserInjectionCommitted(Arc::new(
        UserInjectionCommittedEvent {
            target: replay_first_target,
            id: "inj-replay".to_string(),
            source_id: "daemon".to_string(),
            content: "durable replay injected".to_string(),
        },
    )))
    .await
    .expect("duplicate live commit processes");
    assert!(log
        .lock()
        .expect("surface lock")
        .committed_injections
        .is_empty());
    assert!(log
        .lock()
        .expect("surface lock")
        .forgotten_committed_injections
        .is_empty());
}

#[tokio::test]
async fn committed_user_and_system_injections_keep_role_order_dedup_and_child_isolation() {
    let directory = tempfile::tempdir().expect("temporary directory");
    let session_id = SessionId::new("session-injection-roles");
    let session = meta("session-injection-roles", Some("focused"));
    let harness = Harness::start(
        directory.path(),
        vec![session.clone()],
        vec![session],
        None,
        None,
        None,
        None,
    )
    .await;
    let root_target = InjectionTarget {
        session_id: session_id.clone(),
        agent_id: root_agent_id(&session_id),
        execution_id: "exec-root".to_string(),
    };
    let system = SystemInjectionCommittedEvent {
        target: root_target.clone(),
        id: "system-1".to_string(),
        source_id: "daemon".to_string(),
        content: "system note".to_string(),
    };
    let user = UserInjectionCommittedEvent {
        target: root_target.clone(),
        id: "injection-1".to_string(),
        source_id: "daemon".to_string(),
        content: "queued input".to_string(),
    };
    harness
        .scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_SYSTEM_COMMITTED,
            &harness.scope,
            "daemon",
            None,
            system.clone(),
        )
        .await
        .expect("system committed event publishes");
    harness
        .scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_USER_COMMITTED,
            &harness.scope,
            "daemon",
            None,
            user.clone(),
        )
        .await
        .expect("user committed event publishes");
    tokio::time::timeout(WAIT, async {
        loop {
            if harness
                .log
                .lock()
                .expect("surface lock")
                .committed_injections
                .len()
                == 2
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("both committed ordinary injection roles are displayed");
    let views_before = harness
        .log
        .lock()
        .expect("surface lock")
        .injection_views
        .len();
    harness
        .scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_SYSTEM_COMMITTED,
            &harness.scope,
            "daemon",
            None,
            system,
        )
        .await
        .expect("duplicate system commit publishes");
    harness
        .scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_USER_COMMITTED,
            &harness.scope,
            "daemon",
            None,
            user,
        )
        .await
        .expect("duplicate user commit publishes");
    let child_target = InjectionTarget {
        session_id: session_id.clone(),
        agent_id: AgentId::new(format!("{}.agent-0.child-1", session_id.0)),
        execution_id: "exec-child".to_string(),
    };
    harness
        .scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_SYSTEM_COMMITTED,
            &harness.scope,
            "daemon",
            None,
            SystemInjectionCommittedEvent {
                target: child_target.clone(),
                id: "child-system".to_string(),
                source_id: "daemon".to_string(),
                content: "child system secret".to_string(),
            },
        )
        .await
        .expect("child system commit publishes");
    harness
        .scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_USER_COMMITTED,
            &harness.scope,
            "daemon",
            None,
            UserInjectionCommittedEvent {
                target: child_target,
                id: "child-user".to_string(),
                source_id: "daemon".to_string(),
                content: "child user secret".to_string(),
            },
        )
        .await
        .expect("child user commit publishes");
    harness
        .scope
        .event_bus()
        .publish(
            &topics::TURN_INJECTION_UPDATED,
            &harness.scope,
            "frontend_cli_focus_test",
            None,
            TurnInjectionUpdatedEvent {
                target: root_target,
                id: None,
                source_id: None,
                status: TurnInjectionStatus::Opened,
            },
        )
        .await
        .expect("invalidation follows injection commits");
    tokio::time::timeout(WAIT, async {
        loop {
            if harness
                .log
                .lock()
                .expect("surface lock")
                .injection_views
                .len()
                > views_before
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("injection commits are processed before the invalidation refresh");
    assert_eq!(
        harness
            .log
            .lock()
            .expect("surface lock")
            .committed_injections,
        vec![
            (
                session_id.clone(),
                InjectionRole::System,
                "system note".to_string()
            ),
            (
                session_id.clone(),
                InjectionRole::User,
                "queued input".to_string()
            ),
        ]
    );
    harness.finish().await;
}

#[tokio::test]
async fn system_and_user_replay_injections_reconcile_by_id_and_reports_stay_separate() {
    let session = SessionId::new("reconcile-system-live-first");
    let root_target = InjectionTarget {
        session_id: session.clone(),
        agent_id: root_agent_id(&session),
        execution_id: "exec-root".to_string(),
    };
    let durable_user = {
        let mut message = DialogMessage::user("durable user injected", 2);
        message.extra.insert(
            "turn_injection".to_string(),
            json!({"id": "inj-user", "source_id": "daemon"}),
        );
        message
    };
    let durable_system = {
        let mut message = DialogMessage::system("durable system injected", 3);
        message.extra.insert(
            "turn_injection".to_string(),
            json!({"id": "inj-system", "source_id": "daemon"}),
        );
        message
    };
    let report = {
        let mut message = DialogMessage::system("report body", 4);
        message.extra.insert(
            "turn_injection".to_string(),
            json!({"id": "task-1", "source_id": "background_task"}),
        );
        message.extra.insert(
            rcode_protocol::BGTASK_REPORT_KEY.to_string(),
            json!({"task_id": "task-1"}),
        );
        message
    };
    let scope = Scope::new_root(ConfigDocument::new());
    scope
        .hooks()
        .register(&hooks::FRONTEND_ON_OUTPUT_DISPLAY, 0, uppercase_output_hook)
        .expect("hook registers");
    let replay = SessionReplay {
        root_messages: vec![
            DialogMessage::user("old", 1),
            durable_system,
            durable_user,
            report,
        ],
        child_replies: Vec::new(),
        root_retries: Vec::new(),
        tool_results: BTreeMap::new(),
    };
    let controller = replay_controller(&scope, Some(replay), Vec::new());
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        Arc::clone(&controller),
        &session,
        Arc::clone(&log),
        true,
        None,
    );
    ui.handle_event(BusEvent::SystemInjectionCommitted(Arc::new(
        SystemInjectionCommittedEvent {
            target: root_target.clone(),
            id: "inj-system".to_string(),
            source_id: "daemon".to_string(),
            content: "live system injected".to_string(),
        },
    )))
    .await
    .expect("live system commit processes");
    assert_eq!(
        log.lock().expect("surface lock").committed_injections,
        vec![(
            session.clone(),
            InjectionRole::System,
            "LIVE SYSTEM INJECTED".to_string()
        )],
        "isolated TUI system commits pass through the output hook"
    );
    ui.seed_session_history(&session)
        .await
        .expect("replay seeds after live system commit");
    let log_guard = log.lock().expect("surface lock");
    let replayed = log_guard.replayed.clone();
    assert_eq!(replayed.len(), 1);
    assert_eq!(
        replayed[0].1.root_messages.len(),
        4,
        "durable replay keeps ordinary injections and the mandatory report at their persisted positions"
    );
    assert_eq!(replayed[0].1.root_messages[1].content, "durable system injected");
    assert_eq!(
        log_guard.forgotten_committed_injections,
        vec![(
            session.clone(),
            CommittedInjectionIdentity {
                target: root_target,
                injection_id: "inj-system".to_string(),
            }
        )]
    );
    drop(log_guard);
    let ids = replayed[0]
        .1
        .root_messages
        .iter()
        .map(|message| {
            message
                .extra
                .get("turn_injection")
                .and_then(|value| value.get("id"))
                .and_then(|value| value.as_str())
                .unwrap_or("")
                .to_string()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        ids,
        vec![
            "".to_string(),
            "inj-system".to_string(),
            "inj-user".to_string(),
            "task-1".to_string()
        ]
    );
    assert!(replayed[0].1.root_messages.iter().any(|message| {
        message.content == "report body"
            && message
                .extra
                .contains_key(rcode_protocol::BGTASK_REPORT_KEY)
    }));

    let replay_first_session = SessionId::new("reconcile-system-replay-first");
    let replay_first_target = InjectionTarget {
        session_id: replay_first_session.clone(),
        agent_id: root_agent_id(&replay_first_session),
        execution_id: "exec-root".to_string(),
    };
    let replay_scope = Scope::new_root(ConfigDocument::new());
    let durable_system_replay = {
        let mut message = DialogMessage::system("durable replay system", 2);
        message.extra.insert(
            "turn_injection".to_string(),
            json!({"id": "inj-system-replay", "source_id": "daemon"}),
        );
        message
    };
    let durable_user_replay = {
        let mut message = DialogMessage::user("durable replay user", 3);
        message.extra.insert(
            "turn_injection".to_string(),
            json!({"id": "inj-user-replay", "source_id": "daemon"}),
        );
        message
    };
    let report_replay = {
        let mut message = DialogMessage::system("replay report body", 4);
        message.extra.insert(
            "turn_injection".to_string(),
            json!({"id": "task-2", "source_id": "background_task"}),
        );
        message.extra.insert(
            rcode_protocol::BGTASK_REPORT_KEY.to_string(),
            json!({"task_id": "task-2"}),
        );
        message
    };
    let replay = SessionReplay {
        root_messages: vec![durable_system_replay, durable_user_replay, report_replay],
        child_replies: Vec::new(),
        root_retries: Vec::new(),
        tool_results: BTreeMap::new(),
    };
    let controller = replay_controller(&replay_scope, Some(replay), Vec::new());
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &replay_scope,
        Arc::clone(&controller),
        &replay_first_session,
        Arc::clone(&log),
        true,
        None,
    );
    ui.seed_session_history(&replay_first_session)
        .await
        .expect("replay seeds first");
    assert_eq!(
        log.lock().expect("surface lock").replayed[0]
            .1
            .root_messages
            .len(),
        3,
        "ordinary injections and the mandatory report are all kept"
    );
    ui.handle_event(BusEvent::SystemInjectionCommitted(Arc::new(
        SystemInjectionCommittedEvent {
            target: replay_first_target.clone(),
            id: "inj-system-replay".to_string(),
            source_id: "daemon".to_string(),
            content: "duplicate replay system".to_string(),
        },
    )))
    .await
    .expect("duplicate system live commit processes");
    ui.handle_event(BusEvent::UserInjectionCommitted(Arc::new(
        UserInjectionCommittedEvent {
            target: replay_first_target.clone(),
            id: "inj-user-replay".to_string(),
            source_id: "daemon".to_string(),
            content: "duplicate replay user".to_string(),
        },
    )))
    .await
    .expect("duplicate user live commit processes");
    assert!(log
        .lock()
        .expect("surface lock")
        .committed_injections
        .is_empty());
    ui.handle_event(BusEvent::SystemInjectionCommitted(Arc::new(
        SystemInjectionCommittedEvent {
            target: replay_first_target,
            id: "task-2".to_string(),
            source_id: "daemon".to_string(),
            content: "ordinary system with report id".to_string(),
        },
    )))
    .await
    .expect("ordinary system live commit with report marker id processes");
    assert_eq!(
        log.lock().expect("surface lock").committed_injections,
        vec![(
            replay_first_session,
            InjectionRole::System,
            "ordinary system with report id".to_string()
        )],
        "mandatory report identities never suppress ordinary system commits"
    );
}

#[tokio::test]
async fn plain_committed_injections_preserve_role_flow_and_output_hook() {
    let session = SessionId::new("plain-injection-roles");
    let root_target = InjectionTarget {
        session_id: session.clone(),
        agent_id: root_agent_id(&session),
        execution_id: "exec-root".to_string(),
    };
    let scope = Scope::new_root(ConfigDocument::new());
    scope
        .hooks()
        .register(&hooks::FRONTEND_ON_OUTPUT_DISPLAY, 0, uppercase_output_hook)
        .expect("hook registers");
    let controller = replay_controller(&scope, None, Vec::new());
    let service: Arc<dyn SessionController> = controller;
    scope
        .register_service::<dyn SessionController>(service)
        .expect("controller registers");
    let state = Arc::new(Mutex::new(CliState::default()));
    lock(&state).focused = Some(session.clone());
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let events = EventStreams::subscribe(&scope).expect("event subscriptions");
    let mut ui = Ui::new(
        scope.clone(),
        state,
        Arc::new(DrainControl::new()),
        Box::new(PlainInjectionSurface {
            log: Arc::clone(&log),
        }),
        events,
        Arc::new(ConfigResolutionContext::new(None)),
    );
    ui.handle_event(BusEvent::UserInjectionCommitted(Arc::new(
        UserInjectionCommittedEvent {
            target: root_target.clone(),
            id: "plain-user".to_string(),
            source_id: "daemon".to_string(),
            content: "queued input".to_string(),
        },
    )))
    .await
    .expect("plain user commit processes");
    ui.handle_event(BusEvent::SystemInjectionCommitted(Arc::new(
        SystemInjectionCommittedEvent {
            target: root_target,
            id: "plain-system".to_string(),
            source_id: "daemon".to_string(),
            content: "system note".to_string(),
        },
    )))
    .await
    .expect("plain system commit processes");
    assert_eq!(
        log.lock().expect("surface lock").writes,
        vec![
            "QUEUED INPUT".to_string(),
            "[system] SYSTEM NOTE".to_string(),
        ],
        "plain live output preserves both roles and applies the output hook once"
    );
}

#[tokio::test]
async fn committed_child_injection_refreshes_selected_inspector_only_for_that_child() {
    let scope = Scope::new_root(ConfigDocument::new());
    let session = SessionId::new("inspector-injection");
    let child = AgentId::new("inspector-injection.agent-0.child-1");
    let other_child = AgentId::new("inspector-injection.agent-0.child-2");
    let scope_id = scope.id();
    let controller = replay_controller(&scope, None, Vec::new());
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        controller,
        &session,
        Arc::clone(&log),
        true,
        None,
    );
    ui.live_session_scopes.insert(
        session.clone(),
        LiveSessionScope::new(scope_id, 0),
    );
    ui.subagent_focus = Some(SubagentFocusKey {
        session_id: session.clone(),
        scope_id,
    });
    ui.subagent_focus_generation = 2;
    ui.subagent_inspector_open = true;
    ui.subagent_selected = Some(child.clone());
    let before = ui.subagent_revision;

    let child_target = InjectionTarget {
        session_id: session.clone(),
        agent_id: child,
        execution_id: "execution-child".to_string(),
    };
    ui.refresh_subagent_from_event(&BusEvent::SystemInjectionCommitted(Arc::new(
        SystemInjectionCommittedEvent {
            target: child_target.clone(),
            id: "child-system".to_string(),
            source_id: "daemon".to_string(),
            content: "child system".to_string(),
        },
    )));
    assert_eq!(
        ui.subagent_revision,
        before + 1,
        "selected inspector refreshes on a child system commit"
    );
    ui.refresh_subagent_from_event(&BusEvent::UserInjectionCommitted(Arc::new(
        UserInjectionCommittedEvent {
            target: child_target,
            id: "child-user".to_string(),
            source_id: "daemon".to_string(),
            content: "child user".to_string(),
        },
    )));
    assert_eq!(
        ui.subagent_revision,
        before + 2,
        "selected inspector refreshes on a child user commit"
    );
    ui.refresh_subagent_from_event(&BusEvent::SystemInjectionCommitted(Arc::new(
        SystemInjectionCommittedEvent {
            target: InjectionTarget {
                session_id: session.clone(),
                agent_id: other_child,
                execution_id: "execution-other".to_string(),
            },
            id: "other-child".to_string(),
            source_id: "daemon".to_string(),
            content: "other child".to_string(),
        },
    )));
    assert_eq!(
        ui.subagent_revision,
        before + 2,
        "another child's commit does not refresh the selected inspector"
    );
    ui.refresh_subagent_from_event(&BusEvent::UserInjectionCommitted(Arc::new(
        UserInjectionCommittedEvent {
            target: InjectionTarget {
                session_id: session.clone(),
                agent_id: root_agent_id(&session),
                execution_id: "execution-root".to_string(),
            },
            id: "root-user".to_string(),
            source_id: "daemon".to_string(),
            content: "root user".to_string(),
        },
    )));
    assert_eq!(
        ui.subagent_revision,
        before + 2,
        "root commit does not refresh the selected inspector"
    );
}

struct TrustNewCommand {
    spec: CommandSpec,
    feedback: CommandFeedback,
    include_extra: bool,
}

#[async_trait]
impl SharedCommand for TrustNewCommand {
    fn spec(&self) -> &CommandSpec {
        &self.spec
    }

    fn kind(&self, _invocation: &CommandInvocation) -> CommandKind {
        CommandKind::Action
    }

    fn feedback(&self) -> CommandFeedback {
        self.feedback
    }

    async fn execute(
        &self,
        scope: &Scope,
        operation: Option<OperationContext>,
        _context: &CommandContext,
        invocation: &CommandInvocation,
    ) -> CoreResult<CommandOutput> {
        let operation = operation.ok_or_else(fixture_error)?;
        let (title, directory, role) =
            rcode_command_contract::new_session_arguments(invocation);
        let controller = scope.require_service::<dyn SessionController>()?;
        let created = controller
            .create_session(
                operation.nested(),
                title,
                Vec::new(),
                BTreeMap::new(),
                directory,
                role,
            )
            .await?;
        complete_test_operation(
            scope,
            operation,
            "session.create",
            Some(operation_message_kinds::SESSION_CREATE),
            ActivityStatus::Succeeded,
            Some(created.outcome.meta.session_id.clone()),
        )
        .await?;
        let outcome = created.outcome;
        let mut output = CommandOutput::presented(
            Presentation::message(workspace_trust_notice_text(
                &outcome.workspace_trust_summary,
            )),
            false,
        );
        if self.include_extra {
            output.extra.insert(
                "created_session_id".to_string(),
                Value::String(outcome.meta.session_id.0.clone()),
            );
        }
        Ok(output)
    }
}

fn install_test_session_store(scope: &Scope) {
    let store: Arc<dyn SessionStore> = Arc::new(TestStore {
        sessions: Mutex::new(Vec::new()),
    });
    scope
        .register_service::<dyn SessionStore>(store)
        .expect("session store service registers");
}

fn trust_new_registry(
    include_extra: bool,
    feedback: CommandFeedback,
) -> Arc<CommandRegistry> {
    let registry = Arc::new(CommandRegistry::new());
    registry
        .register(Arc::new(TrustNewCommand {
            spec: rcode_command_contract::new_command_spec(),
            feedback,
            include_extra,
        }))
        .expect("trust /new command registers");
    registry
}

fn trust_write_count(log: &Arc<Mutex<SurfaceLog>>, line: &str) -> usize {
    log.lock()
        .expect("surface lock")
        .writes
        .iter()
        .filter(|write| write.as_str() == line)
        .count()
}

async fn deliver_created_on_root(
    ui: &mut Ui,
    session: &SessionMeta,
    operation_id: Option<OperationId>,
) {
    ui.handle_event(BusEvent::SessionCreated(Arc::new(SessionCreatedEvent {
        meta: session.clone(),
        scope_id: ui.scope.id(),
        operation_id,
    })))
    .await
    .expect("session.created event accepted");
}

#[tokio::test]
async fn creation_trust_create_session_order_a_focus_first_then_summary_once() {
    let scope = Scope::new_root(ConfigDocument::new());
    let controller = replay_controller(&scope, None, Vec::new());
    install_test_session_store(&scope);
    let summary = "instructions, config.shared.mcp";
    *controller
        .creation_trust_summary
        .lock()
        .expect("summary lock") = summary.to_string();
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let mut ui = replay_ui(
        &scope,
        controller.clone(),
        &SessionId::new("session-a"),
        Arc::clone(&log),
        false,
        None,
    );
    let mut presentations = scope
        .event_bus()
        .subscribe(&topics::FRONTEND_PRESENTATION, ScopeFilter::All)
        .expect("presentation topic subscribes");
    let mut messages = scope
        .event_bus()
        .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
        .expect("operation messages subscribe");

    let (gate_tx, gate_rx) = oneshot::channel();
    *controller
        .create_return_gate
        .lock()
        .expect("create gate lock") = Some(gate_rx);
    let state = Arc::clone(&ui.state);
    let operation = test_operation(&scope);
    let operation_id = operation.operation_id().clone();
    let created_id = SessionId::new("session-created-1");
    let mut create_future =
        Box::pin(ui.create_session(None, None, None, operation));

    tokio::time::timeout(WAIT, async {
        tokio::select! {
            biased;
            _ = create_future.as_mut() => panic!("direct result returned before gate release"),
            _ = async {
                while lock(&state).focused.as_ref() != Some(&created_id) {
                    tokio::task::yield_now().await;
                }
            } => {}
        }
    })
    .await
    .expect("correlated session.created focus processes before direct result return");
    assert_eq!(
        trust_write_count(&log, &workspace_trust_notice_text(summary)),
        0,
        "zero trust summary before direct result arrives"
    );

    gate_tx.send(()).expect("gate receiver alive");
    create_future.await.expect("direct create succeeds");

    let line = workspace_trust_notice_text(summary);
    assert_eq!(trust_write_count(&log, &line), 1);
    assert_eq!(
        lock(&state).focused.as_ref(),
        Some(&created_id)
    );
    {
        let log = lock(&log);
        let index = log
            .presentation_outputs
            .iter()
            .position(|(content, _)| content == &line)
            .expect("trust line presented");
        assert_eq!(log.presentation_targets[index], PresentationTarget::Message);
        assert_eq!(log.presentations[index].0.as_ref(), Some(&created_id));
    }
    let receipt = tokio::time::timeout(WAIT, messages.recv())
        .await
        .expect("creation operation.message arrives")
        .expect("operation message channel open");
    assert_eq!(receipt.payload.kind, operation_message_kinds::SESSION_CREATE);
    assert_eq!(receipt.payload.operation_id.as_ref(), Some(&operation_id));
    for extra in messages
        .drain_observer_snapshot()
        .expect("OPERATION_MESSAGE is Broadcast so observer drain returns Some")
    {
        assert_ne!(extra.payload.kind, operation_message_kinds::SESSION_CREATE);
    }

    ui.seed_and_commit_focus(&SessionId::new("session-a"))
        .await
        .expect("refocus away succeeds");
    ui.seed_and_commit_focus(&created_id)
        .await
        .expect("refocus succeeds");
    assert_eq!(
        trust_write_count(&log, &line),
        1,
        "later refocus never re-announces"
    );
    assert!(presentations
        .drain_observer_snapshot()
        .expect("FRONTEND_PRESENTATION is Broadcast so observer drain returns Some")
        .is_empty(), "no FRONTEND_PRESENTATION broadcast");
}

#[tokio::test]
async fn creation_trust_create_session_order_b_summary_first_then_focus_once() {
    let scope = Scope::new_root(ConfigDocument::new());
    let controller = replay_controller(&scope, None, Vec::new());
    install_test_session_store(&scope);
    *controller
        .created_event_mode
        .lock()
        .expect("event mode lock") = CreationEventMode::Missing;
    let summary = "all";
    *controller
        .creation_trust_summary
        .lock()
        .expect("summary lock") = summary.to_string();
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let initial = SessionId::new("session-a");
    let mut ui = replay_ui(
        &scope,
        controller,
        &initial,
        Arc::clone(&log),
        false,
        None,
    );
    let line = workspace_trust_notice_text(summary);

    ui.create_session(None, None, None, test_operation(&scope))
        .await
        .expect("direct create returns");
    let created_id = SessionId::new("session-created-1");
    assert_eq!(lock(&ui.state).focused.as_ref(), Some(&initial));
    assert!(ui.pending_creation_trust.contains_key(&created_id));
    assert_eq!(
        trust_write_count(&log, &line),
        0,
        "no summary before session.created or focus"
    );

    let created_meta = meta("session-created-1", None);
    deliver_created_on_root(&mut ui, &created_meta, None).await;
    assert_eq!(lock(&ui.state).focused.as_ref(), Some(&initial));
    assert_eq!(
        trust_write_count(&log, &line),
        0,
        "unfocused session.created alone renders nothing"
    );

    ui.seed_and_commit_focus(&created_id)
        .await
        .expect("focus target commits");
    assert_eq!(trust_write_count(&log, &line), 1);
    assert!(!ui.pending_creation_trust.contains_key(&created_id));

    ui.seed_and_commit_focus(&initial).await.expect("refocus initial");
    ui.seed_and_commit_focus(&created_id).await.expect("refocus created");
    assert_eq!(trust_write_count(&log, &line), 1);
}

#[tokio::test]
async fn new_shared_command_trust_presentation_once_with_extra_and_correlated_event() {
    for (feedback, include_extra) in [
        (CommandFeedback::Direct, true),
        (CommandFeedback::OperationMessage, false),
    ] {
        let scope = Scope::new_root(ConfigDocument::new());
        let controller = replay_controller(&scope, None, Vec::new());
        install_test_session_store(&scope);
        *controller
            .created_event_mode
            .lock()
            .expect("event mode lock") = CreationEventMode::Missing;
        let summary = "config.shared.*";
        *controller
            .creation_trust_summary
            .lock()
            .expect("summary lock") = summary.to_string();
        let registry = trust_new_registry(include_extra, feedback);
        scope
            .register_service::<CommandRegistry>(registry.clone())
            .expect("registry registers");
        let log = Arc::new(Mutex::new(SurfaceLog::default()));
        let initial = SessionId::new("session-a");
        let mut ui = replay_ui(
            &scope,
            controller,
            &initial,
            Arc::clone(&log),
            false,
            None,
        );
        ui.refresh_command_view().expect("command view refreshes");
        let mut messages = scope
            .event_bus()
            .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::All)
            .expect("operation messages subscribe");
        let prepared = registry.prepare("/new beta").expect("prepare /new");
        ui.dispatch_prepared_command(
            prepared,
            "/new".to_string(),
            registry,
            None,
            CommandConfirmation::None,
            None,
        )
        .await
        .expect("/new shared command dispatches");

        let line = workspace_trust_notice_text(summary);
        assert_eq!(
            trust_write_count(&log, &line),
            0,
            "intercepted trust presentation is never rendered immediately or before focus"
        );
        let receipt = tokio::time::timeout(WAIT, messages.recv())
            .await
            .expect("single session.create operation.message arrives")
            .expect("operation message channel open");
        assert_eq!(receipt.payload.kind, operation_message_kinds::SESSION_CREATE);
        let op_id = receipt
            .payload
            .operation_id
            .clone()
            .expect("operation message has operation id");
        for extra in messages
            .drain_observer_snapshot()
            .expect("OPERATION_MESSAGE is Broadcast so observer drain returns Some")
        {
            assert_ne!(extra.payload.kind, operation_message_kinds::SESSION_CREATE);
        }

        let created_id = SessionId::new("session-created-1");
        if include_extra {
            assert!(ui.pending_creation_trust.contains_key(&created_id));
        } else {
            assert!(ui.pending_creation_trust.is_empty());
            assert!(ui.unpaired_new_trust.contains_key(&op_id));
        }

        let created_meta = meta("session-created-1", None);
        deliver_created_on_root(
            &mut ui,
            &created_meta,
            if include_extra { None } else { Some(op_id) },
        )
        .await;
        assert_eq!(lock(&ui.state).focused.as_ref(), Some(&initial));
        assert_eq!(trust_write_count(&log, &line), 0);

        ui.seed_and_commit_focus(&created_id)
            .await
            .expect("focus commits after summary");
        assert_eq!(trust_write_count(&log, &line), 1);
        ui.seed_and_commit_focus(&initial).await.expect("refocus away");
        ui.seed_and_commit_focus(&created_id).await.expect("refocus back");
        assert_eq!(trust_write_count(&log, &line), 1);
    }
}

#[tokio::test]
async fn submit_turn_and_wait_implicit_auto_create_summary_only_when_some() {
    let scope = Scope::new_root(ConfigDocument::new());
    let controller = replay_controller(&scope, None, Vec::new());
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let session_id = SessionId::new("auto-session");
    let mut ui = replay_ui(
        &scope,
        controller.clone(),
        &session_id,
        Arc::clone(&log),
        false,
        None,
    );
    let session_scope = scope.fork();
    ui.handle_event_in_scope(
        10,
        BusEvent::SessionCreated(Arc::new(SessionCreatedEvent {
            meta: meta("auto-session", None),
            scope_id: session_scope.id(),
            operation_id: None,
        })),
        session_scope.id(),
        session_scope.lineage(),
    )
    .await
    .expect("session.created binds scope");
    ui.seed_and_commit_focus(&session_id).await.expect("focuses session");

    let turn_id = TurnId::new("turn-auto-1");
    let completed = rcode_protocol::TurnCompletedEvent {
        session_id: session_id.clone(),
        agent_id: root_agent_id(&session_id),
        turn_id: turn_id.clone(),
        status: TurnCompletionStatus::Completed,
        final_content: Some("ok".to_string()),
        error: None,
        total_usage: rcode_protocol::TokenUsage::default(),
        turn_metrics: None,
        operation_id: None,
    };
    *controller
        .turn_submit_outcome
        .lock()
        .expect("turn outcome lock") = Some(rcode_protocol::TurnSubmitResult {
        turn: completed.clone(),
        workspace_trust_summary: Some("instructions".to_string()),
    });
    lock(&ui.staged_images).insert(
        session_id.clone(),
        vec![(1, ImageInput::Bytes {
            mime_type: None,
            bytes: vec![1].into(),
        })],
    );
    ui.submit_prompt("image prompt".to_string())
        .await
        .expect("staged prompt submits");
    let outcome = tokio::time::timeout(WAIT, ui.retry_completions.recv())
        .await
        .expect("turn worker completes")
        .expect("retry channel open");
    ui.handle_retry_outcome(outcome)
        .await
        .expect("turn outcome handled");

    let line = workspace_trust_notice_text("instructions");
    assert_eq!(trust_write_count(&log, &line), 1);
    assert!(lock(&ui.staged_images).get(&session_id).is_none());

    *controller
        .turn_submit_outcome
        .lock()
        .expect("turn outcome lock") = Some(rcode_protocol::TurnSubmitResult {
        turn: rcode_protocol::TurnCompletedEvent {
            turn_id: TurnId::new("turn-existing"),
            ..completed
        },
        workspace_trust_summary: None,
    });
    lock(&ui.staged_images).insert(
        session_id.clone(),
        vec![(2, ImageInput::Bytes {
            mime_type: None,
            bytes: vec![1].into(),
        })],
    );
    ui.submit_prompt("second image".to_string())
        .await
        .expect("second staged prompt submits");
    let outcome = tokio::time::timeout(WAIT, ui.retry_completions.recv())
        .await
        .expect("second turn worker completes")
        .expect("retry channel open");
    ui.handle_retry_outcome(outcome)
        .await
        .expect("second turn outcome handled");
    assert_eq!(
        trust_write_count(&log, &line),
        1,
        "pre-existing session None summary never announces"
    );
}

#[tokio::test]
async fn creation_trust_pending_dropped_before_focus_on_close_scope_change_or_delete() {
    let scope = Scope::new_root(ConfigDocument::new());
    let controller = replay_controller(&scope, None, Vec::new());
    let log = Arc::new(Mutex::new(SurfaceLog::default()));
    let initial = SessionId::new("session-a");
    let mut ui = replay_ui(
        &scope,
        controller,
        &initial,
        Arc::clone(&log),
        false,
        None,
    );
    let line = workspace_trust_notice_text("all");

    // Close before focus: live/known but unfocused incarnation closes authoritatively.
    let close_scope = scope.fork();
    let close_id = SessionId::new("closing-unfocused");
    ui.handle_event_in_scope(
        10,
        BusEvent::SessionCreated(Arc::new(SessionCreatedEvent {
            meta: meta("closing-unfocused", None),
            scope_id: close_scope.id(),
            operation_id: None,
        })),
        close_scope.id(),
        close_scope.lineage(),
    )
    .await
    .expect("close-target session created");
    ui.record_creation_trust_summary(close_id.clone(), line.clone());
    assert!(ui.pending_creation_trust.contains_key(&close_id));
    ui.handle_event_in_scope(
        50,
        BusEvent::SessionClosed(Arc::new(SessionClosedEvent {
            session_id: close_id.clone(),
            reason: "closed before focus".to_string(),
            operation_id: None,
        })),
        close_scope.id(),
        close_scope.lineage(),
    )
    .await
    .expect("session.closed accepted");
    assert!(!ui.pending_creation_trust.contains_key(&close_id));

    // Newer lifecycle generation replacement drops old incarnation summary.
    let old_scope = scope.fork();
    let new_scope = scope.fork();
    let replaced_id = SessionId::new("replaced-session");
    ui.live_session_scopes.insert(
        replaced_id.clone(),
        LiveSessionScope::new(old_scope.id(), 10),
    );
    ui.record_creation_trust_summary(replaced_id.clone(), line.clone());
    assert!(ui.pending_creation_trust.contains_key(&replaced_id));
    ui.bind_live_session_scope(&replaced_id, new_scope.id(), 20)
        .await
        .expect("newer scope binds");
    assert!(!ui.pending_creation_trust.contains_key(&replaced_id));

    // Delete before focus removes pending entry as well.
    let delete_scope = scope.fork();
    let delete_id = SessionId::new("deleted-unfocused");
    ui.handle_event_in_scope(
        15,
        BusEvent::SessionCreated(Arc::new(SessionCreatedEvent {
            meta: meta("deleted-unfocused", None),
            scope_id: delete_scope.id(),
            operation_id: None,
        })),
        delete_scope.id(),
        delete_scope.lineage(),
    )
    .await
    .expect("delete-target session created");
    ui.record_creation_trust_summary(delete_id.clone(), line.clone());
    ui.handle_event_in_scope(
        60,
        BusEvent::SessionDeleted(Arc::new(SessionDeletedEvent {
            session_id: delete_id.clone(),
            operation_id: None,
        })),
        scope.id(),
        scope.lineage(),
    )
    .await
    .expect("session.deleted accepted");
    assert!(!ui.pending_creation_trust.contains_key(&delete_id));

    assert_eq!(trust_write_count(&log, &line), 0);

    let mut popup = CommandOutput::presented(
        Presentation::popup("[workspace] Trust: all"),
        false,
    );
    assert!(take_new_trust_presentation(&mut popup).is_none());
    assert!(popup.presentation.is_some());
}
