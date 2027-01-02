//! Canonical event/hook payloads and typed `EventTopic<T>` / `HookKey<P>` constants.
//!
//! Spec: PROTO-API-03, PROTO-API-12, CTR-EVT-02, CTR-HOOK-02

use crate::domain::is_root_agent_context;
use crate::{keys, AgentId, DialogMessage, LlmRequest, LlmResponse, Presentation};
use crate::{
    FinishReason, SessionId, SessionMeta, SubagentResult, SubagentSpawnHookRequest, TokenUsage,
};
use crate::{ContextMode, InjectionTarget, ToolCallRequest, ToolCallResult, ToolPresentation, TurnId, TurnMetricsView};
use crate::{ActivityCompletedEvent, OperationId, OperationMessage, OperationSource};
use rcode_core::{DeliveryMode, EventOwner, EventTopic, HookErrorPolicy, HookKey, Scope, ScopeId};
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::Arc;

/// Immutable process-local identity captured from the nearest inherited `agent.context` at
/// publication (`PROTO-API-03`, `CTR-EVT-01`).
///
/// The marker stays on the process-local event envelope and is never serialized.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentEventOwner {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub is_root: bool,
}

/// Projects the nearest inherited agent context into an immutable owner without retaining the
/// full context (`PROTO-API-03`, `CTR-EVT-01`).
fn capture_agent_event_owner(scope: &Scope) -> Option<EventOwner> {
    let context = scope.get_inherited(&keys::AGENT_CONTEXT).ok().flatten()?;
    let is_root = is_root_agent_context(&context);
    Some(Arc::new(AgentEventOwner {
        session_id: context.session_id,
        agent_id: context.agent_id,
        is_root,
    }))
}

// --- Event Payloads ---

/// Published when a new concurrent session and its scope tree are created.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionCreatedEvent {
    pub meta: SessionMeta,
    pub scope_id: ScopeId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<OperationId>,
}

/// Published when a session is closed and its scope tree cancelled/drained.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionClosedEvent {
    pub session_id: SessionId,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<OperationId>,
}

/// Published after stored session data is successfully deleted.
///
/// Spec: PROTO-API-03, CTR-EVT-02
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionDeletedEvent {
    pub session_id: SessionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<OperationId>,
}

/// Published when session metadata is updated.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionMetadataUpdatedEvent {
    pub meta: SessionMeta,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<OperationId>,
}

/// Root-scoped post-commit notification for one real workspace relocation.
///
/// `workspace_id` is the preserved storage UUID; never emitted for no-op, failed or cancelled
/// moves.
///
/// Spec: PROTO-API-03, PROTO-API-15
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceMovedEvent {
    pub operation_id: OperationId,
    pub source_directory: PathBuf,
    pub destination_directory: PathBuf,
    pub workspace_id: String,
}

/// Root-scoped post-commit notification for one real cross-workspace session move.
///
/// Directories are canonical workspace directories; never emitted for no-op, failed or cancelled
/// moves.
///
/// Spec: PROTO-API-03, PROTO-API-15
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionMovedEvent {
    pub operation_id: OperationId,
    pub source_directory: PathBuf,
    pub destination_directory: PathBuf,
    pub session_id: SessionId,
}

/// Published when any frontend submits user input to a session.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnSubmittedEvent {
    pub session_id: SessionId,
    pub turn_id: TurnId,
    pub input: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub images: Vec<crate::ImageInput>,
    pub source_frontend: String,
    #[serde(skip)]
    pub source: OperationSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<OperationId>,
}

/// Published when turn execution begins under a pinned configuration snapshot.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnStartedEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub config_version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<OperationId>,
}

/// Terminal outcome of one turn or subagent run.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnCompletionStatus {
    Completed,
    ShortCircuited,
    Cancelled,
    MaxIterationsReached,
    Failed,
}

/// Published when a turn finishes, regardless of outcome.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnCompletedEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub status: TurnCompletionStatus,
    pub final_content: Option<String>,
    pub error: Option<String>,
    pub total_usage: TokenUsage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_metrics: Option<TurnMetricsView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<OperationId>,
}

/// Value-free lifecycle status of one live turn-injection queue entry or execution.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnInjectionStatus {
    Opened,
    Queued,
    Interrupting,
    Inserting,
    Inserted,
    Removed,
    Failed,
    Closed,
}

/// Value-free lifecycle hint for one live execution's injection queue.
///
/// Entry transitions identify the entry and trusted origin; open/close identify only the
/// execution. Never includes message text.
///
/// Spec: PROTO-API-03, PROTO-API-06
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnInjectionUpdatedEvent {
    pub target: InjectionTarget,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_id: Option<String>,
    pub status: TurnInjectionStatus,
}

/// Committed user injection content after a successful append, before the next model request.
///
/// Publish once per committed user entry. Pending, withdrawn, failed, or system content is never
/// represented by this event. Consumers deduplicate by target and ID.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UserInjectionCommittedEvent {
    pub target: InjectionTarget,
    pub id: String,
    pub source_id: String,
    pub content: String,
}

/// Committed ordinary system injection content after durable append, before the next model
/// request.
///
/// Publish once per committed ordinary system entry. Pending, withdrawn, failed, mandatory report,
/// or user content is never represented by this event. Consumers deduplicate by target and ID.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SystemInjectionCommittedEvent {
    pub target: InjectionTarget,
    pub id: String,
    pub source_id: String,
    pub content: String,
}

/// Published when a child subagent scope is forked under its parent.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentSpawnedEvent {
    pub session_id: SessionId,
    pub parent_agent_id: AgentId,
    pub child_agent_id: AgentId,
    pub depth: u32,
    pub context_mode: ContextMode,
    pub task_summary: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<OperationId>,
}

/// Published when a subagent finishes with its final output and token summary.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentCompletedEvent {
    pub session_id: SessionId,
    pub parent_agent_id: AgentId,
    pub child_agent_id: AgentId,
    pub status: TurnCompletionStatus,
    pub output: String,
    pub total_usage: TokenUsage,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_metrics: Option<TurnMetricsView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<OperationId>,
}

/// Scoped asynchronous coordination message between agents.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentMailboxMessage {
    pub message_id: crate::MessageId,
    pub session_id: SessionId,
    pub from: AgentId,
    pub to: AgentId,
    pub kind: String,
    pub body: String,
}

/// Published when a request is dispatched to a resolved `LlmProvider`.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmRequestSentEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub provider: String,
    pub model: String,
    pub message_count: usize,
    pub tool_count: usize,
}

/// Published for each incremental streamed answer-text delta from a provider.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmResponseChunkEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub llm_call_id: Option<u64>,
    pub turn_id: TurnId,
    pub delta: String,
}

/// Published for each incremental streamed provider-thinking delta, separate from answer text.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmThinkingChunkEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub delta: String,
}

/// Published when a single LLM call is assembled.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmResponseCompletedEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub llm_call_id: Option<u64>,
    pub message: DialogMessage,
    pub finish_reason: FinishReason,
    pub usage: TokenUsage,
}

/// Published when an LLM request or stream fails or is cancelled.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmErrorEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub provider: String,
    pub message: String,
    pub retryable: bool,
}

/// Observational notice that a batch of tool calls began executing.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolBatchRequestedEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub batch_id: String,
    pub calls: Vec<ToolCallRequest>,
}

/// Observational notice that one tool invocation started.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCallStartedEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub call: ToolCallRequest,
}

/// Optional incremental stdout/stderr chunk from a running tool.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolOutputChunkEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub call_id: String,
    /// `"stdout"` or `"stderr"`.
    pub stream: String,
    pub chunk: String,
}

/// Identifies which component owns user-facing feedback for a completed tool call.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ToolFeedback {
    #[default]
    Standard,
    Delegated,
}

/// Observational notice that one tool invocation completed.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCallCompletedEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub result: ToolCallResult,
    pub duration_ms: u64,
    #[serde(skip)]
    pub feedback: ToolFeedback,
}

/// Observational notice carrying a checked canonical local path visited on success.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolFileVisitedEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub call_id: String,
    pub path: std::path::PathBuf,
}

/// Observational notice carrying ordered results after a batch finishes.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolBatchCompletedEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub batch_id: String,
    /// Ordered 1:1 with the original `ToolBatchRequestedEvent::calls`.
    pub results: Vec<ToolCallResult>,
}

/// Arbitrary user-visible notice or formatted output targeting a session.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrontendOutputDisplayEvent {
    pub session_id: Option<SessionId>,
    pub content: String,
    pub is_stream_chunk: bool,
}
/// A formatted message or popup explicitly directed to one session.
///
/// Spec: PROTO-API-03, PROTO-API-08, PROTO-API-09
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrontendPresentationEvent {
    pub session_id: SessionId,
    pub presentation: Presentation,
}

/// Status bar item refresh notification (`PROTO-API-09`).
///
/// Spec: PROTO-API-03, PROTO-API-09
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusBarUpdatedEvent {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
}
/// Public metadata-only update for one committed provider model catalog.
///
/// Spec: PROTO-API-03, CTR-EVT-02
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelCatalogUpdatedEvent {
    /// Configured provider instance ID, not the adapter kind.
    pub provider_id: String,
    pub generation: u64,
    pub count: u64,
}


// --- Hook Payloads ---

/// `session.before_turn` payload; may normalize, enrich, or short-circuit the input.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone)]
pub struct TurnInputHookPayload {
    pub session_id: SessionId,
    pub turn_id: TurnId,
    pub input: String,
    pub short_circuit_reply: Option<String>,
}

/// `session.after_turn` payload.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone)]
pub struct TurnCompleteHookPayload {
    pub event: TurnCompletedEvent,
}

/// `agent.before_subagent_spawn` payload; hooks may set `deny_reason` to reject the spawn.
///
/// The request name is optional only for a legacy unnamed resume; fresh launches require a
/// nonblank name before and after hooks.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone)]
pub struct SubagentSpawnHookPayload {
    pub request: SubagentSpawnHookRequest,
    pub deny_reason: Option<String>,
}

/// `agent.after_subagent_complete` payload.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone)]
pub struct SubagentResultHookPayload {
    pub result: SubagentResult,
}

/// `llm.before_request` payload; hooks may replace the request or short-circuit the call.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone)]
pub struct LlmRequestHookPayload {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub request: LlmRequest,
    pub short_circuit_response: Option<LlmResponse>,
}

/// `llm.after_response` payload.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone)]
pub struct LlmResponseHookPayload {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub response: LlmResponse,
}

/// `llm.on_error` payload.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone)]
pub struct LlmErrorHookPayload {
    pub event: LlmErrorEvent,
}

/// `tool.before_execute` payload; hooks may deny execution by short-circuiting with a result.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone)]
pub struct ToolExecuteHookPayload {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub call: ToolCallRequest,
    pub short_circuit_result: Option<ToolCallResult>,
}

/// `tool.after_execute` payload; hooks may redact or post-process the result.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone)]
pub struct ToolResultHookPayload {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub result: ToolCallResult,
}

/// `tool.on_error` payload.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone)]
pub struct ToolErrorHookPayload {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub call_id: String,
    pub tool_name: String,
    pub error: String,
}

/// `frontend.on_output_display` payload.
///
/// Spec: PROTO-API-03
#[derive(Debug, Clone)]
pub struct FrontendOutputHookPayload {
    pub session_id: Option<SessionId>,
    pub content: String,
    pub is_stream_chunk: bool,
}

/// Canonical typed event topics (`CTR-EVT-02`).
///
/// Spec: PROTO-API-03
pub mod topics {
    use super::*;

    pub const SESSION_CREATED: EventTopic<SessionCreatedEvent> =
        EventTopic::new("session.created", DeliveryMode::Reliable);
    pub const SESSION_CLOSED: EventTopic<SessionClosedEvent> =
        EventTopic::new("session.closed", DeliveryMode::Reliable);
    pub const SESSION_DELETED: EventTopic<SessionDeletedEvent> =
        EventTopic::new("session.deleted", DeliveryMode::Reliable);
    pub const SESSION_METADATA_UPDATED: EventTopic<SessionMetadataUpdatedEvent> =
        EventTopic::new("session.metadata_updated", DeliveryMode::Reliable);
    pub const WORKSPACE_MOVED: EventTopic<WorkspaceMovedEvent> =
        EventTopic::new("workspace.moved", DeliveryMode::Broadcast);
    pub const SESSION_MOVED: EventTopic<SessionMovedEvent> =
        EventTopic::new("session.moved", DeliveryMode::Broadcast);
    pub const SESSION_TURN_SUBMITTED: EventTopic<TurnSubmittedEvent> =
        EventTopic::new("session.turn.submitted", DeliveryMode::Reliable);
    pub const SESSION_TURN_STARTED: EventTopic<TurnStartedEvent> =
        EventTopic::new("session.turn.started", DeliveryMode::Broadcast)
            .with_owner_capture(capture_agent_event_owner);
    pub const SESSION_TURN_COMPLETED: EventTopic<TurnCompletedEvent> =
        EventTopic::new("session.turn.completed", DeliveryMode::Reliable)
            .with_owner_capture(capture_agent_event_owner);
    pub const TURN_INJECTION_UPDATED: EventTopic<TurnInjectionUpdatedEvent> =
        EventTopic::new("turn.injection.updated", DeliveryMode::Broadcast);
    pub const TURN_INJECTION_USER_COMMITTED: EventTopic<UserInjectionCommittedEvent> =
        EventTopic::new("turn.injection.user_committed", DeliveryMode::Reliable);
    pub const TURN_INJECTION_SYSTEM_COMMITTED: EventTopic<SystemInjectionCommittedEvent> =
        EventTopic::new("turn.injection.system_committed", DeliveryMode::Reliable);
    pub const AGENT_SUBAGENT_SPAWNED: EventTopic<SubagentSpawnedEvent> =
        EventTopic::new("agent.subagent.spawned", DeliveryMode::Reliable);
    pub const AGENT_SUBAGENT_COMPLETED: EventTopic<SubagentCompletedEvent> =
        EventTopic::new("agent.subagent.completed", DeliveryMode::Reliable);
    pub const AGENT_MAILBOX_MESSAGE: EventTopic<AgentMailboxMessage> =
        EventTopic::new("agent.mailbox.message", DeliveryMode::Reliable);
    pub const LLM_REQUEST_SENT: EventTopic<LlmRequestSentEvent> =
        EventTopic::new("llm.request.sent", DeliveryMode::Broadcast);
    pub const LLM_RESPONSE_CHUNK: EventTopic<LlmResponseChunkEvent> =
        EventTopic::new("llm.response.chunk", DeliveryMode::Broadcast)
            .with_owner_capture(capture_agent_event_owner);
    pub const LLM_THINKING_CHUNK: EventTopic<LlmThinkingChunkEvent> =
        EventTopic::new("llm.thinking.chunk", DeliveryMode::Broadcast)
            .with_owner_capture(capture_agent_event_owner);
    pub const LLM_RESPONSE_COMPLETED: EventTopic<LlmResponseCompletedEvent> =
        EventTopic::new("llm.response.completed", DeliveryMode::Broadcast)
            .with_owner_capture(capture_agent_event_owner);
    pub const LLM_ERROR: EventTopic<LlmErrorEvent> =
        EventTopic::new("llm.error", DeliveryMode::Broadcast)
            .with_owner_capture(capture_agent_event_owner);
    pub const TOOL_BATCH_REQUESTED: EventTopic<ToolBatchRequestedEvent> =
        EventTopic::new("tool.batch.requested", DeliveryMode::Broadcast);
    pub const TOOL_PRESENTATION_STARTED: EventTopic<ToolPresentation> =
        EventTopic::new("tool.presentation.started", DeliveryMode::Broadcast)
            .with_owner_capture(capture_agent_event_owner);
    pub const TOOL_PRESENTATION_UPDATED: EventTopic<ToolPresentation> =
        EventTopic::new("tool.presentation.updated", DeliveryMode::Broadcast)
            .with_owner_capture(capture_agent_event_owner);
    pub const TOOL_PRESENTATION_COMPLETED: EventTopic<ToolPresentation> =
        EventTopic::new("tool.presentation.completed", DeliveryMode::Broadcast)
            .with_owner_capture(capture_agent_event_owner);
    pub const TOOL_CALL_STARTED: EventTopic<ToolCallStartedEvent> =
        EventTopic::new("tool.call.started", DeliveryMode::Broadcast);
    pub const TOOL_CALL_OUTPUT_CHUNK: EventTopic<ToolOutputChunkEvent> =
        EventTopic::new("tool.call.output_chunk", DeliveryMode::Broadcast);
    pub const TOOL_CALL_COMPLETED: EventTopic<ToolCallCompletedEvent> =
        EventTopic::new("tool.call.completed", DeliveryMode::Broadcast);
    pub const TOOL_FILE_VISITED: EventTopic<ToolFileVisitedEvent> =
        EventTopic::new("tool.file_visited", DeliveryMode::Broadcast);
    pub const TOOL_BATCH_COMPLETED: EventTopic<ToolBatchCompletedEvent> =
        EventTopic::new("tool.batch.completed", DeliveryMode::Broadcast);
    pub const FRONTEND_OUTPUT_DISPLAY: EventTopic<FrontendOutputDisplayEvent> =
        EventTopic::new("frontend.output.display", DeliveryMode::Broadcast);
    pub const FRONTEND_PRESENTATION: EventTopic<FrontendPresentationEvent> =
        EventTopic::new("frontend.presentation", DeliveryMode::Broadcast);
    pub const STATUS_BAR_UPDATED: EventTopic<StatusBarUpdatedEvent> =
        EventTopic::new("status_bar.updated", DeliveryMode::Broadcast);
    pub const ACTIVITY_COMPLETED: EventTopic<ActivityCompletedEvent> =
        EventTopic::new("activity.completed", DeliveryMode::Broadcast);
    pub const OPERATION_MESSAGE: EventTopic<OperationMessage> =
        EventTopic::new("operation.message", DeliveryMode::Broadcast);
    pub const MODELS_UPDATED: EventTopic<ModelCatalogUpdatedEvent> =
        EventTopic::new("models.updated", DeliveryMode::Broadcast);
}

/// Canonical typed hooks (`CTR-HOOK-02`).
///
/// Spec: PROTO-API-03
pub mod hooks {
    use super::*;

    pub const SESSION_BEFORE_TURN: HookKey<TurnInputHookPayload> =
        HookKey::new("session.before_turn", HookErrorPolicy::FailFast);
    pub const SESSION_AFTER_TURN: HookKey<TurnCompleteHookPayload> =
        HookKey::new("session.after_turn", HookErrorPolicy::IsolateAndLog);
    pub const AGENT_BEFORE_SUBAGENT_SPAWN: HookKey<SubagentSpawnHookPayload> =
        HookKey::new("agent.before_subagent_spawn", HookErrorPolicy::FailFast);
    pub const AGENT_AFTER_SUBAGENT_COMPLETE: HookKey<SubagentResultHookPayload> =
        HookKey::new("agent.after_subagent_complete", HookErrorPolicy::IsolateAndLog);
    pub const LLM_BEFORE_REQUEST: HookKey<LlmRequestHookPayload> =
        HookKey::new("llm.before_request", HookErrorPolicy::FailFast);
    pub const LLM_AFTER_RESPONSE: HookKey<LlmResponseHookPayload> =
        HookKey::new("llm.after_response", HookErrorPolicy::FailFast);
    pub const LLM_ON_ERROR: HookKey<LlmErrorHookPayload> =
        HookKey::new("llm.on_error", HookErrorPolicy::IsolateAndLog);
    pub const TOOL_BEFORE_EXECUTE: HookKey<ToolExecuteHookPayload> =
        HookKey::new("tool.before_execute", HookErrorPolicy::FailFast);
    pub const TOOL_AFTER_EXECUTE: HookKey<ToolResultHookPayload> =
        HookKey::new("tool.after_execute", HookErrorPolicy::FailFast);
    pub const TOOL_ON_ERROR: HookKey<ToolErrorHookPayload> =
        HookKey::new("tool.on_error", HookErrorPolicy::IsolateAndLog);
    pub const FRONTEND_ON_OUTPUT_DISPLAY: HookKey<FrontendOutputHookPayload> =
        HookKey::new("frontend.on_output_display", HookErrorPolicy::IsolateAndLog);
}
