# Shared Domain Protocol Specification (`rcode-protocol`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `PROTO`

## Purpose

`rcode-protocol` (`protocol/`) is a thin, zero-I/O shared core domain protocol crate sitting between `rcode-core` and extensions (`extensions/*`, `user_extensions/*`). It defines frozen core domain identifiers, extensible conversation/tool/LLM/session/subagent DTOs (`extra` slots), shared `Services` trait/registry contracts, and compile-time typed `StateKey`/`HookKey`/`EventTopic` constants — allowing all 8 official extensions and arbitrary user extensions to interoperate cleanly with zero sibling coupling (`DIR-INV-02`, `ARCH-INV-01`, `ARCH-INV-02`). New independent feature domains MAY publish separate thin `*-contract` crates (`CTR-API-04`, `ARCH-DEC-09`) instead of editing `rcode-protocol`.

## Responsibilities

- **Domain Identifiers & Extensible DTOs (`PROTO-API-01`)**: Strongly typed IDs (`SessionId`, `AgentId`, `TurnId`), conversation messages (`Role`, `DialogMessage`, `TokenUsage`, `FinishReason`), structured JSON tool calls (`ToolCallRequest`, `ToolCallResult`), session metadata, subagent descriptors, and workspace policies — with `extra: serde_json::Map<String, Value>` extension slots on core extensible DTOs so new features persist and pass custom metadata without modifying `rcode-protocol`.
- **Typed `StateKey<T>` Constants, `ArtifactStore`, & `AgentMailbox` (`PROTO-API-02`)**: Canonical domain state keys matching `CTR-API-03`, thread-safe `ArtifactStore` for `ContextMode::SharedWorkspace` subagents, and bounded per-agent `AgentMailbox`.
- **Typed `EventTopic<T>`, `HookKey<P>`, & Canonical Payloads (`PROTO-API-03`)**: Canonical compile-time typed topic/hook constants and payload structs matching `CTR-EVT-02` and `CTR-HOOK-02`.
- **Tool Contract, Registry, & `ToolExecutor` (`PROTO-API-04`)**: Structured JSON `ParameterSchema`, `ToolDefinition`, async `Tool` trait, thread-safe `ToolRegistry` (supporting narrowed view filtering for subagents), and `ToolExecutor` service trait executing tool batches directly under the caller's `&Scope`.
- **LLM Provider Contract & Registry (`PROTO-API-05`)**: `LlmRequest`, `LlmStreamEvent`, `LlmResponse`, async `LlmProvider` trait, and thread-safe `ProviderRegistry` (supporting registration, hot upsert, and removal).
- **Session Store, Session Controller, & Subagent Spawner Traits (`PROTO-API-06`)**: Async `SessionStore`, `SessionController`, and `SubagentSpawner` traits so storage backends, frontends, and tools/user extensions never couple to `rcode-agent-runtime` or `rcode-session-store`.
- **Read-Only Metrics Contract (`PROTO-API-07`)**: `AgentMetrics` DTO and read-only `MetricsReader` service trait so frontends and user extensions can query live observability metrics without depending on `rcode-observability`.

## Public Contract

Cross-cutting primitives (`CoreError`, `CoreResult`, `Scope`, `ScopeId`, `StateKey<T>`, `HookKey<P>`, `EventTopic<T>`, `DeliveryMode`, `HookErrorPolicy`) are owned by `rcode-core` (`CORE-API-01..07`) and `contracts.spec.md`.

### API Surface

- **`PROTO-API-01` (Domain Identifiers & Core DTOs)**: All structs below are plain serializable data types with public fields and ergonomic constructors (`new(...)`), without `#[non_exhaustive]` on internal protocol DTOs that external extensions must construct directly (or with explicit constructors where `#[non_exhaustive]` is used — all fields and constructors are specified below).

```rust
// Spec: PROTO-API-01
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SessionId(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AgentId(pub String);

#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TurnId(pub String);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Role {
    System,
    User,
    Assistant,
    Tool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCallRequest {
    pub id: String,
    pub name: String,
    /// Structured JSON object arguments validated against `ToolDefinition::parameters`.
    pub arguments: serde_json::Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCallResult {
    pub call_id: String,
    pub name: String,
    pub output: String,
    pub is_error: bool,
    pub truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DialogMessage {
    pub role: Role,
    pub content: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tool_calls: Vec<ToolCallRequest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    pub timestamp_ms: u64,
    /// Open extension slot for future features (e.g., reasoning traces, attachments, custom tags) without editing `rcode-protocol`.
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
}

impl DialogMessage {
    pub fn system(content: impl Into<String>, timestamp_ms: u64) -> Self;
    pub fn user(content: impl Into<String>, timestamp_ms: u64) -> Self;
    pub fn assistant(content: impl Into<String>, tool_calls: Vec<ToolCallRequest>, timestamp_ms: u64) -> Self;
    pub fn tool_result(result: &ToolCallResult, timestamp_ms: u64) -> Self;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FinishReason {
    Stop,
    ToolCalls,
    MaxTokens,
    Cancelled,
    Error,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextMode {
    /// Clean empty history seeded only with the subagent's task prompt.
    Isolated,
    /// Point-in-time snapshot clone of the parent agent's message history; subsequent writes diverge.
    ForkedSnapshot,
    /// Isolated history plus read/append access to the ancestor Session's shared `ArtifactStore`.
    SharedWorkspace,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionMeta {
    pub session_id: SessionId,
    pub title: Option<String>,
    pub created_at_ms: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub metadata: std::collections::BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentContextState {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub parent_agent_id: Option<AgentId>,
    pub depth: u32,
    pub context_mode: ContextMode,
    /// Optional narrowed allowlist of tool names; `None` inherits parent's effective allowlist.
    pub allowed_tools: Option<Vec<String>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnState {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub iteration: u32,
    pub provider: String,
    pub model: String,
    pub started_at_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspacePolicy {
    pub workspace_root: std::path::PathBuf,
    pub default_timeout_ms: u64,
    pub max_output_bytes: usize,
    /// Empty vector means deny-by-default (no shell commands allowed).
    pub allowed_commands: Vec<String>,
}

impl WorkspacePolicy {
    /// Returns a strictly narrower policy for child scopes (caps timeout/output, intersects allowed_commands,
    /// and rejects workspace_root escapes outside `self.workspace_root`).
    pub fn narrow(&self, requested: &WorkspacePolicy) -> rcode_core::CoreResult<WorkspacePolicy>;
}
```

- **`PROTO-API-02` (Typed `StateKey<T>` Constants, `ArtifactStore`, & `AgentMailbox`)**: Matches `CTR-API-03`.
```rust
// Spec: PROTO-API-02
use rcode_core::StateKey;
use std::sync::{Arc, RwLock};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactEntry {
    pub key: String,
    pub author: AgentId,
    pub content: String,
    pub created_at_ms: u64,
}

/// Thread-safe append/versioned collaborative store for `ContextMode::SharedWorkspace` subagents.
#[derive(Default)]
pub struct ArtifactStore {
    entries: RwLock<std::collections::HashMap<String, Vec<ArtifactEntry>>>,
}

impl ArtifactStore {
    pub fn new() -> Self;
    pub fn append(&self, entry: ArtifactEntry);
    pub fn latest(&self, key: &str) -> Option<ArtifactEntry>;
    pub fn history(&self, key: &str) -> Vec<ArtifactEntry>;
    pub fn keys(&self) -> Vec<String>;
}

/// Thread-safe bounded FIFO inbox stored per `AgentContext Scope` for `agent.mailbox.message` delivery.
pub struct AgentMailbox { /* Mutex<VecDeque<AgentMailboxMessage>> + max_capacity */ }

impl AgentMailbox {
    pub fn new(max_capacity: usize) -> Self;
    /// Appends a message; if full, drops the oldest unread message and returns `true` to signal overflow.
    pub fn push(&self, msg: AgentMailboxMessage) -> bool;
    /// Drains all currently queued messages in FIFO order.
    pub fn drain_all(&self) -> Vec<AgentMailboxMessage>;
    pub fn len(&self) -> usize;
    pub fn is_empty(&self) -> bool;
}

pub mod keys {
    use super::*;

    pub const SESSION_META: StateKey<SessionMeta> = StateKey::new("session.meta");
    pub const AGENT_CONTEXT: StateKey<AgentContextState> = StateKey::new("agent.context");
    pub const TURN_STATE: StateKey<TurnState> = StateKey::new("turn.state");
    pub const WORKSPACE_POLICY: StateKey<WorkspacePolicy> = StateKey::new("workspace.policy");
    pub const SHARED_ARTIFACTS: StateKey<Arc<ArtifactStore>> = StateKey::new("shared.artifacts");
    pub const AGENT_MAILBOX: StateKey<Arc<AgentMailbox>> = StateKey::new("agent.mailbox");
}
```

- **`PROTO-API-03` (Typed `EventTopic<T>`, `HookKey<P>`, & Payloads)**: Mirrors `CTR-EVT-02` and `CTR-HOOK-02` with compile-time payload binding.

```rust
// Spec: PROTO-API-03
use rcode_core::{DeliveryMode, EventTopic, HookErrorPolicy, HookKey};

// --- Event Payloads ---
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionCreatedEvent { pub meta: SessionMeta, pub scope_id: rcode_core::ScopeId }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionClosedEvent { pub session_id: SessionId, pub reason: String }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnSubmittedEvent {
    pub session_id: SessionId,
    pub turn_id: TurnId,
    pub input: String,
    pub source_frontend: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnStartedEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub config_version: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnCompletionStatus { Completed, ShortCircuited, Cancelled, MaxIterationsReached, Failed }

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnCompletedEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub status: TurnCompletionStatus,
    pub final_content: Option<String>,
    pub error: Option<String>,
    pub total_usage: TokenUsage,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentSpawnedEvent {
    pub session_id: SessionId,
    pub parent_agent_id: AgentId,
    pub child_agent_id: AgentId,
    pub depth: u32,
    pub context_mode: ContextMode,
    pub task_summary: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentCompletedEvent {
    pub session_id: SessionId,
    pub parent_agent_id: AgentId,
    pub child_agent_id: AgentId,
    pub status: TurnCompletionStatus,
    pub output: String,
    pub total_usage: TokenUsage,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentMailboxMessage {
    pub session_id: SessionId,
    pub from: AgentId,
    pub to: AgentId,
    pub kind: String,
    pub body: String,
}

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmResponseChunkEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub delta: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmResponseCompletedEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub message: DialogMessage,
    pub finish_reason: FinishReason,
    pub usage: TokenUsage,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmErrorEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub provider: String,
    pub message: String,
    pub retryable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolBatchRequestedEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub batch_id: String,
    pub calls: Vec<ToolCallRequest>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCallStartedEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub call: ToolCallRequest,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolOutputChunkEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub call_id: String,
    pub stream: String, // "stdout" | "stderr"
    pub chunk: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolCallCompletedEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub result: ToolCallResult,
    pub duration_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolBatchCompletedEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub batch_id: String,
    /// Ordered 1:1 with the original `ToolBatchRequestedEvent::calls`.
    pub results: Vec<ToolCallResult>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrontendOutputDisplayEvent {
    pub session_id: Option<SessionId>,
    pub content: String,
    pub is_stream_chunk: bool,
}

// --- Hook Payloads ---
#[derive(Debug, Clone)]
pub struct TurnInputHookPayload {
    pub session_id: SessionId,
    pub turn_id: TurnId,
    pub input: String,
    pub short_circuit_reply: Option<String>,
}

#[derive(Debug, Clone)]
pub struct TurnCompleteHookPayload {
    pub event: TurnCompletedEvent,
}

#[derive(Debug, Clone)]
pub struct SubagentSpawnHookPayload {
    pub request: SubagentSpec,
    pub deny_reason: Option<String>,
}

#[derive(Debug, Clone)]
pub struct SubagentResultHookPayload {
    pub result: SubagentResult,
}

#[derive(Debug, Clone)]
pub struct LlmRequestHookPayload {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub request: LlmRequest,
    pub short_circuit_response: Option<LlmResponse>,
}

#[derive(Debug, Clone)]
pub struct LlmResponseHookPayload {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub response: LlmResponse,
}

#[derive(Debug, Clone)]
pub struct LlmErrorHookPayload {
    pub event: LlmErrorEvent,
}

#[derive(Debug, Clone)]
pub struct ToolExecuteHookPayload {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub call: ToolCallRequest,
    pub short_circuit_result: Option<ToolCallResult>,
}

#[derive(Debug, Clone)]
pub struct ToolResultHookPayload {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub result: ToolCallResult,
}

#[derive(Debug, Clone)]
pub struct ToolErrorHookPayload {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub call_id: String,
    pub tool_name: String,
    pub error: String,
}

#[derive(Debug, Clone)]
pub struct FrontendOutputHookPayload {
    pub session_id: Option<SessionId>,
    pub content: String,
    pub is_stream_chunk: bool,
}

pub mod topics {
    use super::*;
    pub const SESSION_CREATED: EventTopic<SessionCreatedEvent> = EventTopic::new("session.created", DeliveryMode::Reliable);
    pub const SESSION_CLOSED: EventTopic<SessionClosedEvent> = EventTopic::new("session.closed", DeliveryMode::Reliable);
    pub const SESSION_TURN_SUBMITTED: EventTopic<TurnSubmittedEvent> = EventTopic::new("session.turn.submitted", DeliveryMode::Reliable);
    pub const SESSION_TURN_STARTED: EventTopic<TurnStartedEvent> = EventTopic::new("session.turn.started", DeliveryMode::Broadcast);
    pub const SESSION_TURN_COMPLETED: EventTopic<TurnCompletedEvent> = EventTopic::new("session.turn.completed", DeliveryMode::Reliable);
    pub const AGENT_SUBAGENT_SPAWNED: EventTopic<SubagentSpawnedEvent> = EventTopic::new("agent.subagent.spawned", DeliveryMode::Reliable);
    pub const AGENT_SUBAGENT_COMPLETED: EventTopic<SubagentCompletedEvent> = EventTopic::new("agent.subagent.completed", DeliveryMode::Reliable);
    pub const AGENT_MAILBOX_MESSAGE: EventTopic<AgentMailboxMessage> = EventTopic::new("agent.mailbox.message", DeliveryMode::Reliable);
    pub const LLM_REQUEST_SENT: EventTopic<LlmRequestSentEvent> = EventTopic::new("llm.request.sent", DeliveryMode::Broadcast);
    pub const LLM_RESPONSE_CHUNK: EventTopic<LlmResponseChunkEvent> = EventTopic::new("llm.response.chunk", DeliveryMode::Broadcast);
    pub const LLM_RESPONSE_COMPLETED: EventTopic<LlmResponseCompletedEvent> = EventTopic::new("llm.response.completed", DeliveryMode::Broadcast);
    pub const LLM_ERROR: EventTopic<LlmErrorEvent> = EventTopic::new("llm.error", DeliveryMode::Broadcast);
    pub const TOOL_BATCH_REQUESTED: EventTopic<ToolBatchRequestedEvent> = EventTopic::new("tool.batch.requested", DeliveryMode::Broadcast);
    pub const TOOL_CALL_STARTED: EventTopic<ToolCallStartedEvent> = EventTopic::new("tool.call.started", DeliveryMode::Broadcast);
    pub const TOOL_CALL_OUTPUT_CHUNK: EventTopic<ToolOutputChunkEvent> = EventTopic::new("tool.call.output_chunk", DeliveryMode::Broadcast);
    pub const TOOL_CALL_COMPLETED: EventTopic<ToolCallCompletedEvent> = EventTopic::new("tool.call.completed", DeliveryMode::Broadcast);
    pub const TOOL_BATCH_COMPLETED: EventTopic<ToolBatchCompletedEvent> = EventTopic::new("tool.batch.completed", DeliveryMode::Broadcast);
    pub const FRONTEND_OUTPUT_DISPLAY: EventTopic<FrontendOutputDisplayEvent> = EventTopic::new("frontend.output.display", DeliveryMode::Broadcast);
}

pub mod hooks {
    use super::*;
    pub const SESSION_BEFORE_TURN: HookKey<TurnInputHookPayload> = HookKey::new("session.before_turn", HookErrorPolicy::FailFast);
    pub const SESSION_AFTER_TURN: HookKey<TurnCompleteHookPayload> = HookKey::new("session.after_turn", HookErrorPolicy::IsolateAndLog);
    pub const AGENT_BEFORE_SUBAGENT_SPAWN: HookKey<SubagentSpawnHookPayload> = HookKey::new("agent.before_subagent_spawn", HookErrorPolicy::FailFast);
    pub const AGENT_AFTER_SUBAGENT_COMPLETE: HookKey<SubagentResultHookPayload> = HookKey::new("agent.after_subagent_complete", HookErrorPolicy::IsolateAndLog);
    pub const LLM_BEFORE_REQUEST: HookKey<LlmRequestHookPayload> = HookKey::new("llm.before_request", HookErrorPolicy::FailFast);
    pub const LLM_AFTER_RESPONSE: HookKey<LlmResponseHookPayload> = HookKey::new("llm.after_response", HookErrorPolicy::FailFast);
    pub const LLM_ON_ERROR: HookKey<LlmErrorHookPayload> = HookKey::new("llm.on_error", HookErrorPolicy::IsolateAndLog);
    pub const TOOL_BEFORE_EXECUTE: HookKey<ToolExecuteHookPayload> = HookKey::new("tool.before_execute", HookErrorPolicy::FailFast);
    pub const TOOL_AFTER_EXECUTE: HookKey<ToolResultHookPayload> = HookKey::new("tool.after_execute", HookErrorPolicy::FailFast);
    pub const TOOL_ON_ERROR: HookKey<ToolErrorHookPayload> = HookKey::new("tool.on_error", HookErrorPolicy::IsolateAndLog);
    pub const FRONTEND_ON_OUTPUT_DISPLAY: HookKey<FrontendOutputHookPayload> = HookKey::new("frontend.on_output_display", HookErrorPolicy::IsolateAndLog);
}
```

- **`PROTO-API-04` (Structured JSON `Tool` Trait, `ToolRegistry`, & `ToolExecutor`)**:
```rust
// Spec: PROTO-API-04
use rcode_core::{CoreResult, Scope};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ParamType {
    String,
    Integer,
    Number,
    Boolean,
    Array,
    Object,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ParameterSpec {
    pub name: String,
    pub description: String,
    pub param_type: ParamType,
    pub required: bool,
    pub default: Option<Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolDefinition {
    pub name: String,
    pub description: String,
    pub parameters: Vec<ParameterSpec>,
    /// Optional raw JSON Schema override for complex nested parameters.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub raw_json_schema: Option<Value>,
}

#[async_trait::async_trait]
pub trait Tool: Send + Sync {
    fn definition(&self) -> ToolDefinition;
    async fn execute(&self, scope: &Scope, args: serde_json::Map<String, Value>) -> CoreResult<String>;
}

#[derive(Default)]
pub struct ToolRegistry { /* RwLock<HashMap<String, Arc<dyn Tool>>> */ }
impl ToolRegistry {
    pub fn new() -> Self;
    /// Rejects duplicate names with `CoreError::DuplicateService` / `CoreError::External` rather than overwriting.
    pub fn register(&self, tool: std::sync::Arc<dyn Tool>) -> CoreResult<()>;
    pub fn get(&self, name: &str) -> Option<std::sync::Arc<dyn Tool>>;
    pub fn list(&self) -> Vec<String>;
    /// Returns tool definitions filtered by an optional allowlist (used for narrowed subagent scopes).
    pub fn definitions(&self, allowlist: Option<&[String]>) -> Vec<ToolDefinition>;
}

/// Service trait implemented by `rcode-tool-runtime` so callers execute tool batches directly
/// under their own `&Scope` (preserving narrowed `WorkspacePolicy`, `AgentContextState`,
/// turn `CancellationToken`, and subagent ancestry) while `tool.batch.*` remain observational events.
#[async_trait::async_trait]
pub trait ToolExecutor: Send + Sync {
    async fn execute_batch(
        &self,
        scope: &Scope,
        batch_id: String,
        calls: Vec<ToolCallRequest>,
    ) -> CoreResult<Vec<ToolCallResult>>;
}
```

- **`PROTO-API-05` (`LlmProvider` Trait & `ProviderRegistry`)**: Allows official and user-authored LLM providers to register without coupling to `rcode-agent-runtime`.

```rust
// Spec: PROTO-API-05
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LlmRequest {
    pub provider: String,
    pub model: String,
    pub system_prompt: Option<String>,
    pub messages: Vec<DialogMessage>,
    pub tools: Vec<ToolDefinition>,
    pub temperature: Option<f32>,
    pub max_tokens: Option<u32>,
    pub timeout_ms: u64,
    pub max_retries: u32,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LlmResponse {
    pub message: DialogMessage,
    pub finish_reason: FinishReason,
    pub usage: TokenUsage,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LlmStreamEvent {
    TextDelta(String),
    Completed(LlmResponse),
}

/// Async stream returned by `LlmProvider::stream` (no synchronous callback impedance mismatch).
pub type LlmEventStream = std::pin::Pin<
    Box<dyn futures_core::Stream<Item = rcode_core::CoreResult<LlmStreamEvent>> + Send>,
>;

#[async_trait::async_trait]
pub trait LlmProvider: Send + Sync {
    fn id(&self) -> &str;
    async fn complete(&self, scope: &Scope, req: &LlmRequest) -> rcode_core::CoreResult<LlmResponse>;
    async fn stream(&self, scope: &Scope, req: &LlmRequest) -> rcode_core::CoreResult<LlmEventStream>;
}

#[derive(Default)]
pub struct ProviderRegistry { /* RwLock<HashMap<String, Arc<dyn LlmProvider>>> */ }
impl ProviderRegistry {
    pub fn new() -> Self;
    /// Registers a provider, rejecting duplicate IDs.
    pub fn register(&self, provider: std::sync::Arc<dyn LlmProvider>) -> rcode_core::CoreResult<()>;
    /// Inserts or replaces a provider by ID (supports hot-reloading configured providers).
    pub fn upsert(&self, provider: std::sync::Arc<dyn LlmProvider>);
    /// Removes a provider by ID, returning the previous handle if present.
    pub fn remove(&self, id: &str) -> Option<std::sync::Arc<dyn LlmProvider>>;
    pub fn get(&self, id: &str) -> Option<std::sync::Arc<dyn LlmProvider>>;
    pub fn list(&self) -> Vec<String>;
}
```

- **`PROTO-API-06` (`SessionStore`, `SessionController`, & `SubagentSpawner` Service Traits)**:

```rust
// Spec: PROTO-API-06
#[async_trait::async_trait]
pub trait SessionStore: Send + Sync {
    async fn create_session(&self, meta: SessionMeta) -> rcode_core::CoreResult<()>;
    async fn list_sessions(&self) -> rcode_core::CoreResult<Vec<SessionMeta>>;
    async fn delete_session(&self, session_id: &SessionId) -> rcode_core::CoreResult<()>;
    async fn append_message(
        &self,
        session_id: &SessionId,
        agent_id: &AgentId,
        message: DialogMessage,
    ) -> rcode_core::CoreResult<()>;
    async fn load_messages(
        &self,
        session_id: &SessionId,
        agent_id: &AgentId,
    ) -> rcode_core::CoreResult<Vec<DialogMessage>>;
    /// Copies a point-in-time message snapshot from `source_agent` to `target_agent` (`ContextMode::ForkedSnapshot`).
    async fn fork_messages(
        &self,
        session_id: &SessionId,
        source_agent: &AgentId,
        target_agent: &AgentId,
    ) -> rcode_core::CoreResult<()>;
}

#[async_trait::async_trait]
pub trait SessionController: Send + Sync {
    async fn create_session(
        &self,
        title: Option<String>,
        tags: Vec<String>,
        metadata: std::collections::BTreeMap<String, String>,
    ) -> rcode_core::CoreResult<SessionMeta>;
    async fn list_active_sessions(&self) -> rcode_core::CoreResult<Vec<SessionMeta>>;
    async fn close_session(&self, session_id: &SessionId, reason: String) -> rcode_core::CoreResult<()>;
    /// Cancels only the active turn (or specific `turn_id`) within `session_id`, leaving the session alive.
    async fn cancel_turn(
        &self,
        session_id: &SessionId,
        turn_id: Option<&TurnId>,
    ) -> rcode_core::CoreResult<bool>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentSpec {
    pub name: Option<String>,
    pub task: String,
    pub context_mode: ContextMode,
    pub system_prompt_override: Option<String>,
    pub provider_override: Option<String>,
    pub model_override: Option<String>,
    /// Optional narrowed allowlist; MUST be a subset of parent's effective tools.
    pub allowed_tools: Option<Vec<String>>,
    pub max_iterations: Option<u32>,
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentResult {
    pub child_agent_id: AgentId,
    pub status: TurnCompletionStatus,
    pub output: String,
    pub total_usage: TokenUsage,
}

#[async_trait::async_trait]
pub trait SubagentSpawner: Send + Sync {
    /// Forks and runs a single subagent under `parent_scope`, awaiting its result.
    async fn run_subagent(&self, parent_scope: &Scope, spec: SubagentSpec) -> rcode_core::CoreResult<SubagentResult>;
    /// Forks and runs multiple subagents concurrently under `parent_scope` (subject to concurrency quotas),
    /// returning results in input order.
    async fn run_subagents_parallel(
        &self,
        parent_scope: &Scope,
        specs: Vec<SubagentSpec>,
    ) -> rcode_core::CoreResult<Vec<SubagentResult>>;
}
```

- **`PROTO-API-07` (`AgentMetrics` & Read-Only `MetricsReader` Service Trait)**: Enables frontends and user extensions to read live observability snapshots via root `Services` without depending on `rcode-observability` (`CTR-API-02`, `ARCH-INV-02`).

```rust
// Spec: PROTO-API-07
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AgentMetrics {
    pub total_turns: u64,
    pub total_input_tokens: u64,
    pub total_output_tokens: u64,
    pub total_tool_calls: u64,
    pub failed_tool_calls: u64,
    pub total_subagents_spawned: u64,
    pub config_reloads_succeeded: u64,
    pub config_reloads_failed: u64,
}

pub trait MetricsReader: Send + Sync {
    fn global_snapshot(&self) -> AgentMetrics;
    fn session_snapshot(&self, session_id: &SessionId) -> Option<AgentMetrics>;
}
```

### Invariants

- **`PROTO-INV-01` (Pure Contract Layer)**: `rcode-protocol` contains only DTOs, typed key/topic/hook constants, pure validation/narrowing helpers (`WorkspacePolicy::narrow`), and thin thread-safe registries/traits with zero I/O or async runtime spawning.
- **`PROTO-INV-02` (Monotonic Permission Narrowing)**: `WorkspacePolicy::narrow` MUST reject any child `workspace_root` outside parent `workspace_root`, take `min()` of `default_timeout_ms` and `max_output_bytes`, and compute the intersection of `allowed_commands`.

## What It MUST NOT Do

- **`PROTO-EXC-01`**: MUST NOT perform any I/O, network, or filesystem access.
- **`PROTO-EXC-02`**: MUST NOT spawn async tasks or contain agent loop / orchestration business logic.
- **`PROTO-EXC-03`**: MUST NOT implement `rcode_core::Extension` (`CORE-API-01`).
- **`PROTO-EXC-04`**: MUST NOT depend directly on `tokio`, HTTP, TLS, UI, or any crate under `extensions/`, `user_extensions/`, `presets/`, or `build_support/`.

## Dependencies & Configuration

- **Crate Dependencies**:
  - `rcode-core` (for `CoreError`, `CoreResult`, `Scope`, `ScopeId`, `StateKey`, `HookKey`, `EventTopic`)
  - `serde` (with `derive`), `serde_json`
  - `async-trait`
  - `futures-core` (zero-runtime `Stream` trait for `LlmEventStream`)
- **Forbidden Direct Dependencies**: Zero direct dependency on `tokio`, `reqwest`, `rustls`, filesystem crates, UI crates, or any extension/preset crate. (Note: `rcode-core` transitively brings `tokio`, which is permitted by `ARCH-INV-02`.)
- **Configuration**: Zero runtime configuration.

## Acceptance / Verification

- **`PROTO-ACC-01`**: Unit tests verify `Serialize`/`Deserialize` round-trips for all `PROTO-API-01` DTOs and all `PROTO-API-03` serializable event payloads.
- **`PROTO-ACC-02`**: `cargo check -p rcode-protocol` succeeds with zero direct dependencies on `tokio`, HTTP/TLS, I/O, or extension crates.
- **`PROTO-ACC-03`**: Unit tests verify all `keys::*`, `topics::*`, and `hooks::*` constant names, delivery modes, and error policies match `contracts.spec.md` (`CTR-API-03`, `CTR-EVT-02`, `CTR-HOOK-02`).
- **`PROTO-ACC-04`**: Unit tests verify `ToolRegistry` (including duplicate rejection and allowlist filtering), `ProviderRegistry` (including duplicate rejection, `upsert`, and `remove`), `ArtifactStore`, `AgentMailbox` bounded FIFO overflow/drain, and `WorkspacePolicy::narrow` monotonic narrowing guarantees.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `PROTO-DEC-01` | Structured JSON `serde_json::Map<String, Value>` for `ToolCallRequest::arguments` + `ParamType` / optional `raw_json_schema` | Flat `HashMap<String, String>` arguments | Supports real-world LLM tool schemas (arrays, integers, booleans, nested objects, safe `execute_command` argv arrays) without lossy string coercion. |
| `PROTO-DEC-02` | `LlmProvider::stream` returns `LlmEventStream` (`futures_core::Stream`) instead of a sync `FnMut(String)` callback | Sync `FnMut` closure | Eliminates the async-inside-sync impedance mismatch when publishing streaming `llm.response.chunk` events on `EventBus`. |
| `PROTO-DEC-03` | Place `SessionStore`, `ProviderRegistry`, `ToolRegistry`, and `SubagentSpawner` traits in `rcode-protocol` | Put traits in concrete extensions (`agent_runtime`, `tool_runtime`) | Allows zero-coupling swapping of storage backends, LLM providers, custom tools, and subagent callers (`DIR-INV-02`, `DIR-INV-04`). |
| `PROTO-DEC-04` | Enforce "zero direct `tokio` dependency" rather than "zero transitive `tokio`" | Split `rcode-core` into an extra `rcode-types` crate | Resolves the transitive contradiction cleanly while keeping workspace crate count lean. |
| `PROTO-DEC-05` | Expose `ToolExecutor` and `MetricsReader` traits in `rcode-protocol` and add `extra` JSON maps to core extensible DTOs | Route tool execution without caller `Scope`; expose concrete `ObservabilityMetrics` from `rcode-observability`; keep DTOs strictly closed | Preserves exact caller scope propagation, enforces `ARCH-INV-02` zero sibling coupling for metrics queries, and lets new features persist/pass custom fields without editing `rcode-protocol` (`DIR-INV-04`). |
