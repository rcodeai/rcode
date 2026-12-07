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
- **Tool Contract, Registry, & `ToolExecutor` (`PROTO-API-04`)**: Structured JSON `ParameterSchema`, `ToolDefinition`, async `Tool` trait taking the caller-captured `&WorkspacePolicy`, thread-safe `ToolRegistry` with generic registry-lifetime name reservations and per-registration visibility (supporting narrowed view filtering for subagents and ownership-safe dynamic enable/disable), and `ToolExecutor` service trait executing tool batches directly under the caller's `&Scope`.
- **LLM Provider Contract & Registry (`PROTO-API-05`)**: `LlmRequest`, `LlmStreamEvent`, `LlmResponse`, async `LlmProvider` trait, and thread-safe `ProviderRegistry` (supporting registration, hot upsert, and removal).
- **Session Store, Session Lease, Session Controller, & Subagent Spawner Traits (`PROTO-API-06`)**: Async `SessionStore`, `SessionLease`, `SessionController`, and `SubagentSpawner` traits so storage backends, frontends, and tools/user extensions never couple to `rcode-agent-runtime` or `rcode-session-store`. A shared multiwriter backend exposes per-session exclusive leases through a session-bound `SessionLease` handle, distinguishes passive stored-session listings from process-local active listings, admits already-stored sessions through explicit attach, and lets spawn methods accept an optional caller-captured `WorkspacePolicy` snapshot that only ever narrows children.
- **Read-Only Metrics Contract (`PROTO-API-07`)**: `AgentMetrics` DTO and read-only `MetricsReader` service trait so frontends and user extensions can query live observability metrics without depending on `rcode-observability`.
- **Shared Command Registry & Completion (`PROTO-API-08`)**: Serializable `CommandSpec` / `CommandArgKind`, `CommandContext`, `CommandOutput`, `SharedCommand` trait, thread-safe `CommandRegistry` (pre-registering only `/help`), and pure `complete_input` helper with `CompletionSession` / `CompletionCandidate` / `CompletionResult` so extensions register shared commands and both CLI/TUI and daemon frontends share one command/completion engine.
- **Shared Status Bar Provider Registry & Updates (`PROTO-API-09`)**: A shared zero-I/O registry of synchronous `StatusBarItemProvider`s and a typed `status_bar.updated` broadcast event for status changes.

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
    /// Whether the tool call failed; copied to tool-result `DialogMessage` metadata.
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

/// Reserved `DialogMessage.extra` key for persisted display-only thinking.
pub const THINKING_DISPLAY_KEY: &str = "thinking_display";

/// Reserved `DialogMessage.extra` key for a tool result's `ToolCallResult::is_error` boolean.
pub const TOOL_RESULT_IS_ERROR_KEY: &str = "tool_result_is_error";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThinkingDisplay {
    pub turn_id: TurnId,
    pub text: String,
}

/// Reserved `DialogMessage.extra` key for an assistant-only provider-native continuation envelope (`PROTO-API-05`).
pub const PROVIDER_CONTINUATION_KEY: &str = "provider_continuation";

impl DialogMessage {
    pub fn system(content: impl Into<String>, timestamp_ms: u64) -> Self;
    pub fn user(content: impl Into<String>, timestamp_ms: u64) -> Self;
    pub fn assistant(content: impl Into<String>, tool_calls: Vec<ToolCallRequest>, timestamp_ms: u64) -> Self;
    /// Builds a `Role::Tool` message, copying `call_id` to `tool_call_id`, `output` to `content`,
    /// and `is_error` as a JSON boolean to `extra[TOOL_RESULT_IS_ERROR_KEY]` (including `false`).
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

/// Supported reasoning / thinking effort levels (`PROTO-API-05`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ThinkingLevel {
    None,
    Minimal,
    Low,
    Medium,
    High,
    Xhigh,
    Max,
}

/// Canonical `<provider>/<model>[:<thinking_level>]` model target (`PROTO-API-01`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelSpec {
    pub provider: String,
    pub model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<ThinkingLevel>,
}

impl ModelSpec {
    pub fn parse(raw: &str) -> rcode_core::CoreResult<Self>;
    pub fn parse_list(raw: &str) -> rcode_core::CoreResult<Vec<Self>>;
    pub fn format_list(specs: &[Self]) -> String;
}

/// Reserved `SessionMeta.metadata` keys for per-session main-agent model selection (`PROTO-API-01`).
pub mod session_metadata_keys {
    pub const MODEL: &str = "model";
    pub const MODEL_FALLBACKS: &str = "model_fallbacks";
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionModelConfig {
    pub primary: Option<ModelSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub fallbacks: Vec<ModelSpec>,
}

impl SessionModelConfig {
    pub fn from_metadata(metadata: &std::collections::BTreeMap<String, String>) -> rcode_core::CoreResult<Self>;
    pub fn apply_to_metadata(&self, metadata: &mut std::collections::BTreeMap<String, String>);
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
    /// Optional subagent role name (`None` for root agent or non-role custom subagents).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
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
    /// Strict ancestor roots, root-first (outermost first); empty for the root policy. Shared and
    /// immutable (`Arc<[PathBuf]>`) so inherited lookups clone cheaply. Serialized as a JSON array
    /// and required on deserialization (no serde default).
    pub ancestor_roots: std::sync::Arc<[std::path::PathBuf]>,
    pub workspace_root: std::path::PathBuf,
    pub default_timeout_ms: u64,
    pub max_output_bytes: usize,
    /// Empty vector means deny-by-default (no shell commands allowed).
    pub allowed_commands: Vec<String>,
}

impl WorkspacePolicy {
    /// Returns a strictly narrower policy for child scopes (derives the child `ancestor_roots` chain as
    /// this policy's chain followed by this policy's own root, caps timeout/output, intersects
    /// allowed_commands, and rejects workspace_root escapes outside `self.workspace_root`).
    pub fn narrow(&self, requested: &WorkspacePolicy) -> rcode_core::CoreResult<WorkspacePolicy>;
}
```

Reserved `DialogMessage.extra` metadata (`PROTO-API-01`): `tool_result_is_error` is the reserved boolean on `Role::Tool` messages. `DialogMessage::tool_result` always writes `ToolCallResult::is_error` as a JSON boolean, including `false`; on older stored tool messages where the key is absent, readers MUST interpret the result as success (`false`). A present non-boolean value is malformed and MUST NOT be truthiness-coerced. Preserve unrelated `extra` entries. `PROVIDER_CONTINUATION_KEY` is reserved for an assistant-only version-1 `ProviderContinuation` envelope (`PROTO-API-05`), independent of `THINKING_DISPLAY_KEY`; it does not change the existing display-only thinking semantics. Unknown, older, or malformed continuation values remain readable as message metadata but are never replayable; the exact envelope and prefix rules are specified under `PROTO-API-05`.
Identifier preservation and generation (`PROTO-API-01`): `SessionId`, `AgentId`, and `TurnId` are opaque string newtypes; their constructors accept any string and validate no format. Explicit identifiers supplied by a caller, event payload, or persisted metadata — including auto-create `SessionId`s and externally stored session IDs — MUST be preserved verbatim and never rewritten. Identifier minting is owned by the component that generates it: the authorized official generators (`rcode-agent-runtime`, `rcode-frontend-cli`, `rcode-frontend-daemon`) mint a random UUIDv4 with a type prefix (`session-<uuid>`, `agent-<uuid>`, or `turn-<uuid>`, in lowercase hyphenated form) instead of a process-global counter, so cooperating processes sharing one session namespace cannot collide; user extensions keep their own generated-ID policy. A session's root agent identity remains deterministic: `<session_id>.agent-0`, derived from the session ID and never independently generated; child agent and subagent turn IDs are minted as `agent-<uuid>` and `turn-<uuid>`. `rcode-protocol` neither generates identifiers nor depends on `uuid` (`PROTO-EXC-04`).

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
    /// A zero-capacity inbox (`AgentMailbox::new(0)`) remains bounded and stores nothing: every incoming
    /// message is dropped and `push` returns `true` for overflow.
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
pub struct SessionMetadataUpdatedEvent { pub meta: SessionMeta }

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
pub struct LlmThinkingChunkEvent {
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
    /// Committed assistant message, including any persisted display or native metadata.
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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StatusBarUpdatedEvent {
    pub session_id: Option<SessionId>,
    pub key: Option<String>,
}

pub mod topics {
    use super::*;
    pub const SESSION_CREATED: EventTopic<SessionCreatedEvent> = EventTopic::new("session.created", DeliveryMode::Reliable);
    pub const SESSION_CLOSED: EventTopic<SessionClosedEvent> = EventTopic::new("session.closed", DeliveryMode::Reliable);
    pub const SESSION_METADATA_UPDATED: EventTopic<SessionMetadataUpdatedEvent> = EventTopic::new("session.metadata_updated", DeliveryMode::Reliable);
    pub const SESSION_TURN_SUBMITTED: EventTopic<TurnSubmittedEvent> = EventTopic::new("session.turn.submitted", DeliveryMode::Reliable);
    pub const SESSION_TURN_STARTED: EventTopic<TurnStartedEvent> = EventTopic::new("session.turn.started", DeliveryMode::Broadcast);
    pub const SESSION_TURN_COMPLETED: EventTopic<TurnCompletedEvent> = EventTopic::new("session.turn.completed", DeliveryMode::Reliable);
    pub const AGENT_SUBAGENT_SPAWNED: EventTopic<SubagentSpawnedEvent> = EventTopic::new("agent.subagent.spawned", DeliveryMode::Reliable);
    pub const AGENT_SUBAGENT_COMPLETED: EventTopic<SubagentCompletedEvent> = EventTopic::new("agent.subagent.completed", DeliveryMode::Reliable);
    pub const AGENT_MAILBOX_MESSAGE: EventTopic<AgentMailboxMessage> = EventTopic::new("agent.mailbox.message", DeliveryMode::Reliable);
    pub const LLM_REQUEST_SENT: EventTopic<LlmRequestSentEvent> = EventTopic::new("llm.request.sent", DeliveryMode::Broadcast);
    pub const LLM_RESPONSE_CHUNK: EventTopic<LlmResponseChunkEvent> = EventTopic::new("llm.response.chunk", DeliveryMode::Broadcast);
    pub const LLM_THINKING_CHUNK: EventTopic<LlmThinkingChunkEvent> = EventTopic::new("llm.thinking.chunk", DeliveryMode::Broadcast);
    pub const LLM_RESPONSE_COMPLETED: EventTopic<LlmResponseCompletedEvent> = EventTopic::new("llm.response.completed", DeliveryMode::Broadcast);
    pub const LLM_ERROR: EventTopic<LlmErrorEvent> = EventTopic::new("llm.error", DeliveryMode::Broadcast);
    pub const TOOL_BATCH_REQUESTED: EventTopic<ToolBatchRequestedEvent> = EventTopic::new("tool.batch.requested", DeliveryMode::Broadcast);
    pub const TOOL_CALL_STARTED: EventTopic<ToolCallStartedEvent> = EventTopic::new("tool.call.started", DeliveryMode::Broadcast);
    pub const TOOL_CALL_OUTPUT_CHUNK: EventTopic<ToolOutputChunkEvent> = EventTopic::new("tool.call.output_chunk", DeliveryMode::Broadcast);
    pub const TOOL_CALL_COMPLETED: EventTopic<ToolCallCompletedEvent> = EventTopic::new("tool.call.completed", DeliveryMode::Broadcast);
    pub const TOOL_BATCH_COMPLETED: EventTopic<ToolBatchCompletedEvent> = EventTopic::new("tool.batch.completed", DeliveryMode::Broadcast);
    pub const FRONTEND_OUTPUT_DISPLAY: EventTopic<FrontendOutputDisplayEvent> = EventTopic::new("frontend.output.display", DeliveryMode::Broadcast);
    pub const STATUS_BAR_UPDATED: EventTopic<StatusBarUpdatedEvent> = EventTopic::new("status_bar.updated", DeliveryMode::Broadcast);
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
    /// Executes the tool. `workspace_policy` is the caller-captured effective policy snapshot for
    /// this call, supplied explicitly by the executor; the `Scope` remains the source from which
    /// that live policy was captured and the source for cancellation, agent context, turn state,
    /// and services, but the snapshot itself is passed separately rather than read again here.
    async fn execute(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        args: serde_json::Map<String, Value>,
    ) -> CoreResult<String>;
}

/// Visibility of a callable tool registration for future registry lookups.
///
/// Spec: PROTO-API-04, PROTO-INV-03
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolVisibility {
    /// Returned by `get`/`list`/`definitions` and callable by future tool calls.
    Visible,
    /// Registered but omitted from every lookup; calls that already resolved the tool continue.
    Hidden,
}

/// Opaque, registry-lifetime ownership handle returned by `ToolRegistry::reserve`.
///
/// Spec: PROTO-API-04, PROTO-INV-03
#[derive(Debug, Clone)]
pub struct ToolReservation { /* opaque reserved name + registry ownership token */ }

#[derive(Default)]
pub struct ToolRegistry { /* reservations + callable registrations with visibility */ }
impl ToolRegistry {
    pub fn new() -> Self;
    /// Reserves `name` for exclusive lifetime ownership by the returned handle. A reservation
    /// claims the name even when it has no callable tool. Fails (without overwriting) if `name`
    /// is already reserved or registered.
    pub fn reserve(&self, name: &str) -> CoreResult<ToolReservation>;
    /// Registers an unreserved tool as visible. Fails (without overwriting) if the definition
    /// name is already registered or reserved.
    pub fn register(&self, tool: std::sync::Arc<dyn Tool>) -> CoreResult<()>;
    /// Registers the sole callable tool for a name reserved through `reservation`; the
    /// definition name MUST match the reserved name. Fails for a foreign/mismatched reservation,
    /// a name that already has a callable registration, or a definition-name mismatch.
    pub fn register_reserved(
        &self,
        reservation: &ToolReservation,
        tool: std::sync::Arc<dyn Tool>,
        visibility: ToolVisibility,
    ) -> CoreResult<()>;
    /// Changes visibility for future lookups of the callable tool bound through `reservation`.
    /// Fails for a foreign reservation or a reservation-only name (no callable registration).
    /// Handles already returned by `get` and calls already executing are unaffected.
    pub fn set_visibility(
        &self,
        reservation: &ToolReservation,
        visibility: ToolVisibility,
    ) -> CoreResult<()>;
    /// Atomically applies visibility updates for multiple reserved callable registrations.
    /// Under one registry write lock, validates every entry (registry ownership, existing
    /// callable registration, unique names) before committing any update; if any entry is
    /// invalid, no visibility changes are applied. A successful call is one atomic visibility
    /// transition: concurrent `get`/`list`/`definitions` observe either the complete previous
    /// group state or the complete new group state, never a partially applied batch.
    /// Already-returned `Arc<dyn Tool>` handles and calls already executing are unaffected.
    /// Duplicate names within `updates` are rejected; an empty slice is a no-op.
    pub fn set_visibility_batch(
        &self,
        updates: &[(&ToolReservation, ToolVisibility)],
    ) -> CoreResult<()>;
    /// Whether `name` has a callable registration, regardless of visibility.
    pub fn is_registered(&self, name: &str) -> bool;
    /// Whether `name` is reserved, regardless of whether it has a callable registration.
    pub fn is_reserved(&self, name: &str) -> bool;
    /// Looks up a visible callable tool by name; hidden and reservation-only names yield `None`.
    pub fn get(&self, name: &str) -> Option<std::sync::Arc<dyn Tool>>;
    /// Lists visible callable registration names in deterministic ascending order.
    pub fn list(&self) -> Vec<String>;
    /// Returns visible tool definitions filtered by an optional allowlist (used for narrowed subagent scopes).
    pub fn definitions(&self, allowlist: Option<&[String]>) -> Vec<ToolDefinition>;
}

/// Service trait implemented by `rcode-tool-runtime` so callers execute tool batches directly
/// under their own `&Scope`, which is the source of the live effective `WorkspacePolicy` capture
/// as well as `AgentContextState`, the turn `CancellationToken`, and subagent ancestry. The
/// executor captures the narrowed policy from that scope and passes it explicitly to
/// `Tool::execute` as a per-call snapshot; the `Scope` does not carry that snapshot across the
/// call boundary. `tool.batch.*` remain observational events.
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

Reservation/visibility error and ownership semantics (`PROTO-API-04`, `PROTO-INV-03`): duplicate name/reservation failures (including duplicate names within one batch) use the existing `CoreError::DuplicateService` / `CoreError::External` contract; foreign-reservation, definition-name-mismatch, and reservation-only `set_visibility`/`set_visibility_batch` failures use `CoreError::External`. No new `CoreError` variant is introduced, and failures MUST NOT overwrite, alias, or evict an existing reservation/registration. A `ToolReservation` is meaningful only to the registry that created it; dropping or cloning the handle never releases the reservation, which lives for the registry's lifetime. A reservation-only name is not a registration (`is_registered` is `false`, and `get`/`list`/`definitions` ignore it). A hidden callable registration is a registration (`is_registered` is `true`) but is invisible to `get`/`list`/`definitions` until set to `ToolVisibility::Visible`. `set_visibility` is the one-entry case of `set_visibility_batch` and follows the same validate-all-before-commit and atomicity contract. `list` and `definitions` MUST each derive their result from one registry read snapshot rather than multiple lock acquisitions, so a concurrent batch commit cannot make a single result mix pre-batch and post-batch visibility; an empty batch is a no-op.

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
    pub timeout_ms: Option<u64>,
    pub max_retries: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<ThinkingLevel>,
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
    /// Incremental answer text only.
    TextDelta(String),
    /// Explicitly identified readable provider thinking, not answer text.
    ThinkingDelta(String),
    Completed(LlmResponse),
}

/// Async stream returned by `LlmProvider::stream` (no synchronous callback impedance mismatch).
pub type LlmEventStream = std::pin::Pin<
    Box<dyn futures_core::Stream<Item = rcode_core::CoreResult<LlmStreamEvent>> + Send>,
>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NativeContinuationDialect {
    /// Anthropic Messages wire dialect.
    AnthropicMessages,
    /// DeepSeek Chat Completions wire dialect.
    DeepseekChat,
    /// Kimi Chat Completions wire dialect.
    KimiChat,
    /// OpenAI Responses API wire dialect, not Chat Completions.
    OpenaiResponses,
    /// DeepSeek Responses API wire dialect, distinct from `DeepseekChat`.
    DeepseekResponses,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NativeContinuationCapability {
    pub dialect: NativeContinuationDialect,
    /// Stable, nonsecret adapter label; change it whenever the effective route/account identity changes.
    pub scope: String,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderContinuation {
    /// The only currently defined envelope version is `1`.
    pub version: u32,
    /// Exact `LlmProvider::id()` registration ID that produced this value.
    pub provider: String,
    /// Exact requested model string that produced this value.
    pub model: String,
    /// Native wire dialect; MUST match the producing adapter's capability.
    pub dialect: NativeContinuationDialect,
    /// Exact nonsecret scope label from the producing adapter's capability.
    pub scope: String,
    /// Complete dialect-owned opaque wire JSON; preserve its value and array order.
    pub payload: Value,
    /// Version-1 lowercase hexadecimal SHA-256 fingerprint of the required message prefix.
    pub prefix: String,
}

impl std::fmt::Debug for ProviderContinuation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProviderContinuation")
            .field("version", &self.version)
            .field("provider", &self.provider)
            .field("model", &self.model)
            .field("dialect", &self.dialect)
            .field("scope", &self.scope)
            .finish()
    }
}

#[derive(Debug)]
pub enum NativeContinuationPrefixError {
    PrefixLengthOutOfRange { prefix_len: usize, message_count: usize },
    Serialization(serde_json::Error),
}

/// Builds deterministic, domain-separated bytes for a prefix of an effective `LlmRequest`.
/// Pure and zero-I/O; returns the canonical preimage and does not compute SHA-256.
pub fn native_continuation_prefix_bytes(
    effective_request: &LlmRequest,
    prefix_len: usize,
) -> Result<Vec<u8>, NativeContinuationPrefixError>;

#[async_trait::async_trait]
pub trait LlmProvider: Send + Sync {
    fn id(&self) -> &str;
    /// Synchronous, object-safe capability query. The default keeps legacy providers opted out.
    fn native_continuation(&self) -> Option<&NativeContinuationCapability> { None }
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

`LlmResponse.extra["thinking"]` optionally carries completed readable provider thinking as a JSON string, including assembled streamed thinking. An absent, empty, or non-string field supplies no completed thinking. `ThinkingDelta` is distinct from answer text; exhaustive consumers of `LlmStreamEvent` must handle both variants.

At successful response append, the runtime may store completed readable thinking in the assistant message as `ThinkingDisplay` under `THINKING_DISPLAY_KEY` (`PROTO-API-01`). `turn_id` identifies the generating turn and `text` is nonempty. Old records or malformed or empty display metadata supply no replayable thinking. The stored key is visible to history readers and in the completed-message event; the runtime removes it from request-message copies before `LLM_BEFORE_REQUEST`. Neither representation is provider-native continuation state.

An opted-in provider may return a `ProviderContinuation` only in an assistant response message's `extra[PROVIDER_CONTINUATION_KEY]`. The v1 envelope is a JSON object with exactly seven required fields and no others: `version`, `provider`, `model`, `dialect`, `scope`, `payload`, and `prefix`. `version` MUST equal `1`; `provider` is the exact producing `LlmProvider::id()` registration ID; `model` is the exact requested model string; `dialect` MUST match the provider capability and its wire format; and `scope` MUST exactly match the capability's nonsecret scope. `payload` is the complete dialect-owned JSON wire state, preserved at value fidelity including array order; it MUST NOT contain credentials, raw route secrets, or server-side session linkage. `ProviderContinuation::Debug` omits both `payload` and `prefix`. The five dialect variants serialize as distinct `snake_case` tags: `anthropic_messages`, `deepseek_chat`, `kimi_chat`, `openai_responses`, and `deepseek_responses`.

`native_continuation_prefix_bytes(effective_request, prefix_len)` is the shared pure, deterministic, zero-I/O helper. `effective_request` MUST be the exact final authoritative request delivered to the resolved provider, after permitted hooks and runtime reattachment of eligible continuation metadata from authoritative history. The runtime MUST NOT hash an unvalidated hook request or raw store projection; a directly called adapter uses the `LlmRequest` it actually received. `prefix_len` is a count of messages, not an index adjustment: it is `effective_request.messages.len()` when producing the response envelope, and equals the zero-based index of the assistant message carrying an existing envelope when validating it. Values greater than `messages.len()` return `NativeContinuationPrefixError::PrefixLengthOutOfRange { prefix_len, message_count }`.

The canonical request projection includes exactly `provider`, `model`, `system_prompt`, `messages[..prefix_len]`, `tools`, `temperature`, `max_tokens`, `thinking_level`, and `extra`, using the declared `LlmRequest`/DTO serde field names and omission rules. It excludes `timeout_ms` and `max_retries`. The `extra` map in an effective request contains only nonsecret request extensions that affect wire input; every entry participates. Provider credentials, adapter configuration beyond the listed request fields, capability scope, and raw route/account secrets are not inputs and MUST remain outside this request projection and its `extra` map. The helper does not inspect adapter configuration or use key-name heuristics to find secrets.

Within `messages[..prefix_len]`, each message projects exactly `role` (the snake_case role string), `content`, `tool_calls` (in input order, each call containing exactly `id`, `name`, and `arguments`), `tool_call_id` (a string or JSON `null`), and `extra` (all entries except `THINKING_DISPLAY_KEY` and `PROVIDER_CONTINUATION_KEY`). `timestamp_ms` is excluded entirely; `TOOL_RESULT_IS_ERROR_KEY` and every other nonexcluded message extra participate. Message order, tool-call order, tool parameter order, and every nested JSON array order are preserved. Recursively canonicalize every JSON object map, including request/message extras, message objects, tool definitions, and tool-call arguments, by sorting member keys in ascending UTF-8 byte order. Encode the resulting projection as compact UTF-8 JSON using `serde_json` string/number encoding, with no insignificant whitespace or trailing newline, independent of source map insertion order. Prefix bytes are exactly `b"rcode.provider-continuation.prefix.v1\0"` concatenated with those canonical JSON bytes.

The helper returns `NativeContinuationPrefixError::Serialization(serde_json::Error)` on canonical-serialization failure, with no partial bytes or lossy fallback; it does not validate provenance or tool pairing. It performs no hashing and adds no `sha2` dependency. Runtime and `llm_providers` MUST compute SHA-256 over exactly the returned bytes; `ProviderContinuation.prefix` is the 64-character lowercase hexadecimal digest, with no additional prefix or transformation.

When no stable nonsecret `native_context_scope` label is available, including when the optional label is absent, the adapter MUST report no capability and native state MUST NOT be replayed. The label MUST change when routing or upstream-account identity changes. `NativeContinuationCapability` has no version field; any “capability version” check means only `ProviderContinuation.version == 1`. Older records, unknown versions or dialects, malformed values, and envelopes with missing or extra v1 fields remain readable as opaque `DialogMessage.extra` JSON but are never replayable. An adapter directly called with a request MUST independently validate provenance, payload shape, projected assistant content/tool calls, prefix, and tool-result pairing before any network I/O. A required missing, mismatched, truncated, changed, or reordered prefix, or malformed/partial/ambiguous tool pair, fails closed; adapters MUST NOT guess, drop or reorder messages, shorten history, fabricate native items, or rerun tools. A tool call MUST have exactly one matching `Role::Tool` result by `tool_call_id`; orphan, missing, duplicate, or malformed pairs are rejected. The reserved `TOOL_RESULT_IS_ERROR_KEY` is a JSON boolean on tool results; its absence on a legacy message means success (`false`), and malformed present values are not coerced.

The official `openai` provider kind uses `OpenaiResponses` for the OpenAI Responses API; `openai_compat` remains the Chat Completions provider and is the migration path for Chat Completions endpoints. The initial OpenAI Responses request MUST use `store: false`. Continuation uses full local message replay and MUST NOT chain through server-side response IDs. `DeepseekResponses` is a separate dialect from `DeepseekChat`; DeepSeek/Kimi Chat dialect selection is explicit configuration, not inferred. OpenAI Responses and DeepSeek Responses item schemas and stream-event parsing are dialect-specific and MUST NOT be cross-interpreted. No dialect's native payload changes the local message history or session-store pruning semantics.

`native_continuation()` is synchronous, performs no I/O, and reports what the resolved adapter accepts; its default is `None`. Runtime dispatch may attach native metadata only to the same resolved instance whose capability matched the final request. A capability is not a guarantee of upstream acceptance. If the applicable provider, model, dialect, or scope does not match exactly, the envelope is incompatible and cannot be replayed. Resolved credentials and custom routing details cannot be inferred from the nonsecret scope label; operators control its lifecycle (`LLM-API-02`).

In `PROTO-API-03` LLM hooks, caller-authored data is not a trusted source of native envelopes. `LLM_BEFORE_REQUEST` receives message copies with only `PROVIDER_CONTINUATION_KEY` and `THINKING_DISPLAY_KEY` removed; ordinary and unrelated message data, including `TOOL_RESULT_IS_ERROR_KEY`, remains intact. `LLM_AFTER_RESPONSE` does not receive the native envelope, while unrelated response data remains intact. `AGT-API-04` governs reattachment from authoritative history and validation after hooks. The completed event carries the appended message, not a redacted projection; `LlmResponseCompletedEvent.message`, committed history, and checkpoint-visible history retain the full stored display and native metadata. Their readers may see sensitive provider output in the native payload; neither raw continuation nor its prefix is diagnostic data.

- **`PROTO-API-06` (`SessionStore`, `SessionLease`, `SessionController`, & `SubagentSpawner` Service Traits)**:

```rust
// Spec: PROTO-API-06
use std::sync::Arc;

#[async_trait::async_trait]
pub trait SessionStore: Send + Sync {
    /// Creates a session. The implementation takes the per-session lease internally, waiting
    /// cancellation-safely; a duplicate `SessionId` MUST fail without overwriting existing
    /// metadata or history.
    async fn create_session(&self, meta: SessionMeta) -> rcode_core::CoreResult<()>;
    /// Passive list of committed session metadata in the backend's namespace, sorted ascending by
    /// `SessionId`. It reflects storage, not liveness, acquires no session lease, and for a shared
    /// backend includes sessions created by any cooperating process. It is a non-atomic snapshot:
    /// an entry that vanishes because another cooperating process deletes that session before its
    /// session directory or metadata is read MUST be skipped, while any other failure — including
    /// a non-`NotFound` one — MUST be returned as the listing error instead of being swallowed. A
    /// backend namespace root that does not exist yet remains an empty namespace: that case still
    /// returns `Ok` with an empty list instead of an error or a vanished entry.
    async fn list_sessions(&self) -> rcode_core::CoreResult<Vec<SessionMeta>>;
    /// Standalone read of one session's committed metadata: acquires that session's lease
    /// internally, waiting cancellation-safely like any other acquirer, and releases it before
    /// returning. Callers that already hold the session's `SessionLease` MUST use lease-bound
    /// operations instead; this method never re-enters an existing lease. A missing session
    /// returns the store's `CoreError::External` identity error.
    async fn load_session(&self, session_id: &SessionId) -> rcode_core::CoreResult<SessionMeta>;
    /// Updates a stored session's `metadata` map under its internally acquired exclusive lease.
    /// Default implementation returns `Err(CoreError::External)` for backwards compatibility with
    /// custom external test stores; official stores persist and return the updated `SessionMeta`.
    async fn update_session_metadata(
        &self,
        session_id: &SessionId,
        metadata: std::collections::BTreeMap<String, String>,
    ) -> rcode_core::CoreResult<SessionMeta>;
    /// Deletes a stored session and its history. The implementation takes the per-session lease
    /// internally, waiting cancellation-safely; a nonexistent session succeeds as a no-op.
    async fn delete_session(&self, session_id: &SessionId) -> rcode_core::CoreResult<()>;
    /// Acquires the exclusive per-session lease over the backend's namespace and returns a handle
    /// bound to it. For a shared backend this waits while another holder (including another
    /// process) owns the lease; dropping the acquisition future is cancellation-safe, and dropping
    /// the last handle releases the lease without awaiting I/O (residual writer state is discarded,
    /// never flushed in `Drop`).
    async fn lease_session(&self, session_id: &SessionId) -> rcode_core::CoreResult<Arc<dyn SessionLease>>;
}

/// Exclusive, session-scoped lease over the backend's namespace (shared across cooperating
/// processes for a shared backend). All message access for the session happens through this
/// handle; the lease is held for exactly one turn (or one standalone operation) and never across
/// an idle gap.
#[async_trait::async_trait]
pub trait SessionLease: Send + Sync {
    /// The single session bound to this lease.
    fn session_id(&self) -> &SessionId;
    async fn append_message(&self, agent_id: &AgentId, message: DialogMessage) -> rcode_core::CoreResult<()>;
    /// A missing agent within the leased session yields an empty history.
    async fn load_messages(&self, agent_id: &AgentId) -> rcode_core::CoreResult<Vec<DialogMessage>>;
    /// Copies a point-in-time message snapshot from `source_agent` to `target_agent`
    /// (`ContextMode::ForkedSnapshot`); a missing `source_agent` yields an empty target snapshot.
    async fn fork_messages(&self, source_agent: &AgentId, target_agent: &AgentId) -> rcode_core::CoreResult<()>;
    /// Explicitly ends the lease: flushes and releases the exclusive lease, discards any cached
    /// writer state for the session, and returns cleanup errors. Idempotent; a second call returns
    /// `Ok(())`. Dropping the last handle releases the lease synchronously without an asynchronous
    /// flush and cannot surface errors; it discards residual writer state, so `Drop` MUST NOT be
    /// used as a durability or error-reporting substitute for `release`.
    async fn release(&self) -> rcode_core::CoreResult<()>;
}

#[async_trait::async_trait]
pub trait SessionController: Send + Sync {
    /// Creates a new live session. When the implementation mints the `SessionId`, it uses the
    /// UUIDv4 `session-<uuid>` form (`PROTO-API-01`).
    async fn create_session(
        &self,
        title: Option<String>,
        tags: Vec<String>,
        metadata: std::collections::BTreeMap<String, String>,
    ) -> rcode_core::CoreResult<SessionMeta>;
    /// Companion to `create_session`: creates the same live session with identical parameters and
    /// semantics, and returns the ID of the `session.created` publication that this call performed
    /// for the returned session, when the implementation can attest it. `Some(id)` MUST be exactly
    /// the `Ok` value returned by the `EventBus::publish` invocation that published that event on
    /// the controller's `EventBus`; it MUST NOT be a predicted, derived, reordered, or fabricated
    /// value, and this method publishes at most one `session.created` for the new session. An
    /// `Err` result carries no receipt: a failed create or failed publication is reported as the
    /// error `create_session` would report, never as `Ok` with a guessed or partial value. `None`
    /// means no attested publication ID: the default implementation delegates to
    /// `create_session` and always returns `None`, and `None` does not assert that no event was
    /// published. A caller MUST NOT substitute an observed envelope ID, a counter guess, or any
    /// other value for `None`, and MUST attribute the creator event by this receipt rather than by
    /// matching `SessionId` alone. Event IDs are bus-local, so a receipt is comparable only with
    /// `EventEnvelope::id` values observed from the same `EventBus` instance and MUST NOT be
    /// compared across distinct buses, processes, or restarts.
    async fn create_session_with_receipt(
        &self,
        title: Option<String>,
        tags: Vec<String>,
        metadata: std::collections::BTreeMap<String, String>,
    ) -> rcode_core::CoreResult<(SessionMeta, Option<u64>)> {
        let meta = self.create_session(title, tags, metadata).await?;
        Ok((meta, None))
    }
    /// Sessions live in this process only, sorted ascending by `SessionId`; sessions visible only
    /// through a shared `SessionStore` are absent until `attach_session`.
    async fn list_active_sessions(&self) -> rcode_core::CoreResult<Vec<SessionMeta>>;
    /// Admits an already-stored session into this process's live set. Its committed-metadata read
    /// is the lease-bound standalone `SessionStore::load_session` (waiting cancellation-safely like
    /// any other acquirer); registration is atomic so concurrent attaches still yield one handle.
    /// It does not call `create_session`, overwrite stored metadata/history, or publish
    /// `session.created`, and it does not hold a session lease across handle construction.
    /// Idempotent for an already-live session; a missing stored session propagates the store's
    /// identity error.
    async fn attach_session(&self, session_id: &SessionId) -> rcode_core::CoreResult<SessionMeta>;
    async fn close_session(&self, session_id: &SessionId, reason: String) -> rcode_core::CoreResult<()>;
    /// Replaces `metadata` on a live session atomically across the store, live handle, and session
    /// scope, emitting `topics::SESSION_METADATA_UPDATED`. Validates reserved model keys
    /// (`model`, `model_fallbacks`) before persisting. Default returns `CoreError::External`.
    async fn update_session_metadata(
        &self,
        session_id: &SessionId,
        metadata: std::collections::BTreeMap<String, String>,
    ) -> rcode_core::CoreResult<SessionMeta>;
    /// Cancels only the active turn (or specific `turn_id`) within `session_id`, leaving the session alive.
    async fn cancel_turn(
        &self,
        session_id: &SessionId,
        turn_id: Option<&TurnId>,
    ) -> rcode_core::CoreResult<bool>;
    /// Loads historical dialog messages for the specified session's root agent (`PROTO-API-06`).
    /// Default returns an empty vector.
    async fn load_session_messages(
        &self,
        _session_id: &SessionId,
    ) -> rcode_core::CoreResult<Vec<DialogMessage>> {
        Ok(Vec::new())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentSpec {
    pub name: Option<String>,
    pub task: String,
    pub context_mode: ContextMode,
    pub role: Option<String>,
    pub system_prompt_override: Option<String>,
    pub provider_override: Option<String>,
    pub model_override: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_level: Option<ThinkingLevel>,
    /// Optional narrowed allowlist; MUST be a subset of parent's effective tools.
    pub allowed_tools: Option<Vec<String>>,
    pub max_iterations: Option<u32>,
    pub timeout_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentRoleInfo {
    pub name: String,
    pub description: String,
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
    ///
    /// `captured_policy` is the caller's captured parent `WorkspacePolicy` snapshot, when one was
    /// supplied. `Some` is the input to the normal monotonic child narrowing
    /// (`WorkspacePolicy::narrow`, `PROTO-INV-02`), which can only narrow. `None` means no explicit
    /// snapshot was supplied; it preserves the existing fallback: when `parent_scope` carries an
    /// inherited `keys::WORKSPACE_POLICY`, the child policy is derived from that inherited value by
    /// the same monotonic narrowing, and when `parent_scope` carries none, the child simply has no
    /// workspace policy. `None` never causes a policy to be invented, and it never widens.
    /// `parent_scope` remains the source for cancellation, agent context, turn state, services, the
    /// session lease, and the live effective policy used by the fallback.
    async fn run_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
    ) -> rcode_core::CoreResult<SubagentResult>;
    /// Forks and runs multiple subagents concurrently under `parent_scope` (subject to concurrency quotas),
    /// returning results in input order. `captured_policy` carries the same `Some`/`None` semantics
    /// as `run_subagent`: `Some` feeds monotonic child narrowing for every spawned child, while
    /// `None` keeps the existing `parent_scope` inheritance fallback (derive from the inherited
    /// policy when present, no child policy when absent) without inventing a policy.
    async fn run_subagents_parallel(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        specs: Vec<SubagentSpec>,
    ) -> rcode_core::CoreResult<Vec<SubagentResult>>;
    /// Returns the currently available subagent roles and their descriptions.
    fn available_roles(&self) -> Vec<SubagentRoleInfo> {
        Vec::new()
    }
}
```

Session-store error semantics (`PROTO-API-06`): a duplicate `create_session` MUST fail without overwriting existing metadata or history; `delete_session` for a nonexistent session MUST return `Ok(())`; any other operation addressing a missing session — including `load_session` and `lease_session` — MUST return the existing `CoreError::External` variant populated with the store implementation's extension identity (for `rcode-session-store`, `extension: "session_store"`) — no new `CoreError` variant is introduced (`CTR-ERR-01`). A missing agent is not a session error: `SessionLease::load_messages` returns an empty history, and `SessionLease::fork_messages` from a missing source agent creates an empty target snapshot. An operation attempted through an already-released lease MUST fail with the same identity-populated `CoreError::External` and MUST NOT write, reuse a cached writer, or resurrect the lease; `SessionLease::release` itself is the exception and remains idempotently successful.

Create receipts (`PROTO-API-06`): `SessionController::create_session_with_receipt` is additive — `create_session` stays callable with unchanged semantics. The receipt is the exact `EventBus::publish` ID for the single `session.created` event published by that create call for the returned session on the controller's bus, or `None` when the implementation cannot attest it (the default trait method delegates and returns `None`). Implementations and callers MUST NOT fabricate, predict, or reconstruct a receipt from envelope order, `SessionId` equality, or an event counter; a caller that receives `None` MUST fall back to unattributed behavior rather than claim an observed event. Because `EventBus` event IDs are bus-local monotonic values, a receipt is meaningful only against the same `EventBus` instance and MUST NOT cross a process boundary or a restart. A receipt attests publication only; it does not guarantee that any particular observer received the event, since observer lag and bounded loss still apply (`CTR-EVT-01`). A controller that publishes `session.created` SHOULD override the companion method and return `Some(actual_id)`.

Listings and standalone reads (`PROTO-API-06`): `SessionStore::list_sessions` is the passive metadata read: it acquires no session lease and may observe storage concurrently with in-flight creates/deletes; it is sorted ascending by `SessionId` and, for a shared backend, shows sessions created by every cooperating process regardless of local liveness. The listing is deliberately non-atomic: it acquires no lease and holds no global lock, so an entry enumerated and then deleted by another cooperating process before its session directory or metadata is read MUST be treated as vanished and skipped — that vanished entry's `NotFound` MUST NOT fail the listing, and the remaining valid entries MUST still be returned in the required sort order. Only that pre-read disappearance is skippable: every other failure while listing — a permission error, malformed metadata, corruption, any other I/O error, or a `NotFound` that does not belong to the vanished entry itself — MUST propagate as the `list_sessions` error and MUST NOT be silently discarded as if the entry had been deleted. An absent backend namespace root is the initial empty namespace, not a vanished entry: the listing MUST succeed with an empty list and MUST NOT turn a missing root into an error. `SessionStore::load_session` is a standalone same-session read: it acquires that session's lease internally (waiting cancellation-safely like any other acquirer), reads the committed metadata under the lease, and releases the lease before returning. `SessionController::list_active_sessions` is process-local: it returns only sessions with a live handle and worker in this runtime (sorted ascending), excludes stored-only sessions, and is never a cluster-wide view. `attach_session` is the only transition from passive to active; it is idempotent and MUST NOT manufacture a `session.created` event or call `create_session`. `EventBus` notifications do not cross process boundaries: another process observes shared sessions through `SessionStore::list_sessions`/`load_session`, never by receiving this process's `session.*` events. The lease is a cooperative exclusion mechanism among trusted local processes, not a security sandbox; a process-local backend MAY satisfy `lease_session` with a process-local exclusive handle that never blocks on other processes.

Shared-session lease propagation (`PROTO-API-06`, `PROTO-INV-04`): turn execution acquires exactly one `SessionLease` for its session before any store access and passes that same handle explicitly to every nested agent/subagent operation; nested work MUST NOT call `lease_session` again for the same session and MUST NOT release the turn's handle, which the turn releases on every exit path, including cancellation and failure. A second acquisition — from the same process or another — waits for the current holder; no process-global registry, thread-local flag, or implicit reentry may exempt an operation from the lease. Nested work receives the actual handle explicitly (typed turn/session scope state is acceptable carriage), never a boolean "already leased" marker. Acquisition waits, including those inside `create_session`/`delete_session`/`load_session`, are cancellation-safe: they do not block the async executor, no detached blocking waiter may remain after the future is dropped, and a dropped acquisition never releases a lease it does not own. Cached writers are lease-scoped: no writer state may survive a lease gap or be reused after release, and a later acquisition MUST discard rather than reuse a writer left from an earlier lease. `SessionLease::release` explicitly flushes and discards cached writers, releases the exclusive lease, surfaces cleanup errors, and is idempotent. Dropping the last handle MUST release the underlying lease synchronously without performing an asynchronous flush and without error reporting; it discards residual writer state rather than flushing it, and MUST NOT be treated as a durability or error-reporting path. Message reads and writes for a session happen only through its lease handle; `create_session`, `delete_session`, and `load_session` acquire the lease internally, while `list_sessions` is the only passive lease-free store read.

Checkpoint fail-closed (`PROTO-API-06`): for a shared backend, checkpoint verification of a session MUST run under that session's lease and MUST fail closed when stored state changed after the checkpoint was taken; it MUST NOT overwrite newer shared state. That verification is point-in-time while the lease is held: the lease is released before the remaining restore preparation and apply, so subsequent shared-writer drift is expressly accepted and is neither revalidated nor overwritten by restore. The checkpoint participant contract itself is owned by `rcode-session-store` and the checkpoint subsystem, not by `rcode-protocol`.

Attach (`PROTO-API-06`): `SessionController::attach_session` is a standalone operation whose committed-metadata read is `SessionStore::load_session` — the lease-bound standalone read that waits cancellation-safely like any other acquirer — so attach never performs a passive metadata read and never re-enters the lease. For a session not already live in this process it reads the committed metadata via `load_session`, builds the live handle without calling `create_session`, and registers it atomically; it does not hold or acquire a `SessionLease` across handle construction, leaves stored metadata and history untouched, and emits no `session.created`. An already-live session is a no-op returning its metadata without calling the store. Two simultaneous attach calls for one ID MUST yield one live handle and both return the stored metadata; a missing stored session surfaces the store's identity error. Attach is explicit: submitting a turn for a stored-but-unattached session keeps the existing unknown-session/auto-create behavior, and this contract prescribes no frontend command.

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

- **`PROTO-API-08` (Shared Command Registry & Completion Contract)**: Enables extensions to register shared slash commands without coupling to frontends, and enables CLI/TUI and daemon frontends to share one zero-I/O command execution and completion engine (`DIR-INV-02`, `ARCH-INV-02`).

```rust
// Spec: PROTO-API-08
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandArgKind {
    None,
    FreeText,
    SessionId,
    Custom,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandSpec {
    pub name: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    pub usage: String,
    pub summary: String,
    pub takes_argument: bool,
    pub arg_kind: CommandArgKind,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandContext {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandOutput {
    pub content: String,
    #[serde(default)]
    pub is_error: bool,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
}

#[async_trait::async_trait]
pub trait SharedCommand: Send + Sync {
    fn spec(&self) -> &CommandSpec;
    async fn execute(
        &self,
        scope: &rcode_core::Scope,
        ctx: &CommandContext,
        args: Option<&str>,
    ) -> rcode_core::CoreResult<CommandOutput>;
}

pub struct CommandRegistry {
    /* thread-safe RwLock storage; Default pre-registers `/help` */
}

impl CommandRegistry {
    pub fn new() -> Self;
    pub fn register(&self, command: std::sync::Arc<dyn SharedCommand>) -> rcode_core::CoreResult<()>;
    pub fn get(&self, name_or_alias: &str) -> Option<std::sync::Arc<dyn SharedCommand>>;
    pub fn specs(&self) -> Vec<CommandSpec>;
    pub async fn execute(
        &self,
        scope: &rcode_core::Scope,
        ctx: &CommandContext,
        input: &str,
    ) -> rcode_core::CoreResult<CommandOutput>;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionSession {
    pub id: SessionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default)]
    pub focused: bool,
    #[serde(default)]
    pub busy: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionCandidate {
    pub insert_text: String,
    pub label: String,
    pub description: String,
    pub trailing_space: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionResult {
    pub candidates: Vec<CompletionCandidate>,
    pub hint: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replace_range: Option<(usize, usize)>,
}

pub fn complete_input(
    input: &str,
    cursor: usize,
    commands: &[CommandSpec],
    sessions: &[CompletionSession],
) -> Option<CompletionResult>;
```

Command registry semantics (`PROTO-API-08`): `CommandRegistry::default()` (and `new()`) pre-registers only `/help`, which reads `specs()` from the registry itself without referencing any extension or domain command. `register` validates that `spec.name` starts with `/` (and every alias starts with `/`) and rejects duplicate command names or colliding aliases with `CoreError::External`. `specs()` returns deterministic sorted `CommandSpec` entries. `execute` parses `/<cmd> [args]`, resolves by name or alias, and invokes `SharedCommand::execute`. `complete_input` is pure and zero-I/O: it matches command names/aliases by prefix when completing the command token, and matches `SessionId` / title (case-insensitive prefix) for `CommandArgKind::SessionId` arguments, returning `replace_range` in byte offsets.

- **`PROTO-API-09` (Status Bar Provider Registry & Updates)**: Provides an extension-neutral, synchronous status-item registry for CLI/TUI and daemon frontends (`DIR-INV-02`, `ARCH-INV-02`).

```rust
// Spec: PROTO-API-09
use rcode_core::Scope;
use std::collections::BTreeMap;
use std::sync::{Arc, RwLock};

pub trait StatusBarItemProvider: Send + Sync {
    fn key(&self) -> &'static str;
    fn value(&self, scope: &Scope, session_id: Option<&SessionId>) -> Option<String>;
}

#[derive(Default)]
pub struct StatusBarRegistry {
    providers: RwLock<BTreeMap<&'static str, Arc<dyn StatusBarItemProvider>>>,
}

impl StatusBarRegistry {
    pub fn new() -> Self;
    pub fn register(&self, provider: Arc<dyn StatusBarItemProvider>) -> rcode_core::CoreResult<()>;
    pub fn items(&self, scope: &Scope, session_id: Option<&SessionId>) -> BTreeMap<String, String>;
}
```

`StatusBarRegistry::default()` creates an empty registry, and provider-owning extensions share it through root `Services` using `scope.get_or_init_service(StatusBarRegistry::default)`. `register` rejects duplicate keys with `CoreError::External`. `items` evaluates providers synchronously and returns every `Some(value)` in deterministic key order (including empty strings), omitting `None`; registry access and provider callbacks perform no I/O or asynchronous work. `StatusBarUpdatedEvent` is declared in `PROTO-API-03`; `topics::STATUS_BAR_UPDATED` is the `Broadcast` topic `"status_bar.updated"`. `session_id: None` denotes a global update and `key: None` denotes all items.

### Invariants

- **`PROTO-INV-01` (Pure Contract Layer)**: `rcode-protocol` contains only DTOs, typed key/topic/hook constants, pure validation/narrowing helpers (`WorkspacePolicy::narrow`), and thin thread-safe registries/traits with zero I/O or async runtime spawning.
- **`PROTO-INV-02` (Monotonic Permission Narrowing)**: `WorkspacePolicy::narrow` MUST stay purely lexical with zero filesystem I/O, reject any child `workspace_root` outside parent `workspace_root`, take `min()` of `default_timeout_ms` and `max_output_bytes`, and compute the intersection of `allowed_commands`. The returned `ancestor_roots` MUST be derived solely from the parent as the parent's existing chain followed by the parent's own root (lexically normalized; an empty or `.` root is appended as explicit `.`, never dropped), yielding a root-first chain containing every strict ancestor. `requested.ancestor_roots` MUST be ignored and never trusted: ancestry is seeded only on the root policy or derived through `narrow` by the sanctioned writers of `CTR-API-03` (`rcode-tool-runtime` seeds the root policy, `rcode-agent-runtime` derives nested policies), and no caller may inject, shorten, or widen a chain. `WorkspacePolicy` serializes `ancestor_roots` as a required JSON array; no serde default or other empty-substitution may silently erase missing ancestry.
- **`PROTO-INV-03` (Tool Name Reservation & Visibility)**: A `ToolRegistry` name is either unreserved or owned by exactly one registry-lifetime `ToolReservation`; at most one callable `Tool` may be registered per name. A reservation is not a registration: reservation-only names are absent from `get`, `list`, and `definitions`. Only visible callable registrations are resolvable/listed. A single-name visibility change is atomic for that name; `set_visibility_batch` validates every entry (registry ownership, existing callable registration, unique names) before committing any update, and a successful batch is one atomic visibility transition, so concurrent `get`/`list`/`definitions` never observe a partially applied group. `list` and `definitions` each derive their result from one registry read snapshot, preventing a single result from mixing pre-batch and post-batch visibility. Visibility changes affect only future lookups, never `Arc<dyn Tool>` handles already returned or tool executions already in flight. Duplicate reservations/registrations/names, foreign or mismatched reservations, and reservation-only visibility changes are rejected instead of overwriting. Reservations and visibility stay fully generic: no official tool name, built-in enable flag, or extension-specific policy may be encoded in `rcode-protocol` (`PROTO-EXC-05`).
- **`PROTO-INV-04` (Session Lease Scope, Propagation, & Writer Hygiene)**: A `SessionStore` backend that is shared by more than one process (for example the shared JSONL namespace) implements `lease_session` as a per-`SessionId` exclusive lease with these properties: (a) at most one lease per session is held across all cooperating processes, and distinct session IDs never block each other; (b) a turn acquires exactly one lease before its first store access and propagates that same handle explicitly to every nested agent/subagent operation, including forks (typed scope state may carry the handle, but never a boolean "already leased" marker); it never re-acquires, never retains a lease while idle, and never relies on a process-global or thread-local reentry bypass; (c) a second acquisition for a held session — same process or another — waits cancellation-safely without blocking the async executor, and dropping the acquisition future leaves no detached blocking waiter and releases nothing it does not own; (d) cached writers are lease-scoped: no writer state outlives a lease or is reused after a lease gap, `release` flushes and discards cached writer state and surfaces cleanup errors, while dropping the last handle releases the underlying lease without an asynchronous flush or error reporting, and any later acquisition MUST discard rather than reuse a writer left from a previous lease; (e) `create_session`, `delete_session`, and `load_session` serialize with turns on the same session through the same lease; (f) `list_sessions` is the only passive lease-free metadata read, while `load_session` is a standalone leased read that waits; the passive listing is non-atomic, so an entry deleted by another cooperating process before its metadata is read is skipped rather than failing the listing, while any non-`NotFound` failure (permission, malformed metadata, corruption, or any other I/O error) is propagated as the listing error and never swallowed, and an absent backend namespace root still yields an empty successful listing rather than an error; (g) checkpoint verification of shared session state happens under the same lease at restore preflight and fails closed when the state observed there changed after the checkpoint; the lease is held only for that preflight and released before the remaining restore preparation and apply, so later shared-writer drift is accepted and is never overwritten by restore. `SessionLease` is an opaque declaration: no file handle, OS-lock type, filesystem path, or blocking-wait primitive crosses `rcode-protocol` (`PROTO-INV-01`, `PROTO-EXC-01`).

## What It MUST NOT Do

- **`PROTO-EXC-01`**: MUST NOT perform any I/O, network, or filesystem access.
- **`PROTO-EXC-02`**: MUST NOT spawn async tasks or contain agent loop / orchestration business logic.
- **`PROTO-EXC-03`**: MUST NOT implement `rcode_core::Extension` (`CORE-API-01`).
- **`PROTO-EXC-04`**: MUST NOT depend directly on `tokio`, HTTP, TLS, UI, or any crate under `extensions/`, `user_extensions/`, `presets/`, or `build_support/`.
- **`PROTO-EXC-05`**: MUST NOT encode official extension identities, built-in tool names, built-in enable flags, or `rcode-tool-runtime` configuration semantics in `ToolRegistry` or any `PROTO-API-04` type.

- **`PROTO-EXC-06`**: MUST NOT hardcode or pre-register extension-owned business commands (such as `/new`, `/sessions`, `/close`, `/model`, `/reload`, `/config`, `/switch`, or `/exit`) in `CommandRegistry` or `rcode-protocol`; only `/help` (which depends solely on `CommandRegistry::specs()`) may be pre-registered.
## Dependencies & Configuration

- **Crate Dependencies**:
  - `rcode-core` (for `CoreError`, `CoreResult`, `Scope`, `ScopeId`, `StateKey`, `HookKey`, `EventTopic`)
  - `serde` (with `derive`, `rc`), `serde_json`
  - `async-trait`
  - `futures-core` (zero-runtime `Stream` trait for `LlmEventStream`)
- **Lease and ID generation boundary**: `SessionLease` is an opaque declaration only; implementations own the OS file-lock, async backoff, and writer-cache mechanics. `rcode-protocol` gains no filesystem-locking or `uuid` dependency, and generated-ID conventions (`PROTO-API-01`) bind only the component that mints an identifier.
- **Forbidden Direct Dependencies**: Zero direct dependency on `tokio`, `reqwest`, `rustls`, filesystem crates, UI crates, or any extension/preset crate. (Note: `rcode-core` transitively brings `tokio`, which is permitted by `ARCH-INV-02`.)
- **Configuration**: Zero runtime configuration.

## Acceptance / Verification

- **`PROTO-ACC-01`**: Unit tests verify `Serialize`/`Deserialize` round-trips for all `PROTO-API-01` DTOs and all `PROTO-API-03` serializable event payloads, including a required root-first JSON-array round-trip of `WorkspacePolicy::ancestor_roots` and a deserialization failure when that field is absent (no silent empty default).
  - `ToolCallResult.is_error` round-trips through `DialogMessage::tool_result` as a boolean under `TOOL_RESULT_IS_ERROR_KEY`; legacy tool messages without the key read as success (`false`), and unrelated `extra` values remain intact.
  - Persisted `ThinkingDisplay` round-trips as assistant message metadata without changing answer content or unrelated metadata; older messages without the key remain readable.
  - Supported native dialect tags and opaque payloads round-trip through assistant messages and completed events. Missing, malformed, future, or unknown continuation envelopes do not prevent message reads but never enable replay. A legacy `dyn LlmProvider` has no continuation capability by default.
- **`PROTO-ACC-02`**: `cargo check -p rcode-protocol` succeeds with zero direct dependencies on `tokio`, HTTP/TLS, I/O, or extension crates.
- **`PROTO-ACC-03`**: Unit tests verify all `keys::*`, `topics::*`, and `hooks::*` constant names, delivery modes, and error policies match `contracts.spec.md` (`CTR-API-03`, `CTR-EVT-02`, `CTR-HOOK-02`).
- **`PROTO-ACC-04`**: Unit tests verify `ToolRegistry` (including duplicate rejection and allowlist filtering), `ProviderRegistry` (including duplicate rejection, `upsert`, and `remove`), `ArtifactStore`, `AgentMailbox` bounded FIFO overflow/drain (including the `AgentMailbox::new(0)` edge: zero capacity stays bounded, drops every incoming message, and `push` returns `true` for overflow), and `WorkspacePolicy::narrow` monotonic narrowing guarantees, including ordered multi-level ancestor-chain derivation (parent chain followed by the parent's root), isolation from `requested.ancestor_roots`, and explicit `.` preservation when the parent root is empty or `.`.
- **`PROTO-ACC-05`**: Deterministic unit tests verify `ToolRegistry` reservation/visibility semantics: `reserve` claims a name without a callable tool and rejects a name already reserved or registered; a plain `register` rejects reserved and already-registered names; `register_reserved` requires the matching registry/name, permits at most one callable registration, and supports hidden or visible initial state; hidden registrations are absent from `get`/`list`/`definitions` while `is_registered` stays `true`; reservation-only names report `is_reserved == true`/`is_registered == false`; `set_visibility` requires the owning reservation and an existing callable registration; and an `Arc<dyn Tool>` returned before hiding remains usable while future `get` calls return `None`. `list`/`definitions` order stays deterministic (ascending tool name).
- **`PROTO-ACC-06`**: Deterministic batch-visibility tests verify `set_visibility_batch` validate-all-before-commit: a batch containing one foreign/reservation-only reservation or a duplicate name is rejected and leaves every name's visibility unchanged; a valid multi-name batch switching a set of reserved tools from one visibility map to another applies as one atomic transition. Concurrent reader threads started behind a `std::sync::Barrier` repeatedly call `list`/`definitions`/`get` while the batch commits; every observed `list`/`definitions` result restricted to the batch names is exactly the old visibility map or exactly the new one (never mixed), each single-name `get` observes old or new, and an `Arc<dyn Tool>` obtained before the commit remains usable. Synchronization uses only barriers/oneshot-style gates, with no sleeps.
- **`PROTO-ACC-07`**: Deterministic mock-based tests verify the session lease surface: `dyn SessionStore` and `dyn SessionLease` are object-safe and usable behind `Arc`; `lease_session` returns a handle whose `session_id` equals the acquired ID; `append_message`/`load_messages`/`fork_messages` take no session ID and operate only on that bound session; an explicit `release` is idempotent, and operations after release return the identity-populated `CoreError::External` without writing; cloning the `Arc` does not acquire a second lease; `SessionController::load_session_messages` defaults to returning an empty vector; and `cargo check -p rcode-protocol` still shows no direct `tokio`, filesystem, or `uuid` dependency (`PROTO-ACC-02`).
- **`PROTO-ACC-08`**: Deterministic mock-based tests verify passive-listing semantics under concurrent deletion (`PROTO-API-06`, `PROTO-INV-04`): `list_sessions` acquires no lease, so a call completes while another caller holds a session lease, and the listing is non-atomic by contract. When the store reports `NotFound` for an entry enumerated before its metadata is read (simulating another cooperating process deleting that session mid-listing), the listing skips that entry and returns the remaining metadata in ascending `SessionId` order; when the store reports any non-`NotFound` failure for an entry — permission, malformed metadata, corruption, or another I/O error — the `list_sessions` call fails with that propagated error instead of silently dropping the entry; and a store whose namespace root is absent (enumeration reports `NotFound` for the root itself) still returns `Ok` with an empty list, preserving the initial empty-root semantics rather than treating the root as a vanished entry.
- **`PROTO-ACC-09`**: Unit tests verify `CommandRegistry` (`/help` pre-registration, custom `SharedCommand` registration, duplicate/alias collision rejection, deterministic `specs()`, and `execute` dispatch) and `complete_input` (command prefix matching, alias matching, `SessionId` argument filtering by ID and case-insensitive title, `replace_range` calculation, and DTO JSON round-trips).

- **`PROTO-ACC-10`**: Native-continuation tests verify `native_continuation()` is dyn-compatible and defaults to `None`, capability and envelope provider/model/dialect/scope matching, the exact closed v1 envelope schema, redacted `Debug`, and lossless opaque payload serialization. Canonical-helper tests verify the exact effective-request fields and exclusions, map-order independence, message/tool/parameter and nested-array order preservation, timestamp/display/native-key/timeout/retry independence, range and serialization errors without partial bytes, and that runtime/adapters hash the returned bytes unchanged; changed, missing, truncated, or reordered authoritative prefixes and incomplete, duplicate, orphan, or malformed tool pairs fail closed before provider I/O without dropping messages or rerunning tools.
- **`PROTO-ACC-11`**: Hook/event integration tests verify `LLM_BEFORE_REQUEST` removes only the reserved native/display keys while preserving unrelated message fields (including `TOOL_RESULT_IS_ERROR_KEY`), `LLM_AFTER_RESPONSE` does not receive native metadata, and the committed response event plus history/checkpoint reads retain the full appended message metadata.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `PROTO-DEC-01` | Structured JSON `serde_json::Map<String, Value>` for `ToolCallRequest::arguments` + `ParamType` / optional `raw_json_schema` | Flat `HashMap<String, String>` arguments | Supports real-world LLM tool schemas (arrays, integers, booleans, nested objects, safe `execute_command` argv arrays) without lossy string coercion. |
| `PROTO-DEC-02` | `LlmProvider::stream` returns `LlmEventStream` (`futures_core::Stream`) instead of a sync `FnMut(String)` callback | Sync `FnMut` closure | Eliminates the async-inside-sync impedance mismatch when publishing streaming `llm.response.chunk` events on `EventBus`. |
| `PROTO-DEC-03` | Place `SessionStore`/`SessionLease`, `SessionController`, `ProviderRegistry`, `ToolRegistry`, and `SubagentSpawner` traits in `rcode-protocol` | Put traits in concrete extensions (`agent_runtime`, `tool_runtime`) | Allows zero-coupling swapping of storage backends, LLM providers, custom tools, and subagent callers (`DIR-INV-02`, `DIR-INV-04`). |
| `PROTO-DEC-04` | Enforce "zero direct `tokio` dependency" rather than "zero transitive `tokio`" | Split `rcode-core` into an extra `rcode-types` crate | Resolves the transitive contradiction cleanly while keeping workspace crate count lean. |
| `PROTO-DEC-05` | Expose `ToolExecutor` and `MetricsReader` traits in `rcode-protocol` and add `extra` JSON maps to core extensible DTOs | Route tool execution without caller `Scope`; expose concrete `ObservabilityMetrics` from `rcode-observability`; keep DTOs strictly closed | Preserves exact caller scope propagation, enforces `ARCH-INV-02` zero sibling coupling for metrics queries, and lets new features persist/pass custom fields without editing `rcode-protocol` (`DIR-INV-04`). |
| `PROTO-DEC-06` | Registry-lifetime name reservations plus per-registration `ToolVisibility` gated by an opaque `ToolReservation` handle, with hidden registrations still counted as callable registrations | Unregister/re-register built-ins on every toggle; name-only hiding without ownership; separate wrapper registries per built-in | Keeps ownership and duplicate handling centralized and generic, lets disabled tools retain their name claim without becoming callable, and makes toggles atomic for future lookups without invalidating in-flight handles (`PROTO-INV-03`). |
| `PROTO-DEC-07` | Ownership-checked batch visibility transaction (`set_visibility_batch`) with validate-all-before-commit and one atomic registry transition, plus single-read-snapshot `list`/`definitions` | Sequential per-tool `set_visibility` calls; optimistic apply-then-rollback | Guarantees concurrent readers never observe a partially switched built-in group while keeping already-resolved handles stable (`PROTO-INV-03`, `PROTO-ACC-06`). |
| `PROTO-DEC-08` | Lease-bound session handle (`SessionStore::lease_session` returning an opaque `SessionLease`) explicitly propagated through one turn and all of its nested subagents, with passive lease-free listings, leased standalone metadata reads, and explicit `attach_session` | A separate optional lease service discovered from `Scope`; a process-global/thread-local "lease held" flag with implicit store reentry; retaining writers or leases across idle gaps | Makes the single cross-process exclusion point explicit in the type system, lets each turn share one handle without global reentry, and prevents writes outside a lease or reuse of writers after a lease gap (`PROTO-INV-04`). |
