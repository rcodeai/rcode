# Shared Domain Protocol Specification (`rcode-protocol`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `PROTO`

## Purpose

`rcode-protocol` (`protocol/`) is a thin, zero-I/O shared core domain protocol crate sitting between `rcode-core` and extensions (`extensions/*`, `user_extensions/*`). It defines frozen core domain identifiers, extensible conversation/tool/LLM/session/subagent DTOs (`extra` slots), shared `Services` trait/registry contracts, and compile-time typed `StateKey`/`HookKey`/`EventTopic` constants — allowing all 8 official extensions and arbitrary user extensions to interoperate cleanly with zero sibling coupling (`DIR-INV-02`, `ARCH-INV-01`, `ARCH-INV-02`). New independent feature domains MAY publish separate thin `*-contract` crates (`CTR-API-04`, `ARCH-DEC-09`) instead of editing `rcode-protocol`.

## Responsibilities

- **Domain Identifiers & Extensible DTOs (`PROTO-API-01`)**: Strongly typed IDs (`SessionId`, `AgentId`, `TurnId`), conversation messages (`Role`, `DialogMessage`, `TokenUsage`, `FinishReason`), structured JSON tool calls (`ToolCallRequest`, `ToolCallResult`), session metadata, subagent descriptors, and workspace policies — with `extra: serde_json::Map<String, Value>` extension slots on core extensible DTOs and an explicit unknown tool-outcome message marker so new features persist and pass custom metadata without modifying `rcode-protocol`.
- **Typed `StateKey<T>` Constants, `ArtifactStore`, & `AgentMailbox` (`PROTO-API-02`)**: Canonical domain state keys matching `CTR-API-03`, thread-safe `ArtifactStore` for `ContextMode::SharedWorkspace` subagents, and bounded per-agent `AgentMailbox`.
- **Typed `EventTopic<T>`, `HookKey<P>`, & Canonical Payloads (`PROTO-API-03`)**: Canonical compile-time typed topic/hook constants and payload structs matching `CTR-EVT-02` and `CTR-HOOK-02`.
- **Tool Contract, Registry, & `ToolExecutor` (`PROTO-API-04`)**: Structured JSON `ParameterSchema`, `ToolDefinition`, async `Tool` trait taking the caller-captured `&WorkspacePolicy`, thread-safe `ToolRegistry` with generic registry-lifetime name reservations and per-registration visibility (supporting narrowed view filtering for subagents and ownership-safe dynamic enable/disable), and `ToolExecutor` service trait executing tool batches directly under the caller's `&Scope`.
- **LLM Provider Contract & Registry (`PROTO-API-05`)**: `LlmRequest`, ordinary LLM response/stream DTOs including optional positive successful streamed-HTTP-request timing, optional out-of-band prompt-cache methods, async `LlmProvider` trait, and thread-safe `ProviderRegistry` (supporting registration, hot upsert, and removal).
- **Session Store, Session Lease, Session Controller, & Subagent Spawner Traits (`PROTO-API-06`)**: Async `SessionStore`, `SessionLease`, `SessionController`, and `SubagentSpawner` traits so storage backends, frontends, and tools/user extensions never couple to `rcode-agent-runtime` or `rcode-session-store`. A shared multiwriter backend exposes per-session exclusive leases through a session-bound `SessionLease` handle, including optional per-agent prompt-cache operations, durable paired request-output metrics, and raw historical stream-output metrics, distinguishes passive stored-session listings from process-local active listings, admits already-stored sessions through explicit attach, and adds passive stored-session discovery plus an immediate typed snapshot for process-local live status without acquiring a store lease or attaching.
- **Read-Only Metrics Contract (`PROTO-API-07`)**: `AgentMetrics` DTO and read-only `MetricsReader` service trait so frontends and user extensions can query live observability metrics without depending on `rcode-observability`.
- **Shared Command Registry & Completion (`PROTO-API-08`)**: Serializable `CommandSpec` / `CommandArgKind`, `CommandContext`, `CommandOutput`, `SharedCommand` trait, thread-safe `CommandRegistry` (pre-registering only `/help`), and pure `complete_input` helper with `CompletionSession` / `CompletionCandidate` / `CompletionResult` so extensions register shared commands and both CLI/TUI and daemon frontends share one command/completion engine.
- **Shared Status Bar Provider Registry, Token Scanner, Safe Projection, & Updates (`PROTO-API-09`)**: A shared zero-I/O registry of synchronous `StatusBarItemProvider`s, a borrowed token scanner and typed safe display projection for both frontends, and a typed `status_bar.updated` broadcast event for status changes.
- **Anchored Session Replay & Exact Metrics Lookup (`PROTO-API-01`, `PROTO-API-06`)**: Runtime-owned message anchors support additive root/registered-child final-reply replay over existing histories, and optional exact-record batch reads reuse the existing turn journal.
- **Shared Per-Turn Footer Projection (`PROTO-API-09`)**: A pure typed projection formats only selected values from one exact `TurnMetricsView`, including a coverage-qualified successful-request output estimate, for the TUI and daemon without changing session-summary placeholders.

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
/// Reserved `DialogMessage.extra` key for an explicit unknown tool-execution outcome.
pub const TOOL_RESULT_OUTCOME_KEY: &str = "tool_result_outcome";
/// The only defined value for `TOOL_RESULT_OUTCOME_KEY`.
pub const TOOL_RESULT_OUTCOME_UNKNOWN: &str = "outcome_unknown";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThinkingDisplay {
    pub turn_id: TurnId,
    pub text: String,
}

/// Reserved `DialogMessage.extra` key for an assistant-only provider-native continuation envelope (`PROTO-API-05`).
pub const PROVIDER_CONTINUATION_KEY: &str = "provider_continuation";

/// Reserved `DialogMessage.extra` key for a Runtime-authored input/final-reply display anchor.
pub const TURN_DISPLAY_ANCHOR_KEY: &str = "turn_display_anchor";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnDisplayAnchorKind {
    ExecutionInput,
    FinalReply,
}

/// Exact origin and execution provenance for one persisted input or accepted final reply.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TurnDisplayAnchor {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub record_id: String,
    pub root_record_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_record_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_agent_id: Option<AgentId>,
    pub kind: TurnDisplayAnchorKind,
    /// Present only on a child `FinalReply`; unique and nonwrapping within `root_record_id`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_reply_ordinal: Option<u64>,
}

impl DialogMessage {
    pub fn system(content: impl Into<String>, timestamp_ms: u64) -> Self;
    pub fn user(content: impl Into<String>, timestamp_ms: u64) -> Self;
    pub fn assistant(content: impl Into<String>, tool_calls: Vec<ToolCallRequest>, timestamp_ms: u64) -> Self;
    /// Builds a `Role::Tool` message, copying `call_id` to `tool_call_id`, `output` to `content`,
    /// and `is_error` as a JSON boolean to `extra[TOOL_RESULT_IS_ERROR_KEY]` (including `false`).
    pub fn tool_result(result: &ToolCallResult, timestamp_ms: u64) -> Self;
    /// Builds a `Role::Tool` error result stating that no outcome was observed and side effects
    /// may have occurred; records no fabricated `ToolCallResult`.
    pub fn tool_outcome_unknown(call_id: String, timestamp_ms: u64) -> Self;
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenUsage {
    pub input_tokens: u64,
    pub output_tokens: u64,
    /// Optional normalized provider-reported measurements, independent of the legacy counts.
    #[serde(default, skip_serializing_if = "TokenMeasurements::is_empty")]
    pub measured: TokenMeasurements,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TokenMeasurements {
    pub input_tokens: Option<u64>,
    pub output_tokens: Option<u64>,
    pub cache_read_input_tokens: Option<u64>,
    pub cache_write_input_tokens: Option<u64>,
}

/// Append-ordered session aggregate of independent turn metric records.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnMetricsSummary {
    pub root_turns: u64,
    pub subagent_turns: u64,
    /// Session-wide totals across root and every subagent execution exactly once.
    pub totals: TurnMetricsTotals,
    /// Totals from non-root execution records only, each counted exactly once.
    /// `None` represents a legacy serialized summary without this aggregate; it is
    /// not equivalent to a measured zero. New journal summaries use `Some`, including
    /// when the journal contains no child records.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagent_totals: Option<TurnMetricsTotals>,
    pub last_root_turn: Option<TurnMetricsRecord>,
}

/// One execution record plus an optional derived total across fully reported input and output tokens.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnMetricsView {
    /// Serialized as the record's fields, not a nested `record` object.
    #[serde(flatten)]
    pub record: TurnMetricsRecord,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_tokens: Option<u64>,
}

/// One append-ordered page of session journal records.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnMetricsPage {
    pub records: Vec<TurnMetricsView>,
    pub next_cursor: Option<String>,
}

impl TurnMetricsSummary {
    /// Adds one record once, preserving append order for the last root turn.
    pub fn push(&mut self, record: &TurnMetricsRecord);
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
    /// Validated point-in-time parent history, excluding only the active trailing tool batch
    /// when applicable (`PROTO-API-06`); subsequent writes diverge.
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

Outcome-unknown tool messages (`PROTO-API-01`): `TOOL_RESULT_OUTCOME_KEY` is reserved for `Role::Tool`, and its only defined value is the string `TOOL_RESULT_OUTCOME_UNKNOWN` (`"outcome_unknown"`). `DialogMessage::tool_outcome_unknown` sets `tool_call_id = Some(call_id)`, leaves `tool_calls` empty, sets `TOOL_RESULT_IS_ERROR_KEY` to JSON `true`, and sets this outcome marker. Its content states that no outcome was observed and side effects may have occurred; it carries no raw call/result values and does not construct a `ToolCallResult`. Preserve unrelated `extra` entries. The marker is valid only in this exact error-result shape and when paired with its corresponding assistant call (`PROTO-API-05`).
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

- **`PROTO-API-03` (Typed `EventTopic<T>`, `HookKey<P>`, & Payloads)**: Mirrors `CTR-EVT-02` and `CTR-HOOK-02` with compile-time payload binding. `StatusBarUpdatedEvent` and its topic shape remain unchanged; exact scoped attach/activity invalidations and the root/global `live_session_count` invalidation follow `CTR-EVT-02`.

The `llm.response.chunk` and `llm.response.completed` payloads carry the optional `llm_call_id` identity for one actual provider-method invocation. Every answer-text chunk and its accepted completion from the same invocation use the same ID; distinct invocations within one root or child execution use distinct IDs. An ID is meaningful only with the existing payload `session_id`, `agent_id`, and `turn_id` plus the exact existing `Turn Scope` (`EventEnvelope.scope_id`) and its `EventEnvelope.scope_lineage`; it is execution-scoped, not globally unique, and equal bare integers from different executions do not correlate. A completion synthesized without a provider-method invocation has no ID. The field does not alter the envelope, topic delivery, or any other event or response DTO.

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_metrics: Option<TurnMetricsView>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_metrics: Option<TurnMetricsView>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub llm_call_id: Option<u64>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub llm_call_id: Option<u64>,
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

Status invalidation authority (`PROTO-API-03`, `CTR-EVT-02`): `StatusBarUpdatedEvent` remains value-free and unchanged. A real runtime attach publishes `StatusBarUpdatedEvent { session_id: Some(attached_session_id), key: None }` under that exact `Session Scope`, in addition to the separate root-scoped live-membership invalidation; an already-live attach no-op emits neither attach invalidation nor `session.created`. On an actual change to the runtime worker's queued-or-running busy boolean, the runtime may publish `StatusBarUpdatedEvent { session_id: Some(session_id), key: Some("session_state") }` under the affected `Session Scope`; it carries no state value and is not gated on a selected template, a watch, or a registered provider. A bar watch may derive a value-free repaint hint from this canonical scoped event but MUST NOT replace it. Existing create, close, metadata, and root-completion lifecycle-to-status bridges remain in force, without duplicate invalidations for the same change. The root/global live-count invalidation remains exactly `StatusBarUpdatedEvent { session_id: None, key: Some("live_session_count") }`, only for observable process-local live-membership changes; it carries no count or session IDs and is not a provider value.
For new live-incarnation status GET/watch correlation only (not legacy `status.updated` routing), accept a session-scoped envelope only when its `scope_id` is the authoritative current `Session Scope` or its existing `scope_lineage` verifies that same scope as the publisher's session ancestor. A bare `SessionId`, metadata equality, event-ID order, or arbitrary descendant `scope_id` is not an incarnation match.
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
    /// Positive monotonic duration of the successful streamed HTTP request attempt; absent otherwise.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_output_duration_ns: Option<std::num::NonZeroU64>,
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


/// Versioned opaque cache-routing identity; `digest` is 64 lowercase hexadecimal SHA-256 digits.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromptCacheBinding {
    pub version: u32,
    pub digest: String,
}


/// Closed cache behavior metadata. It contains no prompt, native payload, or remote cache ID.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum PromptCacheStrategy {
    OpenaiResponses {
        /// Opaque stable affinity value; 64 lowercase hexadecimal SHA-256 digits.
        affinity: String,
    },
    AnthropicMessagesAuto,
    Implicit,
}

/// A validated cache candidate returned out of band by a provider attempt.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromptCacheCandidate {
    pub version: u32,
    pub binding: PromptCacheBinding,
    pub strategy: PromptCacheStrategy,
}

/// One per-agent cache record. `agent_id` is the lease-method key, not duplicated here.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SessionPromptCache {
    pub version: u32,
    pub binding: PromptCacheBinding,
    pub strategy: PromptCacheStrategy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage: Option<TokenMeasurements>,
}

/// Invocation-only provider context; fields are private and it is not a DTO.
#[derive(Clone)]
pub struct PromptCacheContext {
    records: Vec<SessionPromptCache>,
    seed: [u8; 32],
}

impl PromptCacheContext {
    pub fn new(records: Vec<SessionPromptCache>, seed: [u8; 32]) -> Self;
    pub fn records(&self) -> &[SessionPromptCache];
    /// Recovers the owned records after a provider call without cloning them.
    pub fn into_records(self) -> Vec<SessionPromptCache>;
    /// Per-execution opaque random seed; never persisted or exposed to hooks/events.
    pub fn opaque_seed(&self) -> &[u8; 32];
}

impl std::fmt::Debug for PromptCacheContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result;
}

/// A normal response and its separate optional cache candidate.
pub struct LlmPromptCacheResponse {
    pub response: LlmResponse,
    pub candidate: Option<PromptCacheCandidate>,
}
/// A stream-scoped candidate with provider-side validation approval.
/// This wrapper and its approval token are invocation-only and have no serde representation.
pub struct PromptCacheStreamCandidate {
    candidate: PromptCacheCandidate,
    approved: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

pub struct PromptCacheStreamApproval {
    approved: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl From<PromptCacheCandidate> for PromptCacheStreamCandidate {
    /// Wraps an ordinary candidate already known valid by the provider as approved.
    fn from(candidate: PromptCacheCandidate) -> Self;
}

impl PromptCacheStreamCandidate {
    /// Creates a pending candidate and its stream-bound approval token, initially false.
    pub fn deferred(candidate: PromptCacheCandidate) -> (Self, PromptCacheStreamApproval);
    /// Returns the candidate only after provider-side approval.
    pub fn into_approved(self) -> Option<PromptCacheCandidate>;
}

impl PromptCacheStreamApproval {
    /// Approves the candidate after full stream and tail validation.
    pub fn approve(&self);
}


/// The ordinary stream and its separate optional candidate; the candidate is usable only
/// if that stream yields an accepted terminal `Completed` response.
pub struct LlmPromptCacheStream {
    pub stream: LlmEventStream,
    pub candidate: Option<PromptCacheStreamCandidate>,
}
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
    /// Optional cache-aware path. The legacy default delegates unchanged and returns no candidate.
    async fn complete_with_cache(
        &self,
        scope: &Scope,
        req: &LlmRequest,
        _cache: &PromptCacheContext,
    ) -> rcode_core::CoreResult<LlmPromptCacheResponse> {
        Ok(LlmPromptCacheResponse { response: self.complete(scope, req).await?, candidate: None })
    }
    /// Optional cache-aware path. The legacy default delegates unchanged and returns no candidate.
    async fn stream_with_cache(
        &self,
        scope: &Scope,
        req: &LlmRequest,
        _cache: &PromptCacheContext,
    ) -> rcode_core::CoreResult<LlmPromptCacheStream> {
        Ok(LlmPromptCacheStream { stream: self.stream(scope, req).await?, candidate: None })
    }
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

`LlmResponse.request_output_duration_ns` is an optional positive duration obtained by checked subtraction of monotonic timestamps for the successfully accepted streamed HTTP request that produced the response. A provider MUST measure it from immediately before dispatching the successful HTTP attempt, after request preparation, through completion of the response-body read that supplies its accepted native terminal frame. Only that attempt contributes; failed attempts and retry backoff are excluded. The duration includes network delivery, provider queueing and prefill, hidden generation, and proxy delivery; it excludes independent tool-execution gaps, can understate decoding, and is not a measurement or claim of model decode speed. One buffered body read may supply the accepted terminal; no number of fragments or visible-text classification is required. Complete-only, synthetic, failed or cancelled responses, and unavailable, zero, or overflowing timing provide no duration.

For a strict Responses stream, the response is published only after its existing clean-EOF and tail validation succeeds, but the duration stops at the terminal-frame read and excludes the EOF tail; invalid tail data means no accepted response or duration. Existing Chat `[DONE]` compatibility is unchanged: `[DONE]` remains an accepted terminal when `finish_reason` is missing.
This JSON field defaults to `None` when absent and `None` is omitted when serializing; zero is invalid. `stream_output_duration_ns` is not an alias or fallback. This is a source-level replacement, so direct `LlmResponse` struct literals must initialize `request_output_duration_ns`, typically to `None`. No stream event variant or provider method is added.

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

Session prompt-cache records (`PROTO-API-05`, `PROTO-API-06`) are version 1, closed, nonsecret metadata. `SessionPromptCache.version`, `PromptCacheCandidate.version`, and `PromptCacheBinding.version` MUST equal `1`; unsupported versions, malformed digests, or unknown fields/strategies are invalid cache state. The binding digest is domain-separated SHA-256 over length-prefixed exact provider registration ID, requested model, closed provider dialect, exact resolved endpoint, configured nonsecret prompt-cache scope, and closed cache policy. Only its digest is stored: credentials, raw provider/model/dialect/scope/route labels, endpoint, prompt, native payload, and remote response/cache identifiers MUST NOT appear in a record. `SessionPromptCache.usage` is optional normalized `TokenMeasurements`; no raw usage payload is retained.

`PromptCacheStrategy` has only `OpenaiResponses`, `AnthropicMessagesAuto`, and `Implicit`. OpenAI affinity is a separate opaque 64-character lowercase hexadecimal value bound to the session/agent cache record; it carries no prompt text or boundary descriptor. `AnthropicMessagesAuto` and `Implicit` carry no additional values. No cache field is added to `LlmRequest`, `LlmResponse`, `LlmStreamEvent`, hook/event payloads, `ProviderContinuation`, or `native_continuation_prefix_bytes`; prompt caching remains independent of native continuation and its fingerprint.

`PromptCacheContext` is invocation-only and has no serde representation. The runtime keeps an owned current record vector and one fresh opaque 32-byte random seed per agent execution, constructs a context from the current records for each provider call, and passes it only by borrow. After the call returns, the runtime may consume the context with `into_records` to recover the owned records without cloning, upsert an accepted candidate, and use the resulting vector for the next call while reusing the same seed. Providers receive only the borrowed context and may read its records and seed through the existing accessors only to select or derive safe cache metadata. A stream candidate uses `PromptCacheStreamCandidate`: `From<PromptCacheCandidate>` wraps an already-known candidate as approved; `deferred` returns a pending candidate plus an initially-false `PromptCacheStreamApproval`, which the provider approves only after validating the full stream tail. Runtime calls `into_approved` only after the stream's terminal `Completed` response is accepted. Candidates remain separate from ordinary response/stream data and never enter hooks, events, or `LlmStreamEvent`.

Shared tool-history validation (`PROTO-API-05`) is pure and available to protocol consumers:

```rust
pub fn validate_tool_history(messages: &[DialogMessage]) -> Result<(), String>;
pub fn child_history_prefix<'a>(
    messages: &'a [DialogMessage],
    active_call_ids: Option<&[String]>,
) -> Result<&'a [DialogMessage], String>;
```

`validate_tool_history` preserves the runtime's structural checks: only assistant messages may contain tool calls; each call has a nonempty ID and name, and IDs are unique within its batch; each assistant batch is followed immediately by exactly ordered `Role::Tool` results whose `tool_call_id`s match, with no tool calls on results or unmatched results. `TOOL_RESULT_IS_ERROR_KEY` is forbidden on non-tool messages and, when present on a tool result, must be a JSON boolean; absence remains legacy success (`false`). `TOOL_RESULT_OUTCOME_KEY`, when present, is valid only as the string `TOOL_RESULT_OUTCOME_UNKNOWN` on a paired `Role::Tool` result with `TOOL_RESULT_IS_ERROR_KEY == true`; other values, roles, or marker shapes fail validation. An unknown-outcome message is replayed as an ordinary paired tool result and MUST NOT cause the tool to be re-executed. The helper does not inspect provider-continuation metadata. Errors use value-free diagnostic text and expose no message content, IDs, or raw metadata.

`child_history_prefix` with `active_call_ids = None` validates the entire history and returns the same full slice. With `Some(ids)`, it requires a nonempty, duplicate-free ordered ID list exactly matching the `tool_calls` IDs of the final `Role::Assistant` message; that trailing assistant call batch must otherwise be structurally valid, including absence of reserved tool-result markers. It excludes only that one trailing assistant message, validates the retained prefix with `validate_tool_history`, and returns the original borrowed prefix without rewriting any message or `extra` value. A missing/non-assistant/non-trailing batch, any ID or order mismatch, a malformed active batch, or malformed retained history returns an error.

The diagnostics returned by these pure helpers are validation results only; callers map them through their existing `CoreError` paths.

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
    /// Copies the exact point-in-time message snapshot from `source_agent` to `target_agent`;
    /// a missing `source_agent` yields an empty target snapshot.
    async fn fork_messages(&self, source_agent: &AgentId, target_agent: &AgentId) -> rcode_core::CoreResult<()>;
    /// Child-only history snapshot; `None` retains validated complete history, while `Some`
    /// identifies the ordered live call batch to exclude from the trailing assistant message.
    /// Backward-compatible default: for `None`, load and validate the source before delegating
    /// exact `fork_messages` while parent history is paused; `Some` is explicitly unsupported.
    /// Any default error leaves the target unchanged.
    async fn fork_child_messages(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
        active_call_ids: Option<Arc<[String]>>,
    ) -> rcode_core::CoreResult<()>;
    /// Records one admitted execution; `false` means the backend does not support the journal.
    async fn record_turn_metrics(&self, record: &TurnMetricsRecord) -> rcode_core::CoreResult<bool>;
    /// Loads the session's summary; `None` means unsupported, not zero recorded turns.
    async fn summarize_turn_metrics(&self) -> rcode_core::CoreResult<Option<TurnMetricsSummary>>;
    /// Loads an append-ordered page; `None` means this legacy backend does not support paging.
    /// `limit` MUST be in `1..=64`; `after_record_id` is an exact same-session cursor.
    async fn load_turn_metrics_page(
        &self,
        _after_record_id: Option<&str>,
        _limit: usize,
    ) -> rcode_core::CoreResult<Option<TurnMetricsPage>> {
        Ok(None)
    }
    /// Registers immutable ownership under the bound session; `false` means unsupported.
    async fn register_child_conversation(&self, child: &ChildConversation) -> rcode_core::CoreResult<bool>;
    /// Loads a registered identity in this session; missing and unsupported return `None`.
    async fn load_child_conversation(&self, child_agent_id: &AgentId) -> rcode_core::CoreResult<Option<ChildConversation>>;
    /// Lists immutable registrations in this session; `None` means unsupported, not empty.
    /// Implementations return each exact child identity once in ascending `child_agent_id` order.
    async fn list_child_conversations(&self) -> rcode_core::CoreResult<Option<Vec<ChildConversation>>> {
        Ok(None)
    }
    /// Selects exact same-session records in journal append order; `None` means unsupported.
    /// At most 2,000 supplied IDs are accepted; duplicates do not duplicate results.
    async fn load_turn_metrics_by_record_ids(
        &self,
        _record_ids: &[String],
    ) -> rcode_core::CoreResult<Option<Vec<TurnMetricsView>>> {
        Ok(None)
    }
    /// Loads only this agent's cache records; a legacy implementation defaults to an empty cache.
    async fn load_prompt_cache(&self, _agent_id: &AgentId) -> rcode_core::CoreResult<Vec<SessionPromptCache>> {
        Ok(Vec::new())
    }
    /// Merges these records for this agent; `false` means unsupported. Never replaces a whole map.
    async fn store_prompt_cache(
        &self,
        _agent_id: &AgentId,
        _records: &[SessionPromptCache],
    ) -> rcode_core::CoreResult<bool> {
        Ok(false)
    }
    /// Explicitly ends the lease: flushes and releases the exclusive lease, discards any cached
    /// writer state for the session, and returns cleanup errors. Idempotent; a second call returns
    /// `Ok(())`. Dropping the last handle releases the lease synchronously without an asynchronous
    /// flush and cannot surface errors; it discards residual writer state, so `Drop` MUST NOT be
    /// used as a durability or error-reporting substitute for `release`.
    async fn release(&self) -> rcode_core::CoreResult<()>;
}

/// Immediate process-local status snapshot for one session already live in this controller.
/// This is not a durable or cross-source atomic snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveSessionStatus {
    /// Identity of this live handle's current `Session Scope`, used only to fence incarnations.
    pub scope_id: rcode_core::ScopeId,
    /// The live handle's current title; never a synthesized ID fallback.
    pub title: Option<String>,
    pub created_at_ms: u64,
    /// True while the worker has queued or running work for this session.
    pub busy: bool,
    /// True only while a root-session execution is actively running; queued work alone is false.
    pub turn_active: bool,
    /// The currently effective primary model, only when available as a valid typed model.
    pub primary_model: Option<ModelSpec>,
    /// Busy live sessions other than the requested session; `None` means not requested.
    pub background_busy_count: Option<usize>,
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
    /// Passive metadata discovery from the configured store or the runtime's internal fallback.
    /// Uses the existing non-atomic, lease-free listing semantics; it does not establish liveness
    /// or attach any session. The default reports unsupported rather than returning an empty list.
    async fn list_stored_sessions(&self) -> rcode_core::CoreResult<Vec<SessionMeta>> {
        Err(rcode_core::CoreError::External {
            extension: "session_controller".to_string(),
            message: "list_stored_sessions is unsupported".to_string(),
        })
    }
    /// Immediate process-local snapshot. `Ok(None)` means the target is not live in this process;
    /// unsupported implementations return an error instead. The default never fabricates an idle
    /// snapshot.
    async fn read_live_session_status(
        &self,
        _session_id: &SessionId,
        _include_background_busy: bool,
    ) -> rcode_core::CoreResult<Option<LiveSessionStatus>> {
        Err(rcode_core::CoreError::External {
            extension: "session_controller".to_string(),
            message: "read_live_session_status is unsupported".to_string(),
        })
    }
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
    /// Loads committed metrics with a standalone session read; returns `None` when unsupported.
    async fn load_turn_metrics_summary(&self, session_id: &SessionId) -> rcode_core::CoreResult<Option<TurnMetricsSummary>>;
    /// Standalone session page read; `None` means unsupported, not an empty journal.
    /// `limit` MUST be in `1..=64`; `after_record_id` is an exact same-session cursor.
    async fn load_turn_metrics_page(
        &self,
        _session_id: &SessionId,
        _after_record_id: Option<&str>,
        _limit: usize,
    ) -> rcode_core::CoreResult<Option<TurnMetricsPage>> {
        Ok(None)
    }
    /// Standalone exact-ID lookup under one session lease; `None` means unsupported.
    /// Results contain only requested records, in journal append order.
    async fn load_turn_metrics_by_record_ids(
        &self,
        _session_id: &SessionId,
        _record_ids: &[String],
    ) -> rcode_core::CoreResult<Option<Vec<TurnMetricsView>>> {
        Ok(None)
    }
    /// Optional additive replay read. `None` means unsupported; supported reads preserve
    /// ordinary root history even when optional child enumeration/history is unavailable.
    async fn load_session_replay(
        &self,
        _session_id: &SessionId,
        _max_child_replies: usize,
    ) -> rcode_core::CoreResult<Option<SessionReplay>> {
        Ok(None)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SubagentSpec {
    pub name: Option<String>,
    pub task: String,
    /// Explicitly continue a registered directly owned child; absent means a new child.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resume_agent_id: Option<AgentId>,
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
pub struct ChildConversation {
    pub child_agent_id: AgentId,
    pub parent_agent_id: AgentId,
    pub role: Option<String>,
    pub context_mode: ContextMode,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionReplayChildReply {
    /// Accepted final answer content only; child task, tool, thinking, and other history are excluded.
    pub content: String,
    pub anchor: TurnDisplayAnchor,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SessionReplay {
    /// The ordinary root-agent history in its original order and with its existing message metadata.
    pub root_messages: Vec<DialogMessage>,
    /// Only authenticated, registered child final replies selected by `max_child_replies`.
    pub child_replies: Vec<SessionReplayChildReply>,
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

Child-history fork semantics (`PROTO-API-06`): Every successful `fork_messages` remains the exact compatibility operation: it copies the point-in-time source history without validation, filtering, or metadata interpretation. `fork_child_messages` is child-only and uses `child_history_prefix` (`PROTO-API-05`) on the source snapshot before any target-history mutation. With `None`, it retains and validates the entire source history. With `Some(active_call_ids)`, it excludes only the final assistant message whose complete ordered call-ID list matches the active batch, then validates the retained prefix. A validation or ID-mismatch error MUST leave the target history unchanged; the method does not register a child, and callers MUST NOT register one until this method succeeds. The backward-compatible trait default supports only `None`: while the parent history is paused, it loads and validates the source with `validate_tool_history` and delegates to exact `fork_messages` only on success. That default returns an existing `CoreError` without target mutation for invalid history; `Some` is explicitly unsupported by the default and returns an error without mutation. Official stores implement `Some`.

Prompt-cache lease contract (`PROTO-API-06`): cache reads and merges address only the bound session and supplied `AgentId`; defaults preserve legacy implementations (`load_prompt_cache` returns empty and `store_prompt_cache` returns `false`). Cache reads and writes use the active lease, follow its cancellation/admission and released-handle rules, and do not reacquire a lease. Implementations merge only the supplied agent's records keyed by binding version and digest; callers cannot replace a session-wide map. Cache failures are optional and MUST NOT turn history, fork, restore, or turn operations into failures. The cache is not inherited by either fork method.

Session-store error semantics (`PROTO-API-06`): a duplicate `create_session` MUST fail without overwriting existing metadata or history; `delete_session` for a nonexistent session MUST return `Ok(())`; any other operation addressing a missing session — including `load_session` and `lease_session` — MUST return the existing `CoreError::External` variant populated with the store implementation's extension identity (for `rcode-session-store`, `extension: "session_store"`) — no new `CoreError` variant is introduced (`CTR-ERR-01`). A missing agent is not a session error: `SessionLease::load_messages` returns an empty history, and `SessionLease::fork_messages` from a missing source agent creates an empty target snapshot except for the explicitly declared JSONL case-variant storage-identity failures in `STR-API-03`. Those failures do not alter missing-source `load_messages` behavior. An operation attempted through an already-released lease MUST fail with the same identity-populated `CoreError::External` and MUST NOT write, reuse a cached writer, or resurrect the lease; `SessionLease::release` itself is the exception and remains idempotently successful.

Create receipts (`PROTO-API-06`): `SessionController::create_session_with_receipt` is additive — `create_session` stays callable with unchanged semantics. The receipt is the exact `EventBus::publish` ID for the single `session.created` event published by that create call for the returned session on the controller's bus, or `None` when the implementation cannot attest it (the default trait method delegates and returns `None`). Implementations and callers MUST NOT fabricate, predict, or reconstruct a receipt from envelope order, `SessionId` equality, or an event counter; a caller that receives `None` MUST fall back to unattributed behavior rather than claim an observed event. Because `EventBus` event IDs are bus-local monotonic values, a receipt is meaningful only against the same `EventBus` instance and MUST NOT cross a process boundary or a restart. A receipt attests publication only; it does not guarantee that any particular observer received the event, since observer lag and bounded loss still apply (`CTR-EVT-01`). A controller that publishes `session.created` SHOULD override the companion method and return `Some(actual_id)`.

Listings and standalone reads (`PROTO-API-06`): `SessionStore::list_sessions` is the passive metadata read: it acquires no session lease and may observe storage concurrently with in-flight creates/deletes; it is sorted ascending by `SessionId` and, for a shared backend, shows sessions created by every cooperating process regardless of local liveness. The listing is deliberately non-atomic: it acquires no lease and holds no global lock, so an entry enumerated and then deleted by another cooperating process before its session directory or metadata is read MUST be treated as vanished and skipped — that vanished entry's `NotFound` MUST NOT fail the listing, and the remaining valid entries MUST still be returned in the required sort order. Only that pre-read disappearance is skippable: every other failure while listing — a permission error, malformed metadata, corruption, any other I/O error, or a `NotFound` that does not belong to the vanished entry itself — MUST propagate as the `list_sessions` error and MUST NOT be silently discarded as if the entry had been deleted. An absent backend namespace root is the initial empty namespace, not a vanished entry: the listing MUST succeed with an empty list and MUST NOT turn a missing root into an error. `SessionStore::load_session` is a standalone same-session read: it acquires that session's lease internally (waiting cancellation-safely like any other acquirer), reads the committed metadata under the lease, and releases the lease before returning. `SessionController::list_active_sessions` is process-local: it returns only sessions with a live handle and worker in this runtime (sorted ascending), excludes stored-only sessions, and is never a cluster-wide view. `attach_session` is the only transition from passive to active; it is idempotent and MUST NOT manufacture a `session.created` event or call `create_session`. `EventBus` notifications do not cross process boundaries: another process observes shared sessions through `SessionStore::list_sessions`/`load_session`, never by receiving this process's `session.*` events. The lease is a cooperative exclusion mechanism among trusted local processes, not a security sandbox; a process-local backend MAY satisfy `lease_session` with a process-local exclusive handle that never blocks on other processes.

Shared-session lease propagation (`PROTO-API-06`, `PROTO-INV-04`): turn execution acquires exactly one `SessionLease` for its session before any store access and passes that same handle explicitly to every nested agent/subagent operation; nested work MUST NOT call `lease_session` again for the same session and MUST NOT release the turn's handle, which the turn releases on every exit path, including cancellation and failure. A second acquisition — from the same process or another — waits for the current holder; no process-global registry, thread-local flag, or implicit reentry may exempt an operation from the lease. Nested work receives the actual handle explicitly (typed turn/session scope state is acceptable carriage), never a boolean "already leased" marker. Acquisition waits, including those inside `create_session`/`delete_session`/`load_session`, are cancellation-safe: they do not block the async executor, no detached blocking waiter may remain after the future is dropped, and a dropped acquisition never releases a lease it does not own. Cached writers are lease-scoped: no writer state may survive a lease gap or be reused after release, and a later acquisition MUST discard rather than reuse a writer left from an earlier lease. `SessionLease::release` explicitly flushes and discards cached writers, releases the exclusive lease, surfaces cleanup errors, and is idempotent. Dropping the last handle MUST release the underlying lease synchronously without performing an asynchronous flush and without error reporting; it discards residual writer state rather than flushing it, and MUST NOT be treated as a durability or error-reporting path. Message reads and writes for a session happen only through its lease handle; `create_session`, `delete_session`, and `load_session` acquire the lease internally, while `list_sessions` is the only passive lease-free store read.

Turn metrics (`PROTO-API-06`): an optional supported journal belongs to the bound session. Its `TurnMetricsRecord` carries `record_id`, optional `parent_record_id`, `agent_id`, the original `turn_id`, `TurnCompletionStatus`, `completed_at_ms` (Unix milliseconds), `duration_ms` (monotonic execution duration), and `TurnMetricsTotals`. The runtime generates a distinct record ID per execution, preserving caller IDs including repeated `TurnId`s. A child links to its directly owning execution even when the parent's own record is unavailable; totals store exclusive counts, not previously summed descendants. Records contain no dialogue, tool payload, prompt, raw error, or configuration.

`TurnMetricsTotals` contains `completed_responses`, `tool_successes`, `tool_failures`, input, output, cache-read input, cache-write input, `uncached_input_tokens: TurnMetricCount`, optional legacy raw `stream_output: Option<TurnStreamOutputMetrics>`, and additive `request_output: Option<TurnRequestOutputMetrics>`. A count carries a known sum, the number of responses reporting that dimension, and an overflow marker. Zero is measured only when at least one response reports it; missing dimensions remain unknown, partial coverage is distinguishable, and a saturated sum is not exact. `TurnMetricsSummary` folds each independent record exactly once into session-wide `root_turns`, `subagent_turns`, `totals`, and `last_root_turn` in append order. `totals` combines root and all non-root executions. `subagent_totals` folds only non-root records, each child's exclusive metrics exactly once even across nested children, preserving each token dimension's `known_sum`, `reported_responses`, and `overflowed`, both request-output and historical raw stream-output aggregates, and `uncached_input_tokens`. `subagent_totals: None` means an older serialized summary did not record child-only totals; a newly computed journal summary returns `Some(TurnMetricsTotals::default())` even when it contains no child records. The summary is not a billing total and does not count calls without an accepted provider completion.

`TurnStreamOutputMetrics` retains its historical shape: `output_tokens: u64`, `duration_ns: u64`, `reported_responses: u64`, and `overflowed: bool`. Stored `stream_output` values are decoded and merged as raw legacy data using the existing checked-sum and coverage behavior; new observations never populate this field, and it is never a source for `request_output` or status projection. `TurnRequestOutputMetrics` has the same four fields. Add a request-output pair only when the same accepted successful streamed HTTP provider completion, before `LLM_AFTER_RESPONSE`, has positive `usage.output_tokens` and positive `LlmResponse.request_output_duration_ns`; both sums come from that same response. The token numerator is normalized provider-reported `usage.output_tokens`, never visible text or generated-fragment counts. `reported_responses` counts pair-bearing accepted provider completions, while `completed_responses` is the coverage denominator across accepted provider completions; synthetic completions are excluded. Complete-only/non-streaming responses, missing timing, zero output, and failed or cancelled responses contribute no pair, without changing response acceptance or any other metric dimension. No pair yields `request_output: None`; otherwise full coverage requires `reported_responses == completed_responses`, `0 < completed_responses < u64::MAX`, and `overflowed == false`. Merge sums with checked addition, saturate only an overflowing field at `u64::MAX`, and set `overflowed` on any such overflow while preserving an existing true value. `None` contributes no pair and never fills coverage. Record, summary, page, exact-record, and flattened-view reads preserve both optional aggregates; `duration_ms` remains the independent whole-execution duration.

For each accepted measured provider response, `uncached_input_tokens` reports the checked difference between normalized `input_tokens` and `cache_read_input_tokens` only when both are present and subtraction succeeds. Cache-write input remains included in `input_tokens` and is not subtracted. A missing operand or cache-read count greater than input leaves this dimension unreported for that response and MUST NOT change response acceptance or any existing metric dimension. The field uses the existing `TurnMetricCount` coverage and overflow semantics. In serialized `TurnMetricsTotals`, an absent field defaults to the empty unknown count and default-empty values are omitted; measured zero with `reported_responses > 0` remains serialized. Legacy records and summaries are never backfilled by subtracting aggregate input and cache-read totals. The checkpoint format and version envelope do not change.

Backward-compatible summary decoding (`PROTO-API-06`): adding `subagent_totals` is additive. Legacy serialized `TurnMetricsSummary` values that omit the field deserialize with `subagent_totals = None`; they MUST NOT be interpreted as a zero child aggregate. Serialization omits the field when `None`, and serializes the aggregate when `Some`, including a measured zero.

`TurnMetricsTotals.stream_output` remains the legacy optional field with its exact serialized name and `TurnStreamOutputMetrics` shape. Legacy records and summaries decode an absent field as `None` and preserve/merge present values as raw historical data; new observations never populate it. The additive `request_output` field defaults to `None` when absent and is omitted when `None`. Legacy data is never converted or backfilled into `request_output` using output-token counts, `stream_output_duration_ns`, `duration_ms`, or a former status value. The JSONL journal, checkpoint format, and version envelope are not rewritten or changed.

`TurnMetricsView` serializes the fields of `record` at the top level and adds optional `total_tokens`. The combined value is `Some(u64)` equal to the checked sum of the normalized input and output known sums only when `completed_responses > 0` and `< u64::MAX`, both counts have `reported_responses == completed_responses` with `overflowed == false`, and the checked sum succeeds; otherwise it is `None`. Cache-read and cache-write input counts are subsets of input and MUST NOT be added again. `TurnCompletedEvent.turn_metrics` and `SubagentCompletedEvent.turn_metrics` are optional, default to absent when decoding legacy event JSON, and do not replace or change `total_usage` or the existing event topics.

`TurnMetricsPage` contains `records` in the journal's append order, including independent root and child executions, plus `next_cursor`. A supported empty journal returns `Some` with an empty `records` vector and no cursor; unsupported implementations return `None`. Each page has a limit in `1..=64`; `after_record_id`, when supplied, MUST exactly identify a prior unique `record_id` in that same session, and an unknown cursor fails rather than restarting or returning an empty page. `next_cursor` is the last returned record ID only when more records exist. Lease and controller page reads use one non-frozen snapshot per call: later appends may appear on a subsequent page, and no multi-page snapshot token is implied. The controller method uses the exact supplied `SessionId` and its standalone lease read; neither method changes the existing summary semantics or journal/checkpoint format.

Exact-record metric reads (`PROTO-API-06`): `SessionLease::load_turn_metrics_by_record_ids` accepts at most 2,000 supplied IDs; a larger slice returns a limit error without a partial result. The empty slice is supported as `Some(Vec::new())` by supporting stores. Duplicate supplied IDs are deduplicated, unknown IDs are omitted, and returned views are in the journal's append order, with no unrequested records. `SessionController::load_turn_metrics_by_record_ids(session_id, record_ids)` is an optional standalone read of that exact session: it acquires one lease, uses the same cap and result semantics, releases on every completed path, and neither attaches the session nor changes page/summary behavior. Legacy defaults return `None`.

Anchored replay (`PROTO-API-01`, `PROTO-API-06`): `TURN_DISPLAY_ANCHOR_KEY` is reserved for a strict object matching `TurnDisplayAnchor`; anchors are Runtime-authored only. `ExecutionInput` marks the persisted root user message or that execution's child task. `FinalReply` marks only a nonempty accepted `Role::Assistant` message with no tool calls. Root anchors have `record_id == root_record_id`, no direct parent IDs, and no reply ordinal. Child input/final anchors carry both direct parent IDs and the root execution ID; only child final anchors carry a nonzero root-local reply ordinal. Partial parent IDs, wrong-role/shape placement, inconsistent origin, malformed objects, or duplicate/ambiguous matches are ineligible. The ordinal is assigned at the child final append boundary, is distinct and checked without wrapping for each root execution, and orders display only; identity is never inferred from message position, timestamps, or ordinal.

`SessionReplay` leaves the root `DialogMessage` history unchanged and returns child content only as `SessionReplayChildReply { content, anchor }`; it contains no arbitrary child history, tasks, tools, or thinking. The controller uses one standalone lease to load root messages, enumerate existing child registrations once, and load each distinct registered candidate's history at most once. A child final is eligible only when its own child history contains the matching anchored input and its session/agent/turn/record/root/direct-parent provenance validates through the authoritative registration lineage back to the exact root input. Fork-copied anchors whose `agent_id` differs from the owning history, foreign/unregistered children, copied/forked provenance, and duplicate or ambiguous matches are rejected. Lineage is established from persisted anchors and registrations, not metrics-row presence, so missing intermediate/child metric rows do not erase captured root provenance. No child body is copied into root history or model context.

`max_child_replies` MUST be in `0..=2000`; a larger value returns an error without a partial replay. The controller selects only the latest eligible replies by root-input order and distinct root-local reply ordinal, then returns them in display order. Child replies belong immediately before their matching root final answer; when no root final exists, they belong before the next root user input or at the end of the transcript. Missing/unsupported child enumeration or an unavailable individual child history omits only affected child replies and preserves ordinary root display. `None` from the controller method means the replay operation itself is unsupported. `load_session_messages` remains root-only with its existing semantics.

Child conversations (`PROTO-API-06`): registration identifies the original owning parent and role/mode in the session already bound to the lease. It never stores a prompt, raw configuration, historical permissions or live state. Identical registration is idempotent; conflicting identity cannot replace an existing registration. Default lease methods report unsupported or missing without changing fresh spawn behavior. A history file alone neither proves ownership nor makes a legacy child resumable. `SubagentSpec.resume_agent_id` requests explicit continuation under the same parent session; the runtime verifies direct ownership and current authorization (`AGT-API-05`). The child retains its `AgentId`, creates a fresh `TurnId` and scope, and does not fork or replace prior history on resume.

Checkpoint fail-closed (`PROTO-API-06`): for a shared backend, checkpoint verification of a session MUST run under that session's lease and MUST fail closed when stored state changed after the checkpoint was taken; it MUST NOT overwrite newer shared state. That verification is point-in-time while the lease is held: the lease is released before the remaining restore preparation and apply, so subsequent shared-writer drift is expressly accepted and is neither revalidated nor overwritten by restore. The checkpoint participant contract itself is owned by `rcode-session-store` and the checkpoint subsystem, not by `rcode-protocol`.

Attach (`PROTO-API-06`): `SessionController::attach_session` is a standalone operation whose committed-metadata read is `SessionStore::load_session` — the lease-bound standalone read that waits cancellation-safely like any other acquirer — so attach never performs a passive metadata read and never re-enters the lease. For a session not already live in this process it reads the committed metadata via `load_session`, builds the live handle without calling `create_session`, and registers it atomically; it does not hold or acquire a `SessionLease` across handle construction, leaves stored metadata and history untouched, and emits no `session.created`. An already-live session is a no-op returning its metadata without calling the store. Two simultaneous attach calls for one ID MUST yield one live handle and both return the stored metadata; a missing stored session surfaces the store's identity error. Attach is explicit: submitting a turn for a stored-but-unattached session keeps the existing unknown-session/auto-create behavior, and this contract prescribes no frontend command.

Stored-session discovery and live status (`PROTO-API-06`): `SessionController::list_stored_sessions` is passive discovery backed by the configured `SessionStore` or `agent_runtime`'s internal fallback when no store is configured. It follows `SessionStore::list_sessions` semantics: ascending `SessionId` order, no session lease, and a deliberately non-atomic listing that skips an entry deleted before its metadata is read while propagating other errors. It reports storage presence, not local liveness, and MUST NOT attach sessions. Its default returns the existing `CoreError::External` unsupported error; an unsupported implementation MUST NOT return an empty vector as a substitute.

`SessionController::read_live_session_status` is a live-only, immediate in-memory read. It does not read `SessionStore`, acquire or wait for a `SessionLease`, attach, or activate a stored-only session. `Ok(None)` means the requested session is actually not live in this process; unsupported implementations return `Err(CoreError::External)` and MUST NOT substitute `None`, `busy: false`, or another pretend idle value. The snapshot is not atomic with a stored-session listing, a journal summary read, or any other source read. `busy` is the authoritative queued-or-running worker state; `turn_active` independently reports an active root execution, so queued-only work is busy but not turn-active. `primary_model` is the currently effective primary `ModelSpec` only when valid and available; it has no invented provider/model default and exposes no raw configuration. `background_busy_count` is populated only when requested, excludes the target session, and uses `Some(0)` for a measured zero and `None` when not requested. None of these additions changes legacy status providers or their values.
`LiveSessionStatus.scope_id` comes from the same authoritative registered live handle as the status fields and is used only for the new live-incarnation status GET/watch fence. Correlate an envelope with that current scope (or use its `scope_lineage` to verify the current scope as the publisher's session ancestor); do not accept SessionId-only or arbitrary descendant-scope matches. This does not alter legacy `status.updated` forwarding or routing. `ScopeId` is not serde, wire, RPC, or display data: no new RPC returns it, and the pure status projector does not receive or project it.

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
pub const DEFAULT_TOP_STATUS_TEMPLATE: &[&str] = &["{session}"];
pub const DEFAULT_BOTTOM_STATUS_TEMPLATE: &[&str] =
    &["{turn_status}", "{background_busy}", "{model}", "config v{config_version}"];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusTemplateError {
    ExpectedStringArray,
}

/// Uses `default` only when the raw field is absent; an empty string array is valid.
/// Returns a value-free error for every present non-array or array containing non-strings.
pub fn status_template_from_raw(
    raw: Option<&serde_json::Value>,
    default: &[&str],
) -> Result<Vec<String>, StatusTemplateError>;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusTemplateStyle {
    Bold,
    Italic,
    Dim,
    Underline,
    Rust,
    ForegroundRgb(u8, u8, u8),
    BackgroundRgb(u8, u8, u8),
    Reset,
}

/// One borrowed token from a status template; escaped braces are emitted as single braces.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatusTemplateToken<'a> {
    Literal(&'a str),
    EscapedBrace(char),
    Placeholder(&'a str),
    Style(StatusTemplateStyle),
}

/// Allocation-light, pure, single-pass scanner over a template string.
pub struct StatusTemplateScanner<'a> { /* private borrowed cursor state */ }
impl<'a> Iterator for StatusTemplateScanner<'a> {
    type Item = StatusTemplateToken<'a>;
    fn next(&mut self) -> Option<Self::Item>;
}
pub fn scan_status_template(template: &str) -> StatusTemplateScanner<'_>;
/// Pure exact classification of built-in status keys backed by a durable summary.
pub fn status_value_needs_summary(key: &str) -> bool;


/// Borrowed, typed facts for a pure status-value projection; no live scope identity is required.
#[derive(Debug, Clone, Copy, Default)]
pub struct StatusDisplayInput<'a> {
    /// `None` is a valid no-focus input.
    pub session_id: Option<&'a SessionId>,
    pub title: Option<&'a str>,
    pub created_at_ms: Option<u64>,
    pub busy: Option<bool>,
    pub turn_active: Option<bool>,
    pub primary_model: Option<&'a ModelSpec>,
    pub config_version: Option<u64>,
    /// Excludes the target session; `None` means not requested.
    pub background_busy_count: Option<usize>,
    pub summary: Option<&'a TurnMetricsSummary>,
    pub live_session_count: Option<usize>,
}

/// Returns a safe single-line title, or `None` for a blank title or one exposing a known ID.
/// The caller supplies every known ID, including the target; this helper never adds a fallback.
pub fn safe_status_title<'a>(
    title: &'a str,
    known_session_ids: impl IntoIterator<Item = &'a SessionId>,
) -> Option<std::borrow::Cow<'a, str>>;

/// Resolves only `key`, borrowing unchanged text and owning only formatted/sanitized output.
pub fn project_status_value<'a>(
    input: &StatusDisplayInput<'a>,
    key: &str,
    known_session_ids: impl IntoIterator<Item = &'a SessionId>,
) -> Option<std::borrow::Cow<'a, str>>;

```

Template scanning and safe projection (`PROTO-API-09`): `scan_status_template` is the single status-template grammar implementation shared by frontends and yields borrowed literal/placeholder slices without allocating a token vector. It recognizes exactly the existing status style tags `{bold}`, `{italic}`, `{dim}`, `{underline}`, `{rust}`, `{reset}`, `{#RRGGBB}`, and `{bg:#RRGGBB}` (six ASCII hex digits); `{{` and `}}` yield one literal brace each. A complete nonempty braced name that is not a recognized style tag is a placeholder; an unmatched brace or empty `{}` remains literal. The scanner does not apply terminal styling and has no UI dependency.
`status_value_needs_summary(key)` is true exactly for `last_root_turn_status`, `last_root_turn_completed_at_ms`, `last_root_turn_duration_ms`, `recorded_root_turns`, `recorded_subagent_turns`, `provider_completed_responses`, `tool_successes`, `tool_failures`, `input_tokens`, `output_tokens`, `cache_read_input_tokens`, `cache_write_input_tokens`, `subagent_provider_completed_responses`, `subagent_tool_successes`, `subagent_tool_failures`, `subagent_input_tokens`, `subagent_output_tokens`, `subagent_cache_read_input_tokens`, and `subagent_cache_write_input_tokens`; it is false for `live_session_count` and every other key. Frontends scan only actually selected top/bottom templates with `scan_status_template` and apply this classifier to each `Placeholder`, ignoring literals, escapes, and style tokens; they request a durable summary only if a selected placeholder returns true.

`project_status_value` accepts only typed facts in `StatusDisplayInput`; it never accepts `ScopeId`, `StatusBarRegistry::items()`, arbitrary provider strings, raw config, or raw JSON, and computes only the requested key. For `session`, `session_id: None` is valid no-focus input and returns no label. With a target, it calls `safe_status_title` with the target and other known session IDs; the helper rejects blank titles and titles containing any complete nonempty known ID, and otherwise replaces Unicode control characters with spaces, borrowing unchanged text when possible. The helper has no fallback; only the `session` display key maps its `None` result to the CLI's exact generic label `"session"`. `turn_status` preserves the CLI's ID-free `"turn running"` value when either supplied activity fact is true, is empty when both are known false, and is absent when activity is unknown or there is no focus. `session_state` is `"busy"` when either `busy` or `turn_active` is true, `"idle"` only when target metadata exists and both are known false, and `"unknown"` otherwise, including no focus. Missing values are never fabricated as idle. Values are inserted as inert text and never reparsed as placeholders, braces, or style tags. Existing provider and registry behavior remains unchanged.

The projector recognizes the built-in keys `session`, `turn_status`, `background_busy`, `model`, `config_version`, `session_state`, `session_created_at_ms`, `live_session_count`, `last_root_turn_status`, `last_root_turn_completed_at_ms`, `last_root_turn_duration_ms`, `recorded_root_turns`, `recorded_subagent_turns`, `provider_completed_responses`, `tool_successes`, `tool_failures`, `input_tokens`, `output_tokens`, `cache_read_input_tokens`, `cache_write_input_tokens`, `subagent_provider_completed_responses`, `subagent_tool_successes`, `subagent_tool_failures`, `subagent_input_tokens`, `subagent_output_tokens`, `subagent_cache_read_input_tokens`, and `subagent_cache_write_input_tokens`; unknown keys return `None`. `background_busy_count: None` returns `None`, `Some(0)` preserves the existing empty display, and a positive count uses the existing background-busy label. `model` is rendered only from `primary_model`; `session_created_at_ms` comes from `created_at_ms`; global `config_version` and `live_session_count` remain projectable without focus.

Summary-backed keys map lazily from the supplied `TurnMetricsSummary`: absent target or summary, absent last-root records, legacy `subagent_totals: None`, and token dimensions with no reporting responses return `None`, not zero. Root/session totals come from `totals`; child-only values come from `subagent_totals`, never subtraction. Token dimensions are exact only when every completed response reported them and they did not overflow; partial coverage, overflow, and saturated counters remain lower bounds (`≥<known_sum>` / `≥<value>`). A measured zero remains distinguishable from unknown. Callers obtain durable summaries only when a selected top or bottom template contains a summary-backed placeholder; the default title-only top template creates no journal demand. Each call formats only the requested key.

Status invalidations and derived bar refreshes continue to follow `CTR-EVT-02`: scoped attach and worker-activity invalidations are the canonical session-domain source, while the root/global `live_session_count` event remains a single value-free invalidation, not a provider value. The `ScopeId` lineage fence applies only to new live-incarnation status GET/watch correlation; it does not change legacy `status.updated` routing. A bar refresh may derive from canonical sources but cannot replace the session invalidation. Per-connection watch routing and coalescing remain frontend-owned and add no topic or change to `StatusBarUpdatedEvent`.

`StatusBarRegistry::default()` creates an empty registry, and provider-owning extensions share it through root `Services` using `scope.get_or_init_service(StatusBarRegistry::default)`. `register` rejects duplicate keys with `CoreError::External`. `items` evaluates providers synchronously and returns every `Some(value)` in deterministic key order (including empty strings), omitting `None`; registry access and provider callbacks perform no I/O or asynchronous work. `StatusBarUpdatedEvent` is declared in `PROTO-API-03`; `topics::STATUS_BAR_UPDATED` is the `Broadcast` topic `"status_bar.updated"`. Its existing provider-update semantics are unchanged (`session_id: None` means global, `key: None` means all provider items). The runtime-owned `key: Some("live_session_count")` event is the root-scoped global invalidation defined by `CTR-EVT-02`, not a provider key/value: it carries no count or session IDs and does not appear in `StatusBarRegistry::items()` or provider-value status results. A frontend that requests this derived value reads it separately from process-local live membership through `SessionController`, not from the synchronous registry.
Shared template defaults and raw-field parsing (`PROTO-API-09`): The three shared string arrays are configured only at the top-level `[frontend]` paths `frontend.top_status_bar`, `frontend.status_bar`, and `frontend.turn_footer`, respectively; frontends do not read the legacy CLI-specific paths or use them as fallbacks. `top_status_bar`, `status_bar`, and `turn_footer` use `DEFAULT_TOP_STATUS_TEMPLATE`, `DEFAULT_BOTTOM_STATUS_TEMPLATE`, and `DEFAULT_TURN_FOOTER_TEMPLATE`, respectively. `status_template_from_raw` returns the supplied default only for an absent field; a present JSON array of strings, including an empty array, is returned as-is, while every other present shape returns `StatusTemplateError::ExpectedStringArray` without including the raw value in diagnostics. This pure helper lets a config owner interpret an effective raw field without depending on the CLI extension or its validator; the template grammar and rendering behavior remain unchanged.

Per-turn footer projection (`PROTO-API-09`):

```rust
pub const DEFAULT_TURN_FOOTER_TEMPLATE: &[&str] = &[
    "in {turn_input_tokens}",
    "out {turn_output_tokens}",
    "cached {turn_cache_read_input_tokens}",
    "{turn_duration_seconds} s",
    "~{turn_estimated_output_tokens_per_second} tps",
];

/// True exactly for built-in per-turn metric placeholders.
pub fn turn_status_value_needs_metrics(key: &str) -> bool;

/// Projects one known key from one exact execution record; unknown/unreported values are absent.
pub fn project_turn_status_value(view: &TurnMetricsView, key: &str) -> Option<String>;
```

The recognized per-turn keys are exactly `turn_input_tokens`, `turn_uncached_input_tokens`, `turn_output_tokens`, `turn_cache_read_input_tokens`, `turn_cache_write_input_tokens`, `turn_total_tokens`, `turn_completed_at_ms`, `turn_duration_ms`, `turn_duration_seconds`, and `turn_estimated_output_tokens_per_second`. `turn_status_value_needs_metrics` is true only for those keys. `project_turn_status_value` computes only the requested key and returns `None` for unknown keys or unavailable values. The retired `turn_output_tokens_per_second` name is not an alias: it is unknown, returns `None`, and does not make `turn_status_value_needs_metrics` true. Every present value is a base-10 numeric string with no embedded description or unit; the only nonnumeric prefix is `≥` for a truthful lower bound. Input, output, cache, and uncached-input token dimensions are unknown without reported responses, exact only with a positive nonsaturated completed-response count, complete response coverage, and no overflow, and otherwise use `≥<known_sum>` for partial coverage, overflow, or saturation; measured zero is `0`. Cache-read and cache-write values remain distinct and are not double-counted. `turn_total_tokens` is available only when the existing exact `TurnMetricsView.total_tokens` is `Some`; `turn_uncached_input_tokens`, `turn_cache_write_input_tokens`, `turn_total_tokens`, and `turn_completed_at_ms` are available recognized keys but are intentionally absent from the shared default.


`turn_completed_at_ms` preserves the raw base-10 Unix-millisecond value; it never fabricates a start time. `turn_duration_ms` preserves the raw elapsed milliseconds as a base-10 string and prefixes `≥` when saturated at `u64::MAX`. `turn_duration_seconds` uses that same recorded duration, converted exactly with integer division and remainder: whole seconds plus up to three zero-padded fractional digits, with trailing fractional zeros and a now-empty decimal point removed. It performs no floating-point arithmetic or rounding; zero is `0`, and a saturated `u64::MAX` duration uses the same `≥` lower-bound prefix.

`turn_estimated_output_tokens_per_second` is present only when `request_output` exists, `0 < completed_responses < u64::MAX`, `reported_responses == completed_responses`, both paired sums are positive, and `overflowed == false`; missing pairs, incomplete coverage, saturation, or overflow return `None`. It divides the summed paired output tokens by their summed successful-request durations in nanoseconds and rounds to the nearest tenth of a token per second, ties upward: compute `output_tokens * 10^10 / duration_ns` with `u128` arithmetic and round the resulting rational value to the nearest integer tenth. The result is a numeric string such as `12.3`, without a unit; the default template's recognized key, literal `~` prefix, and ` tps` suffix remain unchanged. The projector never consults legacy `stream_output` values and has no old-span or wall-time fallback. This estimate is distinct from whole-execution `duration_ms`; the recorded duration's start/end boundaries and its `turn_duration_ms` and `turn_duration_seconds` values remain unchanged. Runtime duration starts after lease admission and includes execution waits and tool work, ending at record creation before journal I/O and completion hooks; lease wait and journal I/O are excluded. Presentation labels and units belong in the template, so the shared TUI and daemon projector values are identical. The shared `scan_status_template` grammar, empty-item filtering, inert substitution rules, existing session-summary keys, and formatted top/bottom status behavior remain unchanged. The explicit five-item `DEFAULT_TURN_FOOTER_TEMPLATE` is the single absent-field default; an explicit empty array disables the footer.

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
- **`PROTO-EXC-07`**: MUST NOT expose arbitrary child-agent histories or copy child bodies/metrics into root conversation messages; `SessionReplay` contains only ordinary root history and validated registered child final-reply content.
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
  - `LlmResponseChunkEvent` and `LlmResponseCompletedEvent` serialize `Some(u64)` as a JSON unsigned integer and round-trip it; `None` is omitted from serialization, and legacy JSON without `llm_call_id` deserializes to `None`.
  - Legacy token-usage JSON without measurements remains readable; a missing measurement differs from a reported zero. The legacy counts retain their existing semantics.
  - `ToolCallResult.is_error` round-trips through `DialogMessage::tool_result` as a boolean under `TOOL_RESULT_IS_ERROR_KEY`; legacy tool messages without the key read as success (`false`), and unrelated `extra` values remain intact.
  - Persisted `ThinkingDisplay` round-trips as assistant message metadata without changing answer content or unrelated metadata; older messages without the key remain readable.
  - Supported native dialect tags and opaque payloads round-trip through assistant messages and completed events. Missing, malformed, future, or unknown continuation envelopes do not prevent message reads but never enable replay. A legacy `dyn LlmProvider` has no continuation capability by default.
- **`PROTO-ACC-02`**: `cargo check -p rcode-protocol` succeeds with zero direct dependencies on `tokio`, HTTP/TLS, I/O, or extension crates.
- **`PROTO-ACC-03`**: Unit tests verify all `keys::*`, `topics::*`, and `hooks::*` constant names, delivery modes, and error policies match `contracts.spec.md` (`CTR-API-03`, `CTR-EVT-02`, `CTR-HOOK-02`).
- **`PROTO-ACC-04`**: Unit tests verify `ToolRegistry` (including duplicate rejection and allowlist filtering), `ProviderRegistry` (including duplicate rejection, `upsert`, and `remove`), `ArtifactStore`, `AgentMailbox` bounded FIFO overflow/drain (including the `AgentMailbox::new(0)` edge: zero capacity stays bounded, drops every incoming message, and `push` returns `true` for overflow), and `WorkspacePolicy::narrow` monotonic narrowing guarantees, including ordered multi-level ancestor-chain derivation (parent chain followed by the parent's root), isolation from `requested.ancestor_roots`, and explicit `.` preservation when the parent root is empty or `.`.
- **`PROTO-ACC-05`**: Deterministic unit tests verify `ToolRegistry` reservation/visibility semantics: `reserve` claims a name without a callable tool and rejects a name already reserved or registered; a plain `register` rejects reserved and already-registered names; `register_reserved` requires the matching registry/name, permits at most one callable registration, and supports hidden or visible initial state; hidden registrations are absent from `get`/`list`/`definitions` while `is_registered` stays `true`; reservation-only names report `is_reserved == true`/`is_registered == false`; `set_visibility` requires the owning reservation and an existing callable registration; and an `Arc<dyn Tool>` returned before hiding remains usable while future `get` calls return `None`. `list`/`definitions` order stays deterministic (ascending tool name).
- **`PROTO-ACC-06`**: Deterministic batch-visibility tests verify `set_visibility_batch` validate-all-before-commit: a batch containing one foreign/reservation-only reservation or a duplicate name is rejected and leaves every name's visibility unchanged; a valid multi-name batch switching a set of reserved tools from one visibility map to another applies as one atomic transition. Concurrent reader threads started behind a `std::sync::Barrier` repeatedly call `list`/`definitions`/`get` while the batch commits; every observed `list`/`definitions` result restricted to the batch names is exactly the old visibility map or exactly the new one (never mixed), each single-name `get` observes old or new, and an `Arc<dyn Tool>` obtained before the commit remains usable. Synchronization uses only barriers/oneshot-style gates, with no sleeps.
- **`PROTO-ACC-07`**: Deterministic mock-based tests verify the session lease surface: `dyn SessionStore` and `dyn SessionLease` are object-safe and usable behind `Arc`; `lease_session` returns a handle whose `session_id` equals the acquired ID; `append_message`/`load_messages`/`fork_messages` take no session ID and operate only on that bound session; an explicit `release` is idempotent, and operations after release return the identity-populated `CoreError::External` without writing; cloning the `Arc` does not acquire a second lease; `SessionController::load_session_messages` defaults to returning an empty vector; and `cargo check -p rcode-protocol` still shows no direct `tokio`, filesystem, or `uuid` dependency (`PROTO-ACC-02`).
  - Existing third-party lease and controller implementations can omit the metrics methods and report the feature as unsupported. Journal operations on released built-in leases return the same identity-populated error as history operations.
  - Legacy `SubagentSpec` JSON omits the resume target and still requests a new child. Explicit target IDs round-trip verbatim. Unsupported lease implementations do not invent registered children.
- **`PROTO-ACC-08`**: Deterministic mock-based tests verify passive-listing semantics under concurrent deletion (`PROTO-API-06`, `PROTO-INV-04`): `list_sessions` acquires no lease, so a call completes while another caller holds a session lease, and the listing is non-atomic by contract. When the store reports `NotFound` for an entry enumerated before its metadata is read (simulating another cooperating process deleting that session mid-listing), the listing skips that entry and returns the remaining metadata in ascending `SessionId` order; when the store reports any non-`NotFound` failure for an entry — permission, malformed metadata, corruption, or another I/O error — the `list_sessions` call fails with that propagated error instead of silently dropping the entry; and a store whose namespace root is absent (enumeration reports `NotFound` for the root itself) still returns `Ok` with an empty list, preserving the initial empty-root semantics rather than treating the root as a vanished entry.
- **`PROTO-ACC-09`**: Unit tests verify `CommandRegistry` (`/help` pre-registration, custom `SharedCommand` registration, duplicate/alias collision rejection, deterministic `specs()`, and `execute` dispatch) and `complete_input` (command prefix matching, alias matching, `SessionId` argument filtering by ID and case-insensitive title, `replace_range` calculation, and DTO JSON round-trips).

- **`PROTO-ACC-10`**: Native-continuation tests verify `native_continuation()` is dyn-compatible and defaults to `None`, capability and envelope provider/model/dialect/scope matching, the exact closed v1 envelope schema, redacted `Debug`, and lossless opaque payload serialization. Canonical-helper tests verify the exact effective-request fields and exclusions, map-order independence, message/tool/parameter and nested-array order preservation, timestamp/display/native-key/timeout/retry independence, range and serialization errors without partial bytes, and that runtime/adapters hash the returned bytes unchanged; changed, missing, truncated, or reordered authoritative prefixes and incomplete, duplicate, orphan, or malformed tool pairs fail closed before provider I/O without dropping messages or rerunning tools.
- **`PROTO-ACC-11`**: Hook/event integration tests verify `LLM_BEFORE_REQUEST` removes only the reserved native/display keys while preserving unrelated message fields (including `TOOL_RESULT_IS_ERROR_KEY`), `LLM_AFTER_RESPONSE` does not receive native metadata, and the committed response event plus history/checkpoint reads retain the full appended message metadata.
- **`PROTO-ACC-12`**: `TurnMetricsSummary` round-trips `subagent_totals` with its `known_sum`, `reported_responses`, and `overflowed` dimensions; legacy serialized summaries without the field deserialize with `subagent_totals = None`, not a zero aggregate. A newly computed summary returns `Some(TurnMetricsTotals::default())` even when no non-root records exist, and adding nested child records accumulates each non-root record's exclusive totals exactly once while preserving `totals` as the root-plus-all-children aggregate. `status_template_from_raw` uses the supplied corresponding shared default only for an absent field, returns a present array of strings as-is (including an empty array), and value-freely returns `ExpectedStringArray` for every other present shape, including arrays containing non-strings.
  - Request-output summary tests verify `request_output` round-trips its four fields, defaults to `None` when absent, and omits `None`; only same-response positive output and successful-request-duration pairs contribute, aggregate each pair once into root/session and child-only totals, preserve `reported_responses`, and propagate overflow without wrapping. Legacy `stream_output` retains its exact raw historical shape and checked-merge behavior; legacy absence remains `None` with no backfill, and new observations never populate that field.

- **`PROTO-ACC-13`**: Deterministic tests verify `DialogMessage::tool_outcome_unknown` produces a paired `Role::Tool` error message with the exact reserved marker and value-free explanatory content, and round-trips its fields and unrelated `extra` entries. `validate_tool_history` accepts complete ordered call/result batches including an `outcome_unknown` result, and rejects missing, duplicate, orphaned, out-of-order, or mismatched results; non-assistant calls; empty/duplicate call IDs or empty names; malformed `tool_result_is_error`; and every malformed `tool_result_outcome` role/value/error shape, while preserving legacy absence of `tool_result_is_error` as success. The helpers return value-free errors and do not reinterpret provider-continuation metadata.
  - `child_history_prefix(None)` validates and returns the entire original slice. `child_history_prefix(Some(ids))` strips only the final assistant batch whose full ordered IDs match, validates its retained prefix, and preserves all retained message fields and opaque metadata exactly; malformed prior history, malformed active batches, missing/non-trailing batches, and ID/order mismatches fail. A legacy `SessionLease` default validates before delegating exact `fork_messages` for `None`, leaves a pre-existing target unchanged on failure, and rejects `Some` as unsupported without mutation.
- **`PROTO-ACC-14`**: Deterministic mock-based tests verify `SessionController::list_stored_sessions` uses the configured store or official internal fallback with the passive sorted, lease-free, non-atomic listing semantics; its legacy default reports unsupported rather than `Ok(Vec::new())`. Tests verify `read_live_session_status` defaults to unsupported rather than `Ok(None)` or an idle value, returns `Ok(None)` only for an actually non-live session, performs no store read/lease/attach, distinguishes queued busy from active root execution, exposes only a valid typed primary model, and omits the excluded-target background count unless requested.
- **`PROTO-ACC-15`**: Deterministic tests verify the shared scanner emits borrowed literals/placeholders, one-brace escape tokens, and only the supported style tags/colors, while preserving unmatched/empty braces as literals without a token-vector allocation. They verify `status_value_needs_summary` is true exactly for every summary-backed display key (including all last-root and child-only keys) and false for `live_session_count` and every other key; demand is derived from actual placeholder tokens in selected templates only. Lazy per-key projection tests verify no-focus input, the `safe_status_title` `None` result for blank or complete known-ID titles, control replacement and borrowed unchanged titles, inclusion of the target and other known IDs in the safety check, and that only the `session` display key applies the exact `"session"` fallback. They also verify one requested key is computed, inserted braces/style tags remain inert, unknown metrics return `None` except the existing `"unknown"` session-state value, and typed model/journal/count values preserve measured-zero, partial, overflow/saturation lower-bound, and `subagent_totals` semantics; the default top template creates no journal demand.
- **`PROTO-ACC-16`**: Deterministic protocol tests verify the closed version-1 prompt-cache binding, candidate, strategy, and record shapes; reject unknown versions/fields, malformed digests, and invalid strategy combinations; and round-trip normalized optional usage without raw prompts, endpoint/scope labels, credentials, native payloads, or remote IDs. Stream-candidate tests verify `From` yields an approved wrapper, `deferred` starts unapproved, `approve` enables `into_approved`, pending candidates return `None`, and wrapper/token types have no serde representation. Legacy `SessionLease` defaults return an empty load and unsupported `false` store. Legacy `LlmProvider` implementations called through `complete_with_cache` / `stream_with_cache` delegate exactly once to the original method and return no candidate; cache candidates remain outside `LlmResponse` and `LlmStreamEvent`.

- **`PROTO-ACC-17`**: Protocol tests verify `TurnMetricsView` flattens `TurnMetricsRecord` fields, optional totals and optional event measurements round-trip, and legacy root/child event JSON without `turn_metrics` still decodes. Derivation returns a total only for non-saturated positive completed-response counts, fully reported non-overflowed input and output, and a successful checked sum; fully reported measured zero returns `Some(0)`. Missing, partial, overflowed, zero-completion, saturated-completion, and sum-overflow cases return `None`, while cache input subsets are not double-counted. Per-response `uncached_input_tokens` tests verify checked normalized input-minus-cache-read derivation only for present operands with successful subtraction, retained cache-write input, unreported missing or `cache_read_input_tokens > input_tokens` pairs without changing response acceptance or other dimensions, measured zero, partial coverage, sum overflow, and root/child summary merging. Serde tests verify absent legacy fields default to empty unknown without aggregate backfill, default-empty omission, and retention of measured zero; checkpoint format/version envelope remain unchanged. Page tests verify exact cursor, append order, child records, bounds, next-cursor semantics, unsupported `None` versus supported empty `Some`, and unknown-cursor failure. Legacy lease/controller defaults return unsupported `None`.
  - `LlmResponse.request_output_duration_ns` serialization verifies nonzero round-trip, absent-field default to `None`, omission of `None`, and no alias or fallback from `stream_output_duration_ns`; provider-stream tests verify timing from immediately before successful-attempt dispatch after preparation through the read completing the accepted terminal, exclude failed attempts and retry backoff, allow a single buffered read, exclude EOF tail, and omit the duration for complete-only, synthetic, failed/cancelled, unavailable, or nonpositive cases. Strict Responses tests still require clean EOF/tail validation before publication, and Chat `[DONE]` remains accepted when `finish_reason` is missing.
- **`PROTO-ACC-18`**: Deterministic tests verify strict `TurnDisplayAnchor` object serialization and role/kind/provenance rules; exact record batches enforce the 2,000-ID cap, deduplicate, preserve journal append order, distinguish unsupported from supported empty, and return only requested IDs; replay defaults unsupported and preserves root history while rejecting copied, foreign, unregistered, duplicate, and ambiguous child matches, selecting the latest bounded replies by anchored root-input order and unique ordinal without consulting metric-row presence. Per-turn projection tests cover all ten exact keys, including `turn_uncached_input_tokens` with unknown/unreported, measured-zero, exact full-coverage, and truthful partial/overflow/saturated lower-bound behavior; unknown keys, including retired `turn_output_tokens_per_second`, return `None`; exact combined totals; numeric-only values with no labels/units; raw completion milliseconds; saturated/zero duration; exact non-rounded duration seconds (`0 ms` → `0`, `1 ms` → `0.001`, `1,200 ms` → `1.2`, `1,000 ms` → `1`, and `u64::MAX` → its exact `≥` lower bound); and `turn_estimated_output_tokens_per_second` uses only `request_output`, requires complete nonsaturated paired coverage, positive paired sums, and no overflow, and returns no value when only legacy `stream_output` is present (even if complete). It sums paired output and successful-request durations, calculates `output_tokens * 10^10 / duration_ns` with `u128`, and rounds to the nearest tenth ties up; the key and default remain exactly `turn_estimated_output_tokens_per_second` and `"~{turn_estimated_output_tokens_per_second} tps"`, while the full default remains `["in {turn_input_tokens}", "out {turn_output_tokens}", "cached {turn_cache_read_input_tokens}", "{turn_duration_seconds} s", "~{turn_estimated_output_tokens_per_second} tps"]`; it continues to exclude `turn_uncached_input_tokens`; strict raw-array behavior is exact.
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
| `PROTO-DEC-09` | Add passive stored-session discovery and an immediate typed live-status snapshot to `SessionController`, plus one pure borrowed status-template scanner and one lazy per-key projector over a neutral typed input | Treat stored presence as liveness; attach or acquire a lease during status reads; infer activity from arbitrary provider strings; duplicate template grammars or pass raw provider maps or scope identities through shared projection | Lets frontends discover stored IDs and reuse safe status formatting without coupling, false idle defaults, UI dependencies, or hidden storage work (`PROTO-API-06`, `PROTO-API-09`, `CTR-EVT-02`). |
