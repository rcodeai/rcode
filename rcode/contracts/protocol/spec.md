# Shared Domain Protocol Specification (`rcode-protocol`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `PROTO`

## Purpose

`rcode-protocol` (`contracts/protocol/`) is a thin, zero-I/O shared core domain protocol crate sitting between `rcode-core` and extensions (`extensions/*`, `user_extensions/*`). It defines frozen core domain identifiers, extensible conversation/tool/LLM/session/subagent DTOs (`extra` slots), shared `Services` trait/registry contracts, and compile-time typed `StateKey`/`HookKey`/`EventTopic` constants — allowing all 8 official extensions and arbitrary user extensions to interoperate cleanly with zero sibling coupling (`DIR-INV-02`, `ARCH-INV-01`, `ARCH-INV-02`). New independent feature domains MAY publish separate thin `*-contract` crates (`CTR-API-04`, `ARCH-DEC-09`) instead of editing `rcode-protocol`.

## Responsibilities

- **Domain Identifiers & Extensible DTOs (`PROTO-API-01`)**: Strongly typed IDs (`SessionId`, `AgentId`, `TurnId`), conversation messages (`Role`, `DialogMessage`, `TokenUsage`, `FinishReason`), structured JSON tool calls (`ToolCallRequest`, `ToolCallResult`), session metadata, subagent descriptors, and workspace policies — with `extra: serde_json::Map<String, Value>` extension slots on core extensible DTOs and an explicit unknown tool-outcome message marker so new features persist and pass custom metadata without modifying `rcode-protocol`.
- **Typed `StateKey<T>` Constants, `ArtifactStore`, & `AgentMailbox` (`PROTO-API-02`)**: Canonical domain state keys matching `CTR-API-03`, thread-safe `ArtifactStore` for `ContextMode::SharedWorkspace` subagents, and bounded per-agent `AgentMailbox`.
- **Typed `EventTopic<T>`, `HookKey<P>`, & Canonical Payloads (`PROTO-API-03`)**: Canonical compile-time typed topic/hook constants and payload structs matching `CTR-EVT-02` and `CTR-HOOK-02`.
- **Tool Contract, Registry, & `ToolExecutor` (`PROTO-API-04`)**: Structured JSON `ParameterSchema`, `ToolDefinition`, async `Tool` trait taking the caller-captured `&WorkspacePolicy`, and thread-safe `ToolRegistry` with generic registry-lifetime name reservations, per-registration visibility, and offline Draft 2020-12 validation of executable definitions; `ToolExecutor` executes tool batches under the caller's `&Scope`.
- **LLM Provider Contract & Registry (`PROTO-API-05`)**: `LlmRequest`, response/stream DTOs, optional out-of-band prompt-cache and model-discovery methods, async `LlmProvider`, and a root-bound `ProviderRegistry` with startup plugin reservations, a separately claimed configured-provider owner, and the shared catalog snapshot/refresh contract; unrestricted registration, upsert, and removal are not exposed.
- **Session Store, Session Lease, Session Controller, & Subagent Spawner Traits (`PROTO-API-06`)**: Async `SessionStore`, `SessionLease`, `SessionController`, and `SubagentSpawner` traits so storage backends, frontends, and tools/user extensions never couple to `rcode-agent-runtime` or `rcode-session-store`. A shared multiwriter backend exposes per-session exclusive leases through a session-bound `SessionLease` handle, including optional per-agent prompt-cache operations, durable paired request-output metrics, and raw historical stream-output metrics, distinguishes passive stored-session listings from process-local active listings, admits already-stored sessions through explicit attach, and adds passive stored-session discovery plus an immediate typed snapshot for process-local live status without acquiring a store lease or attaching.
- **Read-Only Metrics Contract (`PROTO-API-07`)**: `AgentMetrics` DTO and read-only `MetricsReader` service trait so frontends and user extensions can query live observability metrics without depending on `rcode-observability`.
- **Shared Command Registry & Completion (`PROTO-API-08`)**: Serializable grammar-bearing `CommandSpec` descriptors, a shared strict lexer/parser producing `CommandInvocation`, thread-safe `CommandRegistry` (pre-registering only `/help`), and pure tolerant `complete_input` over the same grammar and explicit caller-provided context. Execution and completion share literal/optional/alternative/repeated/raw argument forms and UTF-8 byte spans; no command-specific grammar is hardcoded in Protocol.
- **Tolerant Generic Command-Verb Classification (`PROTO-API-10`)**: A pure lexical classifier for a slash-command name token or unambiguous prefix, marking an ambiguous boundary without embedding command names, handlers, descriptors, or privacy policy.
- **Shared Status Bar Provider Registry, Token Scanner, Safe Projection, & Updates (`PROTO-API-09`)**: A shared zero-I/O registry of synchronous `StatusBarItemProvider`s, a borrowed token scanner and typed safe display projection for both frontends, and a typed `status_bar.updated` broadcast event for status changes.
- **Uniform Generic Status Variable Declarations, Projection, & Demand (`PROTO-API-11`)**: One static declaration/demand table for built-in status-display variables, consumed by the existing typed projector without source lookup or frontend hydration.
- **Anchored Session Replay & Exact Metrics Lookup (`PROTO-API-01`, `PROTO-API-06`)**: Runtime-owned message anchors support additive root/registered-child final-reply replay over existing histories, and optional exact-record batch reads reuse the existing turn journal.
- **Shared Per-Turn Footer Projection (`PROTO-API-09`)**: A pure typed projection formats only selected values from one exact `TurnMetricsView`, including a coverage-qualified successful-request output estimate, for the TUI and daemon without changing session-summary placeholders.

- **Operation Identity, Typed Activity Completion, & Global Operation Messages (`PROTO-API-12`)**: Trusted operation IDs, a single non-clone completion owner per admitted action, value-free `activity.completed`, one safe global `operation.message` from the outer owner where specified, operation-wrapped direct results, and correlation on real lifecycle events; no Core changes or business command grammar.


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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    // The session owner records this canonical absolute directory once. Attach, metadata
    // updates and checkpoint restore retain it. Legacy absence stays unknown, and ordinary
    // caller metadata cannot set or replace it.
    pub directory: Option<std::path::PathBuf>,
    pub created_at_ms: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub metadata: std::collections::BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
}


/// Supported reasoning / thinking effort levels (`PROTO-API-05`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ThinkingLevel {
    None,
    Minimal,
    Low,
    Medium,
    High,
    Xhigh,
    Max,
    Custom(String),
}
// Serde remains a single string. Known spellings stay canonical; custom levels round-trip exactly.

/// Canonical complete `provider/model:thinking_level` model target (`PROTO-API-01`), distinct from the split provider request DTO.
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    // One absolute session base for all relative boundaries in a captured policy.
    // None preserves legacy process-cwd semantics; absolute roots are never rebased.
    pub base_directory: Option<std::path::PathBuf>,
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

`ModelSpec::parse` accepts only complete `provider/model:level` strings: it splits on the first `/` and the last `:`, requires nonempty provider, model, and suffix, and rejects suffixless inputs. `parse_list` applies that same rule to each existing comma-separated entry; `format_list` always writes the suffix, using `default` for an unspecified level. `default` and `auto` are accepted suffix aliases for unspecified upstream thinking and are canonicalized as `default`; `none` remains the explicit `ThinkingLevel::None`, and other suffixes use the known `ThinkingLevel` snake_case spellings or a case-sensitive `Custom(String)` preserved verbatim. A level token must be nonempty and contain no whitespace, control characters, `:` or `,`. The reserved aliases are never custom effort values. String serde, full-target parsing, catalog metadata, request fingerprints, persistent targets, overrides and subagent inheritance preserve these distinctions. No provider/model whitelist is inferred from catalog contents. This strict parser applies to role and fallback strings, command and RPC inputs, stored `SessionMeta` metadata, and checkpoint-restored model strings; old suffixless values are invalid and receive no migration fallback. The typed `LlmRequest` fields and serde contract remain unchanged: provider and model stay separate, and `thinking_level: Option<ThinkingLevel>` distinguishes omitted/default (`None`) from explicit `Some(ThinkingLevel::None)`. `default_provider` and `default_model` remain separate configuration fields. An explicitly selected subagent model whose suffix is `default`/`auto` clears inherited thinking rather than inheriting the parent's level.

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
// Spec: PROTO-API-02. Borrowed producer events, not serialized event envelopes.
pub trait ChildDisplaySink: Send + Sync {
    fn record(&self, event: ChildDisplayEvent<'_>);
}


pub mod keys {
    use super::*;

    pub const SESSION_META: StateKey<SessionMeta> = StateKey::new("session.meta");
    pub const AGENT_CONTEXT: StateKey<AgentContextState> = StateKey::new("agent.context");
    pub const TURN_STATE: StateKey<TurnState> = StateKey::new("turn.state");
    pub const CHILD_DISPLAY_SINK: StateKey<Arc<dyn ChildDisplaySink>> = StateKey::new("child.display_sink");
    pub const WORKSPACE_POLICY: StateKey<WorkspacePolicy> = StateKey::new("workspace.policy");
    pub const SHARED_ARTIFACTS: StateKey<Arc<ArtifactStore>> = StateKey::new("shared.artifacts");
    pub const AGENT_MAILBOX: StateKey<Arc<AgentMailbox>> = StateKey::new("agent.mailbox");
}
```

- **`PROTO-API-03` (Typed `EventTopic<T>`, `HookKey<P>`, & Payloads)**: Mirrors `CTR-EVT-02` and `CTR-HOOK-02` with compile-time payload binding. `SessionDeletedEvent` and `topics::SESSION_DELETED` mirror the canonical `session.deleted` registration in `CTR-EVT-02`; `OperationMessage` and `topics::OPERATION_MESSAGE` mirror the root/global `operation.message` registration. `StatusBarUpdatedEvent` and its topic shape remain unchanged; exact scoped attach/activity invalidations and the root/global `live_session_count` invalidation follow `CTR-EVT-02`.

`ModelCatalogUpdatedEvent` and `topics::MODELS_UPDATED` mirror the root/global `models.updated` registration in `CTR-EVT-02`; the event is distinct from `OperationMessage` and carries no operation correlation.

The `llm.response.chunk` and `llm.response.completed` payloads carry the optional `llm_call_id` identity for one actual provider-method invocation. Every answer-text chunk and its accepted completion from the same invocation use the same ID; distinct invocations within one root or child execution use distinct IDs. An ID is meaningful only with the existing payload `session_id`, `agent_id`, and `turn_id` plus the exact existing `Turn Scope` (`EventEnvelope.scope_id`) and its `EventEnvelope.scope_lineage`; it is execution-scoped, not globally unique, and equal bare integers from different executions do not correlate. A completion synthesized without a provider-method invocation has no ID. The field does not alter the envelope, topic delivery, or any other event or response DTO.

```rust
// Spec: PROTO-API-03
use rcode_core::{DeliveryMode, EventTopic, HookErrorPolicy, HookKey};

// --- Event Payloads ---
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionCreatedEvent {
    pub meta: SessionMeta,
    pub scope_id: rcode_core::ScopeId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<OperationId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionClosedEvent {
    pub session_id: SessionId,
    pub reason: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<OperationId>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionDeletedEvent {
    pub session_id: SessionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<OperationId>,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionMetadataUpdatedEvent {
    pub meta: SessionMeta,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<OperationId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnSubmittedEvent {
    pub session_id: SessionId,
    pub turn_id: TurnId,
    pub input: String,
    pub source_frontend: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<OperationId>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnStartedEvent {
    pub session_id: SessionId,
    pub agent_id: AgentId,
    pub turn_id: TurnId,
    pub config_version: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<OperationId>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation_id: Option<OperationId>,
}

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

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FrontendPresentationEvent {
    pub session_id: SessionId,
    pub presentation: Presentation,
}


#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityCompletedEvent {
    pub operation_id: OperationId,
    /// Stable owner-defined code; never command text or user-controlled content.
    pub kind: String,
    pub status: ActivityStatus,
    /// Internal session-routing key; it is never serialized or exposed on the wire.
    #[serde(skip)]
    pub session_id: Option<SessionId>,
}

/// One safe root/global operation summary; source identity is trusted provenance, not an actor ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OperationMessage {
    pub operation_id: Option<OperationId>,
    /// Required, stable producer-supplied identifier from the closed `PROTO-API-12` list.
    pub kind: &'static str,
    pub source: OperationSource,
    pub status: ActivityStatus,
    pub content: String,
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

/// Public metadata-only update for one committed provider model catalog.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelCatalogUpdatedEvent {
    /// Configured provider instance ID, not the adapter kind.
    pub provider_id: String,
    pub generation: u64,
    pub count: u64,
}

pub mod topics {
    use super::*;
    pub const SESSION_CREATED: EventTopic<SessionCreatedEvent> = EventTopic::new("session.created", DeliveryMode::Reliable);
    pub const SESSION_CLOSED: EventTopic<SessionClosedEvent> = EventTopic::new("session.closed", DeliveryMode::Reliable);
    pub const SESSION_DELETED: EventTopic<SessionDeletedEvent> = EventTopic::new("session.deleted", DeliveryMode::Reliable);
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
    pub const FRONTEND_PRESENTATION: EventTopic<FrontendPresentationEvent> = EventTopic::new("frontend.presentation", DeliveryMode::Broadcast);
    pub const STATUS_BAR_UPDATED: EventTopic<StatusBarUpdatedEvent> = EventTopic::new("status_bar.updated", DeliveryMode::Broadcast);
    pub const ACTIVITY_COMPLETED: EventTopic<ActivityCompletedEvent> = EventTopic::new("activity.completed", DeliveryMode::Broadcast);
    pub const OPERATION_MESSAGE: EventTopic<OperationMessage> = EventTopic::new("operation.message", DeliveryMode::Broadcast);
    pub const MODELS_UPDATED: EventTopic<ModelCatalogUpdatedEvent> = EventTopic::new("models.updated", DeliveryMode::Broadcast);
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


`models.updated` is published under the root `Scope` after a successful per-provider catalog snapshot is committed and readable through `ProviderRegistry`; `generation` identifies that committed snapshot and `count` is its model-row count. Publish no event for failed, cancelled, stale, or superseded discovery. It carries no model IDs, endpoint, headers, credentials, or operation ID; daemon and other consumers receive it only through their existing explicit global event selection, never by matching `provider_id` to a session.
Operation-message semantics (`PROTO-API-03`, `PROTO-API-12`): `operation.message` is one typed, root/global Protocol `Broadcast`, with exact public projection `{ operation_id?, source_id, kind, status, content }` and no session-routing key. `kind` is required, a stable producer-supplied built-in ID from the single canonical list in `PROTO-API-12`, and is never user-controlled. `source_id` is required, stable, opaque trusted origin-instance provenance: examples include `plain:<instance>`, `tui:<instance>`, and `rpc:<connection>` for active clients, and `internal`, `watcher`, `signal`, `tool:<opaque-instance>`, or `agent:<opaque-instance>` when applicable. Trusted ingress/composition assigns it; untrusted request fields, command arguments, and metadata MUST NOT supply or replace it. It never contains a raw `AgentId` or other raw actor ID. Daemon subscription acknowledgement exposes the subscribing connection's own `source_id`; clients may compare locally, but Protocol/EventBus and daemon do not compute `is_self`, compare viewers, or add viewer pronouns. The ID is descriptive only: it grants no origin authorization and is not used to deduplicate, coalesce, or retry messages.

The outer operation owner creates at most one concise, neutral, actionable `message` from its safe typed outcome, naming the safe target and result and including relevant counts, versions, or status when applicable. It excludes private input or values, prompts, raw tool output, raw errors, capabilities, and raw actor IDs; source-specific identity does not change the message contract. The message is independent of actual lifecycle/business events, value-free `activity.completed`, and direct results: none is converted into, suppressed by, or used to duplicate the message. For child/tool execution, the producer owns any safe diagnostic once; it does not republish or reuse model-facing child status as a second user notice. Existing `SubagentResult`, `SubagentCompletedEvent`, tool results supplied to the model, turn answers, and LLM answer-suppression behavior remain unchanged.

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolDefinitionError {
    InvalidDefinition,
    InvalidArguments,
}

impl std::fmt::Display for ToolDefinitionError;
impl std::error::Error for ToolDefinitionError;

impl ToolDefinition {
    /// Validates this descriptor and its defaults without parsing caller-supplied arguments.
    pub fn validate(&self) -> Result<(), ToolDefinitionError>;
    /// Validates this descriptor, normalizes the owned input, and validates supplied and injected values.
    pub fn normalize_arguments(
        &self,
        arguments: serde_json::Map<String, Value>,
    ) -> Result<serde_json::Map<String, Value>, ToolDefinitionError>;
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
    /// Registers an unreserved tool as visible. Samples `tool.definition()` once and validates
    /// that exact descriptor outside registry locks before registration. Invalid definitions
    /// fail with a value-free `CoreError::External`; all failures leave the registry unchanged.
    pub fn register(&self, tool: std::sync::Arc<dyn Tool>) -> CoreResult<()>;
    /// Registers the sole callable tool for a name reserved through `reservation`; the sampled
    /// definition name MUST match the reserved name. Samples and validates that descriptor
    /// outside registry locks before registration. Invalid definitions fail with a value-free
    /// `CoreError::External`; failures do not change the reservation or add a callable tool.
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
    /// Looks up a visible callable tool by name; hidden, reservation-only, and currently invalid
    /// or name-mismatched dynamic definitions yield `None`.
    pub fn get(&self, name: &str) -> Option<std::sync::Arc<dyn Tool>>;
    /// Samples and validates the visible tool's current definition outside registry locks,
    /// returning that exact descriptor snapshot with its tool handle; invalid or name-mismatched
    /// definitions yield `None`.
    pub fn get_with_definition(
        &self,
        name: &str,
    ) -> Option<(std::sync::Arc<dyn Tool>, ToolDefinition)>;
    /// Lists only visible callable registrations whose current definitions are valid and
    /// match their registered names, in deterministic ascending order.
    pub fn list(&self) -> Vec<String>;
    /// Returns the exact current valid definitions for visible registrations, filtered by an
    /// optional allowlist (used for narrowed subagent scopes); invalid or name-mismatched
    /// definitions are omitted.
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

Reservation/visibility error and ownership semantics (`PROTO-API-04`, `PROTO-INV-03`): duplicate name/reservation failures (including duplicate names within one batch) use the existing `CoreError::DuplicateService` / `CoreError::External` contract; foreign-reservation, definition-name-mismatch, invalid-definition registration, and reservation-only `set_visibility`/`set_visibility_batch` failures use `CoreError::External` with fixed value-free diagnostics. No new `CoreError` variant is introduced, and failures MUST NOT overwrite, alias, or evict an existing reservation/registration. A `ToolReservation` is meaningful only to the registry that created it; dropping or cloning the handle never releases the reservation, which lives for the registry's lifetime. A reservation-only name is not a registration (`is_registered` is `false`, and `get`/`list`/`definitions` ignore it). A hidden callable registration is a registration (`is_registered` is `true`) but is invisible to `get`/`list`/`definitions` until set to `ToolVisibility::Visible`. `set_visibility` is the one-entry case of `set_visibility_batch` and follows the same validate-all-before-commit and atomicity contract. `list` and `definitions` MUST derive registry membership and visibility from one read snapshot, then sample and validate each current dynamic definition outside registry locks; no registry lock is held while calling `Tool::definition` or validating a schema. A single result never mixes pre-batch and post-batch visibility; an empty batch is a no-op.

Executable definition validation (`PROTO-API-04`): `ToolDefinitionError::{InvalidDefinition, InvalidArguments}` has fixed value-free display text and carries no schema, argument, or caller values. `ToolDefinition::validate` checks a non-empty tool name, unique non-empty parameter names, and each declared default against its `ParamType` and applicable schema constraints. `normalize_arguments` validates the same `ToolDefinition` snapshot and normalizes the owned caller map in one operation: it checks every required parameter against the original map before inserting defaults, injects defaults only for omitted optional parameters, and validates every supplied and injected value against `ParamType` and all applicable recursive schema constraints. A missing required field fails even if a default is declared. Invalid definitions return `InvalidDefinition`; malformed or disallowed arguments return `InvalidArguments`. Actual caller-supplied values are validated only at invocation, not parsed or cached during registration or discovery.

`raw_json_schema`, when present on an executable `ToolDefinition`, is validated as standard JSON Schema Draft 2020-12 using an explicitly selected dialect and offline validation. `$schema`, when present, MUST be exactly `https://json-schema.org/draft/2020-12/schema`; other dialects and unknown or unsupported required vocabularies are invalid, and unknown extension vocabularies do not grant validation semantics. `format` remains the Draft 2020-12 annotation by default. Every `$ref` and `$dynamicRef` MUST be fragment-only and resolve within that schema; external resources, custom registries/retrievers, network access, and filesystem lookup are forbidden. The root schema MUST describe an object whose `properties` names match `parameters` exactly, with each property's declared top-level `type` matching its `ParamType` and the root `required` set matching exactly the parameters marked required. Without `raw_json_schema`, the schema is derived from `parameters` and rejects unknown keys. With a raw schema, unknown keys remain rejected unless the root schema explicitly allows additional properties; any admitted additional values are recursively validated. Raw schemas are forwarded verbatim and are never rewritten.

These definition rules apply to executable `ToolRegistry` registrations and the validation helpers, not to provider-only `LlmRequest.tools` DTOs: provider-only definitions retain raw serde/pass-through behavior and are neither executed nor exposed through the registry.

- **`PROTO-API-05` (`LlmProvider` Trait & `ProviderRegistry`)**: Defines the provider contract and a root-bound registry with permanent plugin-ID reservations and owner-authorized configured-provider updates, without coupling to `rcode-agent-runtime`.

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

/// One allowlisted, safe model description returned by a provider or supplied as a manual row.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderModelInfo {
    /// Exact nonempty provider model identifier; catalog presence is not an inference whitelist.
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output_tokens: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_levels: Option<Vec<ThinkingLevel>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vision: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_calling: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelCatalogStatus {
    Loading,
    Unsupported,
    Failed,
    Stale,
    Available,
    ManualOnly,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProviderModelCatalog {
    /// Exact configured provider instance ID.
    pub provider_id: String,
    pub status: ModelCatalogStatus,
    /// `None` means no committed catalog generation exists yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<u64>,
    /// An empty list with `Available` is a successful empty discovery result.
    pub models: Vec<ProviderModelInfo>,
    /// Unix milliseconds of the last successful refresh for this instance.
    pub refreshed_at_ms: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ModelCatalogSnapshot {
    /// Enabled provider instances, sorted by exact `provider_id`.
    pub providers: Vec<ProviderModelCatalog>,
}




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
    fn native_continuation(&self) -> Option<NativeContinuationCapability> { None }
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
    /// Optional remote model discovery. `None` means unsupported; `Some(vec![])` is a successful empty result.
    async fn list_models(
        &self,
        scope: &Scope,
    ) -> rcode_core::CoreResult<Option<Vec<ProviderModelInfo>>> {
        Ok(None)
    }
}

/// Optional owner for process-wide catalog snapshots and asynchronous refreshes.
#[async_trait::async_trait]
pub trait ModelCatalogProducer: Send + Sync {
    fn snapshot(&self) -> ModelCatalogSnapshot;
    async fn prepare_refresh(
        &self,
        scope: &Scope,
        provider_id: Option<&str>,
    ) -> rcode_core::CoreResult<()> { Ok(()) }
    async fn refresh(
        &self,
        scope: &Scope,
        provider_id: Option<&str>,
    ) -> rcode_core::CoreResult<ModelCatalogSnapshot>;
}

pub struct ProviderRegistry { /* Arc<ProviderRegistryInner>; captures the root ConfigStore */ }

/// Opaque, registry-bound authority for one permanently reserved plugin provider ID.
/// Its fields are private and it is not `Clone`.
pub struct PluginProviderOwner { /* Weak<ProviderRegistryInner>, exact ID */ }

/// Opaque, registry-bound authority for the one configured-provider set owner.
/// Its fields are private and it is not `Clone`.
pub struct ConfiguredProviderOwner { /* Weak<ProviderRegistryInner> */ }

impl ProviderRegistry {
    /// Binds this registry to the supplied root's ConfigStore. Call only with the composition root.
    pub fn new(root: &rcode_core::Scope) -> Self;
    /// Permanently reserves an exact plugin ID and returns authority limited to that ID.
    pub fn declare_plugin(&self, id: &str) -> rcode_core::CoreResult<PluginProviderOwner>;
    /// Claims the sole configured-provider authority.
    pub fn claim_configured_owner(&self) -> rcode_core::CoreResult<ConfiguredProviderOwner>;
    /// Returns an enabled provider only; disabled plugin reservations return `None`.
    pub fn get(&self, id: &str) -> Option<std::sync::Arc<dyn LlmProvider>>;
    /// Returns enabled provider IDs only, sorted ascending.
    pub fn list(&self) -> Vec<String>;
    /// Returns one coherent snapshot of enabled provider instance IDs and provider handles.
    pub fn enabled_providers(&self) -> Vec<(String, std::sync::Arc<dyn LlmProvider>)>;
    /// Synchronously commit only while this exact provider instance is enabled.
    /// The closure cannot await, perform I/O, reenter this registry or publish events.
    pub fn with_current_provider<R>(&self, id: &str, expected: &std::sync::Arc<dyn LlmProvider>, f: impl FnOnce() -> R) -> Option<R>;
    /// Returns the coherent process-wide catalog snapshot without I/O.
    pub fn model_catalog_snapshot(&self) -> ModelCatalogSnapshot;
    /// Refreshes one enabled provider instance, or all enabled instances when `provider_id` is `None`.
    /// Delegates to the installed producer; the supplied scope is used only for cancellation and is never retained.
    pub async fn refresh_model_catalog(
        &self,
        scope: &Scope,
        provider_id: Option<&str>,
    ) -> rcode_core::CoreResult<ModelCatalogSnapshot>;
}

impl PluginProviderOwner {
    pub fn id(&self) -> &str;
    /// Enables this reserved ID when disabled; provider.id() must match exactly.
    pub fn enable(&self, provider: std::sync::Arc<dyn LlmProvider>) -> rcode_core::CoreResult<()>;
    /// Replaces the enabled provider for this ID; provider.id() must match exactly.
    pub fn replace(&self, provider: std::sync::Arc<dyn LlmProvider>) -> rcode_core::CoreResult<()>;
    /// Disables this ID without releasing its reservation.
    pub fn disable(&self) -> rcode_core::CoreResult<()>;
}

impl ConfiguredProviderOwner {
    /// Read-only precommit check of candidate IDs against each other and plugin reservations.
    pub fn validate_ids(&self, ids: &[String]) -> rcode_core::CoreResult<()>;
    /// Atomically replaces the complete configured-provider set after a locked full recheck.
    pub fn replace_all(
        &self,
        providers: Vec<std::sync::Arc<dyn LlmProvider>>,
    ) -> rcode_core::CoreResult<()>;
    /// Installs the single catalog producer through this configured-provider owner; the owner retains its strong handle.
    pub fn install_catalog(
        &self,
        producer: std::sync::Weak<dyn ModelCatalogProducer>,
    ) -> rcode_core::CoreResult<()>;
}

`ProviderRegistry::new` MUST be called exactly once for the composition on its root `Scope`; it captures a clone of `root.config_store()` and retains no `Scope`. Register the resulting `Arc<ProviderRegistry>` only in root `Services`. Child scopes inherit that service and MUST NOT construct or shadow a registry. A standalone composition constructs its registry from its actual root scope, so the declaration cutoff is bound to that root's own `ConfigStore`. The registry and its opaque owner handles use only `std`; handles retain a `Weak` reference to private registry state, avoiding an ownership cycle. No registry mutation accepts a replacement `Scope` or `ConfigStore`.

The `ProviderRegistry` snapshot, refresh and local revision watch are the sole shared root-service surface for catalog consumers. Snapshot and refresh delegate to the optional producer installed through `ConfiguredProviderOwner::install_catalog` and Protocol performs no discovery or provider I/O. `rcode-llm-providers` owns the asynchronous producer and is the sole policy owner for automatic discovery (`LLM-API-05`); Protocol MUST NOT infer eligibility from provider IDs, adapter kinds, URLs, or credentials. `auto_discover` governs background automatic enrollment only and never gates an explicit refresh of an enabled provider that supports `LlmProvider::list_models`. An uncomposed root still reports enabled plugin provider IDs as `Unsupported`. Snapshot/refresh results MUST NOT expose rows for a disabled or replaced provider instance. Catalog data is process-local, session-independent, and never checkpointed; completion consumes only a pure projection of an existing snapshot. For an explicit refresh, await the installed producer’s default-success `prepare_refresh` callback before capturing the enabled-provider snapshot, without a registry lock across the await. Propagate a preparation error. The producer can recover pending activation on unfiltered refresh (`LLM-API-01`); the normal instance checks across discovery remain mandatory. Pure snapshots and automatic discovery never initiate recovery.

`ProviderRegistry::watch_model_catalog(&self, wake: &Arc<dyn Fn() + Send + Sync>)` registers a process-local, weak invalidation callback using only `std`. Retaining the callback keeps the subscription live; dropping it unsubscribes. Registry membership, instance or producer changes signal watchers after mutation. The installed producer calls `ProviderRegistry::notify_model_catalog_changed()` after publishing changes to its visible projection, including manual-only reconciliation and observed identity invalidation. Callbacks run outside locks, must be nonblocking and only schedule a reread. Signals carry no data, may coalesce, and create no bus event, RPC subscription or operation. Consumers subscribe before the initial full read and consume pending signals before rebuilding, so that mutations racing a read remain pending. A targeted action result is never an authoritative full snapshot.

Plugin IDs are nonempty, exact strings with no normalization. Each plugin declares its ID only during `Extension::init`, through `declare_plugin`; the declaration permanently reserves the ID in the disabled state, and duplicate IDs fail even if the earlier reservation is disabled or its capability was dropped. It also fails if that ID is already present in the configured-provider set. While holding the registry write lock, `declare_plugin` checks the captured root store's `is_startup_frozen()`: a frozen store rejects the declaration, and a successful check is the declaration's linearization point. Core exposes the frozen state, not an exact init-phase capability, so init-only timing remains a trusted extension obligation; the registry does not claim to distinguish an out-of-init call made before freeze. No observer, validator mutation, or new Core lifecycle API is used. Dropping a capability or disabling its provider never frees its ID.

`PluginProviderOwner` can affect only its one exact reserved ID. `enable` succeeds only while that reservation is disabled; `replace` succeeds only while it is enabled; both reject a provider whose `id()` differs from the reservation. `disable` removes only the callable provider and preserves the reservation. All operations are synchronous and serialized by the registry lock. They do not revoke `Arc<dyn LlmProvider>` handles already returned by `get`, so an already-resolved request may finish against its captured provider after disable or replacement. `get` and `list` expose enabled providers only; `list` is sorted and omits every disabled reservation.

The configured-provider authority is independently claimed exactly once during `init`. Claiming it uses the same captured-root freeze check under the registry write lock and cannot be repeated, including after the owner handle is dropped. `validate_ids` is a read-only precommit check: it rejects empty or duplicate candidate IDs and any exact collision with a plugin reservation, including a disabled one, without changing registry state. Initial configured providers are installed in the existing `post_init` through `replace_all`; that method repeats the full nonempty-ID, duplicate, provider-ID, and plugin-reservation checks under the write lock, then replaces the entire configured set atomically or leaves the old set untouched. The configuration owner uses the same atomic operation for permitted hot changes. It may change only its configured set; it cannot enable, replace, or disable a plugin reservation. No unconditional `register`, `upsert`, or `remove` API exists. Duplicate, late, mismatched-owner, and collision failures use existing value-free `rcode_core::CoreError` results; no Core error variant or dependency is added.

`LlmResponse.extra["thinking"]` optionally carries completed readable provider thinking as a JSON string, including assembled streamed thinking. An absent, empty, or non-string field supplies no completed thinking. `ThinkingDelta` is distinct from answer text; exhaustive consumers of `LlmStreamEvent` must handle both variants.

`LlmResponse.request_output_duration_ns` is an optional positive duration obtained by checked subtraction of monotonic timestamps for the successfully accepted streamed HTTP request that produced the response. A provider MUST measure it from immediately before dispatching the successful HTTP attempt, after request preparation, through completion of the response-body read that supplies its accepted native terminal frame. Only that attempt contributes; failed attempts and retry backoff are excluded. The duration includes network delivery, provider queueing and prefill, hidden generation, and proxy delivery; it excludes independent tool-execution gaps, can understate decoding, and is not a measurement or claim of model decode speed. One buffered body read may supply the accepted terminal; no number of fragments or visible-text classification is required. Complete-only, synthetic, failed or cancelled responses, and unavailable, zero, or overflowing timing provide no duration.

For a strict Responses stream, the response is published only after its existing clean-EOF and tail validation succeeds, but the duration stops at the terminal-frame read and excludes the EOF tail; invalid tail data means no accepted response or duration. Existing Chat `[DONE]` compatibility is unchanged: `[DONE]` remains an accepted terminal when `finish_reason` is missing.
This JSON field defaults to `None` when absent and `None` is omitted when serializing; zero is invalid. `stream_output_duration_ns` is not an alias or fallback. This is a source-level replacement, so direct `LlmResponse` struct literals must initialize `request_output_duration_ns`, typically to `None`. No stream event variant or provider method is added.

At successful response append, the runtime may store completed readable thinking in the assistant message as `ThinkingDisplay` under `THINKING_DISPLAY_KEY` (`PROTO-API-01`). `turn_id` identifies the generating turn and `text` is nonempty. Old records or malformed or empty display metadata supply no replayable thinking. The stored key is visible to history readers and in the completed-message event; the runtime removes it from request-message copies before `LLM_BEFORE_REQUEST`. Neither representation is provider-native continuation state.

An opted-in provider may return a `ProviderContinuation` only in an assistant response message's `extra[PROVIDER_CONTINUATION_KEY]`. The v1 envelope is a JSON object with exactly seven required fields and no others: `version`, `provider`, `model`, `dialect`, `scope`, `payload`, and `prefix`. `version` MUST equal `1`; `provider` is the exact producing `LlmProvider::id()` registration ID; `model` is the exact requested model string; `dialect` MUST match the provider capability and its wire format; and `scope` MUST exactly match the capability's nonsecret scope. `payload` is the complete dialect-owned JSON wire state, preserved at value fidelity including array order; it MUST NOT contain credentials, raw route secrets, or server-side session linkage. `ProviderContinuation::Debug` omits both `payload` and `prefix`. The five dialect variants serialize as distinct `snake_case` tags: `anthropic_messages`, `deepseek_chat`, `kimi_chat`, `openai_responses`, and `deepseek_responses`.

`native_continuation_prefix_bytes(effective_request, prefix_len)` is the shared pure, deterministic, zero-I/O helper. `effective_request` MUST be the exact final authoritative request delivered to the resolved provider, after permitted hooks and runtime reattachment of eligible continuation metadata from authoritative history. The runtime MUST NOT hash an unvalidated hook request or raw store projection; a directly called adapter uses the `LlmRequest` it actually received. `prefix_len` is a count of messages, not an index adjustment: it is `effective_request.messages.len()` when producing the response envelope, and equals the zero-based index of the assistant message carrying an existing envelope when validating it. Values greater than `messages.len()` return `NativeContinuationPrefixError::PrefixLengthOutOfRange { prefix_len, message_count }`.

The canonical request projection includes exactly `provider`, `model`, `system_prompt`, `messages[..prefix_len]`, `tools`, and `extra`, using the declared `LlmRequest`/DTO serde field names and omission rules. It excludes `temperature`, `max_tokens`, `thinking_level`, `timeout_ms` and `max_retries`. The `extra` map in an effective request contains only nonsecret request extensions that affect wire input; every entry participates. Provider credentials, adapter configuration beyond the listed request fields, capability scope, and raw route/account secrets are not inputs and MUST remain outside this request projection and its `extra` map. The helper does not inspect adapter configuration or use key-name heuristics to find secrets.

Within `messages[..prefix_len]`, each message projects exactly `role` (the snake_case role string), `content`, `tool_calls` (in input order, each call containing exactly `id`, `name`, and `arguments`), `tool_call_id` (a string or JSON `null`), and `extra` (all entries except `THINKING_DISPLAY_KEY` and `PROVIDER_CONTINUATION_KEY`). `timestamp_ms` is excluded entirely; `TOOL_RESULT_IS_ERROR_KEY` and every other nonexcluded message extra participate. Message order, tool-call order, tool parameter order, and every nested JSON array order are preserved. Recursively canonicalize every JSON object map, including request/message extras, message objects, tool definitions, and tool-call arguments, by sorting member keys in ascending UTF-8 byte order. Encode the resulting projection as compact UTF-8 JSON using `serde_json` string/number encoding, with no insignificant whitespace or trailing newline, independent of source map insertion order. Prefix bytes are exactly `b"rcode.provider-continuation.prefix.v2\0"` concatenated with those canonical JSON bytes. This is a clean cutover of the fingerprint domain, independent of the envelope schema. No legacy digest verification, conversion or fallback is supported.

The helper returns `NativeContinuationPrefixError::Serialization(serde_json::Error)` on canonical-serialization failure, with no partial bytes or lossy fallback; it does not validate provenance or tool pairing. It performs no hashing and adds no `sha2` dependency. Runtime and `llm_providers` MUST compute SHA-256 over exactly the returned bytes; `ProviderContinuation.prefix` is the 64-character lowercase hexadecimal digest, with no additional prefix or transformation.

Native dialects may use an automatically managed opaque scope or an explicit owner-managed nonsecret identity override (`LLM-API-02`). A missing capability cannot authorize native replay. `NativeContinuationCapability` has no version field; any “capability version” check means only `ProviderContinuation.version == 1`. Older records, unknown versions or dialects, malformed values, and envelopes with missing or extra v1 fields remain readable as opaque `DialogMessage.extra` JSON but are never replayable. An adapter directly called with a request MUST independently validate provenance, payload shape, projected assistant content/tool calls, prefix, and tool-result pairing before any network I/O. A required missing, mismatched, truncated, changed, or reordered prefix, or malformed/partial/ambiguous tool pair, fails closed; adapters MUST NOT guess, drop or reorder messages, shorten history, fabricate native items, or rerun tools. A tool call MUST have exactly one matching `Role::Tool` result by `tool_call_id`; orphan, missing, duplicate, or malformed pairs are rejected. The reserved `TOOL_RESULT_IS_ERROR_KEY` is a JSON boolean on tool results; its absence on a legacy message means success (`false`), and malformed present values are not coerced.

`pub fn active_tool_history_start(messages: &[DialogMessage]) -> usize` identifies the active suffix under the settlement rule below. It returns zero if no boundary exists, otherwise the index immediately after the last boundary. This pure helper does not replace full history validation.

The official `openai` provider kind uses `OpenaiResponses` for the OpenAI Responses API; `openai_compat` remains the Chat Completions provider and is the migration path for Chat Completions endpoints. The initial OpenAI Responses request MUST use `store: false`. Continuation uses full local message replay and MUST NOT chain through server-side response IDs. `DeepseekResponses` is a separate dialect from `DeepseekChat`; DeepSeek/Kimi Chat dialect selection is explicit configuration, not inferred. OpenAI Responses and DeepSeek Responses item schemas and stream-event parsing are dialect-specific and MUST NOT be cross-interpreted. No dialect's native payload changes the local message history or session-store pruning semantics.

`native_continuation()` is synchronous, uses no storage or network I/O (it may inspect the current injected credential source), and reports what the resolved adapter accepts; its default is `None`. A provider `Arc` returned by `get` is pinned for that already-resolved request, which may finish after a later disable or replacement. Before each later dispatch carrying native continuation state, the runtime rechecks the provider ID through `get`. If the ID is disabled or unavailable (`get` returns `None`), the continuation aborts through the existing failure path without fallback. If the ID remains enabled, the continuation uses the previously captured provider `Arc` and matching capability, even if the registry now maps that ID to a replacement; it MUST NOT retarget the continuation to the new `Arc`. A capability is not a guarantee of upstream acceptance. If the applicable provider, model, dialect, or scope does not match exactly, the envelope is incompatible and cannot be replayed. Resolved credentials and custom routing details cannot be inferred from the nonsecret scope label; operators control explicit overrides (`LLM-API-02`).

Settlement is determined from authoritative ordered history before hooks: the suffix of assistant tool batches and their paired results after the latest user message or final assistant message without tool calls is active. Without a boundary, trailing batches remain active. A new user input ends prior execution, including a stopped loop with complete results, but never repairs unpaired calls. In an active loop every required identity, prefix, role, tool pair and pinned capability MUST still match. For settled entries only, a changed provider, model, dialect, effective scope or absence of native capability selects ordinary history for those incompatible entries. Omit only their reserved envelopes from the outgoing copy, without modifying history, rerunning tools, or synthesizing reasoning. Invalid envelope shape/version, invalid pairing and required same-identity prefix violations remain failures. Direct adapters never accept a foreign envelope: ordinary projection is the runtime’s responsibility. An active binding MUST NOT be downgraded by hooks.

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
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ModelFieldPatch<T> {
    Preserve,
    Clear,
    Set(T),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionModelPatch {
    pub primary: ModelFieldPatch<ModelSpec>,
    pub fallbacks: ModelFieldPatch<Vec<ModelSpec>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StoreDeleteOutcome {
    Deleted,
    NotFound,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreModelPatchOutcome {
    pub meta: SessionMeta,
    pub changed: bool,
}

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
    /// Updates a stored session's complete `metadata` map under its internally acquired exclusive
    /// lease. Default implementation returns `CoreError::External` for custom external stores;
    /// official stores persist and return the updated `SessionMeta`. Model-only writes use the
    /// atomic `patch_session_model` instead so unrelated keys are preserved.
    async fn update_session_metadata(
        &self,
        session_id: &SessionId,
        metadata: std::collections::BTreeMap<String, String>,
    ) -> rcode_core::CoreResult<SessionMeta>;
    /// Atomically applies independent patches to the reserved primary-model and fallback keys
    /// under one internally acquired exclusive per-session lease. This is one store operation,
    /// never a separate `load_session` plus whole-map `update_session_metadata`. `Preserve` and
    /// value-identical fields return authoritative post-operation `meta` with `changed: false`
    /// and perform no write; `Clear` removes only that field's reserved key and `Set` updates
    /// only that field, preserving every other metadata entry, title, tag, and `extra`. Missing
    /// sessions fail and are never recreated. Memory, JSONL, shared, and runtime-fallback stores
    /// use this same contract. Callers MUST NOT hold this ID's lease.
    async fn patch_session_model(
        &self,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> rcode_core::CoreResult<StoreModelPatchOutcome>;
    /// Deletes stored metadata and history under one internally acquired exclusive session lease.
    /// It distinguishes actual removal from absence without a prior list/read. Callers MUST NOT
    /// hold this ID's lease; shared and fallback stores return the same `Deleted`/`NotFound` result.
    async fn delete_session(&self, session_id: &SessionId) -> rcode_core::CoreResult<StoreDeleteOutcome>;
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
    /// Creates one live session. When it mints the `SessionId`, it uses the UUIDv4
    /// `session-<uuid>` form (`PROTO-API-01`); its real `session.created` event carries the
    /// supplied operation ID.
    async fn create_session(
        &self,
        operation: OperationContext,
        title: Option<String>,
        tags: Vec<String>,
        metadata: std::collections::BTreeMap<String, String>,
        directory: Option<std::path::PathBuf>,
    ) -> rcode_core::CoreResult<OperationResult<SessionMeta>>;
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
    /// is the lease-bound standalone `SessionStore::load_session`, waiting cancellation-safely;
    /// registration is atomic and does not call `create_session`, overwrite stored metadata or
    /// history, publish `session.created`, or hold a lease across handle construction. An
    /// already-live session is an idempotent no-op; a missing stored session propagates the
    /// store's identity error. The direct result retains the supplied operation ID.
    async fn attach_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
    ) -> rcode_core::CoreResult<OperationResult<SessionMeta>>;
    /// Closes only a live session; it never performs durable deletion.
    async fn close_session(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        reason: String,
    ) -> rcode_core::CoreResult<OperationResult<SessionCloseOutcome>>;
    /// Deletes durable session metadata/history only after explicit confirmation.
    /// A live target is closed first; `ClosedButNotDeleted` preserves that real partial outcome.
    async fn delete_session_confirmed(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
    ) -> rcode_core::CoreResult<OperationResult<SessionDeleteOutcome>>;
    /// Atomically replaces the complete metadata map across storage, live handle, and scope,
    /// validates reserved model keys, and emits `SESSION_METADATA_UPDATED` with this operation ID.
    /// Model-only CLI/RPC edits MUST instead use `patch_session_model` to preserve other fields.
    /// Unsupported implementations return `CoreError::External`.
    async fn update_session_metadata(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        metadata: std::collections::BTreeMap<String, String>,
    ) -> rcode_core::CoreResult<OperationResult<SessionMeta>>;
    /// Applies only the model-key patch under per-live-incarnation owner serialization. It calls
    /// the store's atomic patch, reconciles live metadata from the authoritative post-operation
    /// `meta`, and emits `SESSION_METADATA_UPDATED` only when `changed` is true. Agent/runtime,
    /// CLI, and RPC callers share this serialization; no external same-ID `SessionLease` may be held.
    async fn patch_session_model(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> rcode_core::CoreResult<OperationResult<StoreModelPatchOutcome>>;
    /// Cancels only the active turn (or the specified `turn_id`) within `session_id`, leaving
    /// the session alive. Returns admission acceptance without waiting for turn termination.
    async fn cancel_turn(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: Option<&TurnId>,
    ) -> rcode_core::CoreResult<OperationResult<TurnCancelOutcome>>;

    /// Awaits one accepted job's typed terminal result after its ordered Reliable publications.
    /// Event-driven submissions share this work path; close must settle accepted queued jobs once.
    async fn submit_turn_and_wait(
        &self,
        operation: OperationContext,
        session_id: &SessionId,
        turn_id: TurnId,
        input: String,
        source_frontend: String,
    ) -> rcode_core::CoreResult<OperationResult<TurnCompletedEvent>>;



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
    async fn list_subagents(&self, session_id: &SessionId) -> CoreResult<Option<Vec<SubagentSummary>>>;
    async fn inspect_subagent(&self, session_id: &SessionId, child_agent_id: &AgentId) -> CoreResult<Option<SubagentView>>;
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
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
    /// Only a spawner that owns the diagnostic for every terminal child failure may opt in.
    fn failure_feedback(&self) -> ToolFeedback { ToolFeedback::Standard }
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

Session-store error semantics (`PROTO-API-06`): a duplicate `create_session` MUST fail without overwriting existing metadata or history; `delete_session` for a nonexistent session MUST return `Ok(StoreDeleteOutcome::NotFound)`; any other operation addressing a missing session — including `load_session` and `lease_session` — MUST return the existing `CoreError::External` variant populated with the store implementation's extension identity (for `rcode-session-store`, `extension: "session_store"`) — no new `CoreError` variant is introduced (`CTR-ERR-01`). A missing agent is not a session error: `SessionLease::load_messages` returns an empty history, and `SessionLease::fork_messages` from a missing source agent creates an empty target snapshot except for the explicitly declared JSONL case-variant storage-identity failures in `STR-API-03`. Those failures do not alter missing-source `load_messages` behavior. An operation attempted through an already-released lease MUST fail with the same identity-populated `CoreError::External` and MUST NOT write, reuse a cached writer, or resurrect the lease; `SessionLease::release` itself is the exception and remains idempotently successful.

Operation correlation (`PROTO-API-06`, `PROTO-API-12`): `SessionController::create_session` now accepts the caller's `OperationContext` and returns `OperationResult<SessionMeta>`. The actual `session.created` payload carries that same `operation_id`; `EventEnvelope::id` remains the independent bus event ID and is never returned as a creation receipt. `create_session_with_receipt` is removed without an alias or compatibility shim. Publication does not itself prove that a particular observer received the event.
A relative explicit `directory` is relative to the creation process cwd; `None` captures that cwd. The Controller resolves the chosen path to an existing canonical absolute directory before storing or creating the live handle. A missing, invalid or unrepresentable path fails without creating a session. Implicit creation also captures the creation process cwd. Restoring or attaching never resamples it.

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

**Private child inspection (`PROTO-API-06`, `DIR-INV-07`)**: Both optional controller queries default to `Ok(None)` for unsupported inspection. A supported list returns `Some` even when empty. Reject missing or retired live sessions, unknown children and invalid lineage, without implicit creation, attachment, subscription, operation identity or publication. Require a registered descendant of this exact session's root (including nested children); guard against cycles and stale incarnations. Return deterministic summaries with child and parent IDs, role, context mode, observed status and optional task summary. Distinguish process-local activity from historical registration; do not invent past outcomes. The view carries that summary, ordered display messages, current live display activity, applicable execution metrics and explicit truncation information.
`ChildConversation.title` and `SubagentSummary.title` are optional immutable display metadata from the original spawn name. List and view expose the same registered title independently of running state or task summary. Omit absent titles on serialization and accept missing fields in older registrations, checkpoints and summaries. Never infer a title from history or a task prompt.

Display the selected conversation as the main conversation would appear, including inherited fork context. Include user tasks, visible thinking, answers, tool names, displayed output and results, system notices, errors and authenticated footer data. Preserve call boundaries and visibility controls. Do not expose raw provider continuations, arbitrary metadata, private hook or credential data, or deeply internal state. Use serializable display projections, never raw history dumps. Ordinary retention, display bounds and transport limits apply. No legacy reconstruction or invented transient history. Inspection MUST NOT submit input or alter execution, history, focus or parent replay.

`ChildDisplayEvent` (`PROTO-API-02`) carries synchronous borrowed display inputs: execution content and errors, thinking and answer fragments and completed calls, genuine tool starts, chunks and completions including feedback. The optional `CHILD_DISPLAY_SINK` captures them directly at existing output sites. No I/O, asynchronous fan-out, changes to Broadcast delivery or duplicate publications. Each execution shadows any inherited sink. Bound display retention with visible truncation, reconcile fragments and completion without duplicates, and preserve delegated feedback behavior.
Tool activity preserves the actual producer name, call identity, ordered stream chunks, truncation, elapsed time, error and delegated-feedback semantics. A rejection before start still carries its tool name without a fabricated start. Retain visible chunks beside terminal notices; never expose suppressed private error bodies or duplicate streamed output.

Child conversations (`PROTO-API-06`): registration identifies the original owning parent and role/mode in the session already bound to the lease. It never stores a prompt, raw configuration, historical permissions or live state. Identical registration is idempotent; conflicting identity cannot replace an existing registration. Default lease methods report unsupported or missing without changing fresh spawn behavior. A history file alone neither proves ownership nor makes a legacy child resumable. `SubagentSpec.resume_agent_id` requests explicit continuation under the same parent session; the runtime verifies direct ownership and current authorization (`AGT-API-05`). The child retains its `AgentId`, creates a fresh `TurnId` and scope, and does not fork or replace prior history on resume.

Checkpoint fail-closed (`PROTO-API-06`): for a shared backend, checkpoint verification of a session MUST run under that session's lease and MUST fail closed when stored state changed after the checkpoint was taken; it MUST NOT overwrite newer shared state. That verification is point-in-time while the lease is held: the lease is released before the remaining restore preparation and apply, so subsequent shared-writer drift is expressly accepted and is neither revalidated nor overwritten by restore. The checkpoint participant contract itself is owned by `rcode-session-store` and the checkpoint subsystem, not by `rcode-protocol`.

Attach (`PROTO-API-06`): `SessionController::attach_session` is a standalone operation whose committed-metadata read is `SessionStore::load_session` — the lease-bound standalone read that waits cancellation-safely like any other acquirer — so attach never performs a passive metadata read and never re-enters the lease. For a session not already live in this process it reads the committed metadata via `load_session`, builds the live handle without calling `create_session`, and registers it atomically; it does not hold or acquire a `SessionLease` across handle construction, leaves stored metadata and history untouched, and emits no `session.created`. An already-live session is a no-op returning its metadata without calling the store. Two simultaneous attach calls for one ID MUST yield one live handle and both return the stored metadata; a missing stored session surfaces the store's identity error. Attach is explicit: submitting a turn for a stored-but-unattached session keeps the existing unknown-session/auto-create behavior, and this contract prescribes no frontend command.

Stored-session discovery and live status (`PROTO-API-06`): `SessionController::list_stored_sessions` is passive discovery backed by the configured `SessionStore` or `agent_runtime`'s internal fallback when no store is configured. It follows `SessionStore::list_sessions` semantics: ascending `SessionId` order, no session lease, and a deliberately non-atomic listing that skips an entry deleted before its metadata is read while propagating other errors. It reports storage presence, not local liveness, and MUST NOT attach sessions. Its default returns the existing `CoreError::External` unsupported error; an unsupported implementation MUST NOT return an empty vector as a substitute.

`SessionController::read_live_session_status` is a live-only, immediate in-memory read. It does not read `SessionStore`, acquire or wait for a `SessionLease`, attach, or activate a stored-only session. `Ok(None)` means the requested session is actually not live in this process; unsupported implementations return `Err(CoreError::External)` and MUST NOT substitute `None`, `busy: false`, or another pretend idle value. The snapshot is not atomic with a stored-session listing, a journal summary read, or any other source read. `busy` is the authoritative queued-or-running worker state; `turn_active` independently reports an active root execution, so queued-only work is busy but not turn-active. `primary_model` is the currently effective primary `ModelSpec` only when valid and available; it has no invented provider/model default and exposes no raw configuration. `background_busy_count` is populated only when requested, excludes the target session, and uses `Some(0)` for a measured zero and `None` when not requested. None of these additions changes legacy status providers or their values.
`LiveSessionStatus.scope_id` comes from the same authoritative registered live handle as the status fields and is used for the live-incarnation status GET/watch fence and the private `frontend.presentation` routing fence. Correlate an envelope with that current scope (or use its `scope_lineage` to verify the current scope as the publisher's session ancestor); do not accept SessionId-only or arbitrary descendant-scope matches. A presentation requires the exact live session scope and lineage, not its descendants. This does not alter legacy `status.updated` forwarding or routing. `ScopeId` is not serde, wire, RPC, or display data: no new RPC returns it, and the pure status projector does not receive or project it.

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

- **`PROTO-API-08` (Shared Command Registry, Grammar, Classification, Parsing & Completion Contract)**: Enables extensions and frontends to describe slash-command arguments once and share strict execution parsing, pre-admission query/action classification, and tolerant completion without coupling to frontends (`DIR-INV-02`, `ARCH-INV-02`). `CommandRegistry` remains the existing root `Services` service; no command-name whitelist or Core/bus dependency is added.

```rust
// Spec: PROTO-API-08
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandHistory {
    None,
    Process,
    #[default]
    Persistent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandInputPolicy {
    pub history: CommandHistory,
    pub echo: bool,
}

pub fn command_input_policy(input: &str, commands: &[CommandSpec]) -> CommandInputPolicy;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandSpec {
    pub name: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub aliases: Vec<String>,
    pub usage: String,
    pub summary: String,
    pub grammar: CommandGrammar,
    /// Defaults to persistent history and echo; omitted on the wire when default.
    pub input_policy: CommandInputPolicy,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandGrammar {
    /// Complete argument sequences accepted by this command. An empty `arguments`
    /// sequence is the explicit no-argument form.
    pub alternatives: Vec<CommandAlternative>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandAlternative {
    pub arguments: Vec<CommandArgSpec>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<CommandOptionSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_policy: Option<CommandInputPolicy>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandOptionSpec {
    pub name: String,
    pub long: String,
    pub short: Option<char>,
    pub description: String,
    pub arity: CommandOptionArity,
    #[serde(default)]
    pub repeatable: bool,
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum CommandOptionArity {
    Flag,
    Value { kind: CommandArgKind, candidate_source: Option<CommandCandidateSource> },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandArgSpec {
    pub name: String,
    pub kind: CommandArgKind,
    pub cardinality: CommandArgCardinality,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate_source: Option<CommandCandidateSource>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandChoice {
    pub value: String,
    pub description: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CommandArgKind {
    /// One decoded shell-like token.
    Token,
    /// One decoded token interpreted by the owner as a session identifier.
    SessionId,
    /// One token that must equal this case-sensitive literal.
    Literal { value: String, description: String },
    /// One token selected from these case-sensitive literal values.
    Choice { values: Vec<CommandChoice> },
    /// The remaining shell-like words as one decoded value, retaining whitespace
    /// between source words.
    FreeTextRemainder,
    /// The remaining source text, passed verbatim to the command's embedded syntax.
    RawRemainder,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CommandArgCardinality {
    Required,
    Optional,
    ZeroOrMore,
    OneOrMore,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum CommandCandidateSource {
    /// Values and safe display metadata come from `CommandCompletionContext::sessions`.
    Sessions,
    /// Values and safe display metadata come from the matching context key.
    Context { key: String },
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandContext {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandByteSpan {
    /// Inclusive UTF-8 byte offset in the original command line.
    pub start: usize,
    /// Exclusive UTF-8 byte offset in the original command line.
    pub end: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandArgument {
    /// The descriptor's name; repeated values produce repeated entries with this name.
    pub name: String,
    /// Decoded logical value, except `RawRemainder`, which is the exact source text.
    pub value: String,
    /// Source byte bounds including quotes and escapes; a free-text bound can enclose removed options.
    pub raw_span: CommandByteSpan,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandInvocation {
    /// Always the canonical command name, even when the input used an alias.
    pub command_name: String,
    pub arguments: Vec<CommandArgument>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub options: Vec<CommandOptionOccurrence>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandOptionOccurrence {
    pub name: String,
    pub value: Option<String>,
    pub option_span: CommandByteSpan,
    pub value_span: Option<CommandByteSpan>,
    pub preceding_positional_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandOutput {
    pub content: String,
    #[serde(default)]
    pub is_error: bool,
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub extra: serde_json::Map<String, Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presentation: Option<Presentation>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommandKind {
    Query,
    Action,
    Caller,
}
pub enum CommandFeedback { Direct, OperationMessage }
pub enum CommandTerminal { None, Reload }
pub enum ToolFeedback { Standard, Delegated }

/// Non-Clone, non-serializable parser/handler result classified before operation admission.
pub struct PreparedCommand {
    handler: RegisteredCommand,
    invocation: CommandInvocation,
    kind: CommandKind,
}
impl PreparedCommand {
    pub fn kind(&self) -> CommandKind;
    pub fn feedback(&self) -> CommandFeedback;
    pub fn terminal(&self) -> CommandTerminal;
}

#[async_trait::async_trait]
pub trait SharedCommand: Send + Sync {
    fn spec(&self) -> &CommandSpec;
    /// Pure classification of this complete parsed form; required for every registered command.
    fn kind(&self, invocation: &CommandInvocation) -> CommandKind;
    fn feedback(&self) -> CommandFeedback { CommandFeedback::Direct }
    fn terminal(&self, invocation: &CommandInvocation) -> CommandTerminal { CommandTerminal::None }
    async fn execute(
        &self,
        scope: &rcode_core::Scope,
        operation: Option<OperationContext>,
        ctx: &CommandContext,
        invocation: &CommandInvocation,
    ) -> rcode_core::CoreResult<CommandOutput>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PresentationTarget { Message, Popup }
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Presentation {
    pub target: PresentationTarget,
    pub template: String,
}
impl Presentation {
    pub fn message(template: impl Into<String>) -> Self;
    pub fn popup(template: impl Into<String>) -> Self;
    pub fn push_literal(&mut self, text: &str);
    pub fn plain_text(&self) -> String;
}
impl CommandOutput {
    pub fn presented(presentation: Presentation, is_error: bool) -> Self;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
// Resolve async input sources for the effective selected caller only (PROTO-API-08).
// Startup and restoration use synchronous checkpoint metadata; refinements may never
// authorize persistence when required metadata for a matching caller is unavailable.
// A preview invalidates its old slot before execution. Only its handler may set a
// replacement and only the owning Confirm may consume it, once. Failure never arms it.
pub enum CommandConfirmation { #[default] None, Preview, Confirm }
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandInputSource {
    pub key: &'static str,
    pub candidates: Vec<SegmentedCandidate>,
    pub list_separator: Option<char>,
}
#[derive(Clone, Default)]
pub struct CommandInputs { /* immutable per-command sources and history refinements */ }
impl CommandInputs {
    pub fn sources(&self) -> impl Iterator<Item = &CommandInputSource>;
    pub fn completion_sources(&self, input: &str) -> Vec<SegmentedSource<'_>>;
    pub fn history(&self, input: &str, eligibility: CommandHistory) -> CommandHistory;
}
#[derive(Default)]
pub struct CommandCaller { /* private, non-serializable per-origin continuation storage */ }
impl CommandCaller {
    pub fn insert<T: Send + Sync + 'static>(&mut self, value: T);
    pub fn take<T: Send + Sync + 'static>(&mut self) -> Option<T>;
    pub fn set_confirmation<T: Send + Sync + 'static>(&mut self, value: T);
    pub fn take_confirmation<T: Send + Sync + 'static>(&mut self) -> Option<T>;
    pub fn has_confirmation(&self) -> bool;
    pub fn discard_confirmation(&mut self);
}
pub struct CallerCommandResult {
    pub operation_id: Option<OperationId>,
    pub output: CommandOutput,
}
#[async_trait::async_trait]
pub trait CallerCommand: Send + Sync {
    fn spec(&self) -> &CommandSpec;
    fn checkpoint_sources(&self, scope: &rcode_core::Scope) -> Vec<CommandInputSource> { Vec::new() }
    async fn input_sources(&self, scope: &rcode_core::Scope) -> Vec<CommandInputSource> { self.checkpoint_sources(scope) }
    fn refine_history(&self, input: &str, sources: &[CommandInputSource], eligibility: CommandHistory) -> CommandHistory { eligibility }
    fn confirmation(&self, invocation: &CommandInvocation) -> CommandConfirmation { CommandConfirmation::None }
    async fn execute(&self, scope: &rcode_core::Scope, caller: &mut CommandCaller,
        ctx: &CommandContext, invocation: &CommandInvocation)
        -> rcode_core::CoreResult<CallerCommandResult>;
}
#[derive(Clone)]
pub enum RegisteredCommand {
    Shared(std::sync::Arc<dyn SharedCommand>),
    Caller(std::sync::Arc<dyn CallerCommand>),
}
impl RegisteredCommand { pub fn spec(&self) -> &CommandSpec; }

pub struct CommandRegistry {
    /* thread-safe RwLock storage; Default pre-registers `/help` */
}

impl CommandRegistry {
    pub fn new() -> Self;
    pub fn register(&self, command: std::sync::Arc<dyn SharedCommand>) -> rcode_core::CoreResult<()>;
    pub fn register_caller(&self, command: std::sync::Arc<dyn CallerCommand>) -> rcode_core::CoreResult<()>;
    pub fn get(&self, name_or_alias: &str) -> Option<RegisteredCommand>;
    pub fn snapshot(&self) -> Self;
    pub fn checkpoint_inputs(&self, scope: &rcode_core::Scope) -> CommandInputs;
    pub async fn command_inputs(&self, scope: &rcode_core::Scope, input: &str) -> CommandInputs;
    pub fn confirmation(&self, input: &str) -> CommandConfirmation;
    pub async fn execute_caller(&self, scope: &rcode_core::Scope, caller: &mut CommandCaller,
        ctx: &CommandContext, prepared: PreparedCommand) -> rcode_core::CoreResult<CallerCommandResult>;
    pub fn specs(&self) -> Vec<CommandSpec>;
    pub fn parse(&self, input: &str) -> rcode_core::CoreResult<CommandInvocation>;
    pub fn prepare(&self, input: &str) -> rcode_core::CoreResult<PreparedCommand>;
    pub async fn execute(
        &self,
        scope: &rcode_core::Scope,
        operation: Option<OperationContext>,
        ctx: &CommandContext,
        prepared: PreparedCommand,
    ) -> rcode_core::CoreResult<CommandOutput>;
}

pub fn parse_command(
    input: &str,
    commands: &[CommandSpec],
) -> rcode_core::CoreResult<CommandInvocation>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionSession {
    pub id: SessionId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub directory: Option<std::path::PathBuf>,
    #[serde(default)]
    pub focused: bool,
    #[serde(default)]
    pub busy: bool,
}

pub fn short_session_id(id: &SessionId) -> String;
pub fn completion_id_label(id: &str, title: Option<&str>) -> String;
pub fn session_directory_label(directory: Option<&std::path::Path>) -> String;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandCandidateValue {
    /// Logical decoded value; completion encodes it for the active lexical context.
    pub value: String,
    pub label: String,
    #[serde(default)]
    pub description: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CommandCompletionContext {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sessions: Vec<CompletionSession>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub contextual_candidates: BTreeMap<String, Vec<CommandCandidateValue>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionCandidate {
    /// Full lexical insertion for the returned replacement range, not an unescaped value.
    pub insert_text: String,
    pub label: String,
    pub description: String,
    pub trailing_space: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompletionResult {
    pub candidates: Vec<CompletionCandidate>,
    pub hint: String,
    /// UTF-8 byte offsets, start-inclusive and end-exclusive, into the input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replace_range: Option<(usize, usize)>,
}

pub fn complete_input(
    input: &str,
    cursor: usize,
    commands: &[CommandSpec],
    context: &CommandCompletionContext,
) -> Option<CompletionResult>;

/// Local navigation metadata, not a serialized command descriptor.
pub struct SegmentBoundary {
    pub end: usize,
    pub description: &'static str,
}

/// A display-safe logical leaf with optional intermediate completion stops.
pub struct SegmentedCandidate {
    pub value: String,
    /// Strictly increasing UTF-8 byte offsets after caller-defined separators.
    pub boundaries: Vec<SegmentBoundary>,
    /// Display-only metadata for this supplied safe candidate.
    pub label: String,
    pub description: String,
}

/// Safe, precomputed sets matching the distinct catalog candidate sources declared by command grammar.
pub struct ModelCatalogCompletionCandidates {
    pub providers: Vec<CommandCandidateValue>,
    pub specs: Vec<SegmentedCandidate>,
    pub specs_csv: Vec<SegmentedCandidate>,
}

/// Purely projects a preloaded catalog snapshot; it performs no lookup or provider I/O.
pub fn model_catalog_completion_candidates(
    snapshot: &ModelCatalogSnapshot,
) -> ModelCatalogCompletionCandidates;

pub fn complete_input_with_segments(
    input: &str,
    cursor: usize,
    commands: &[CommandSpec],
    context: &CommandCompletionContext,
    source: &str,
    candidates: &[SegmentedCandidate],
    // Optional delimiter declared by the active grammar for a repeated embedded list.
    list_separator: Option<char>,
) -> Option<CompletionResult>;
```

Input policy (`PROTO-API-08`): command descriptors declare submission echo and history eligibility independently. `None` omits the submission from both histories, `Process` permits only volatile recall, and `Persistent` permits both recall and durable history when available. `CommandInputPolicy::default()` is `Persistent` with `echo = true`; absent command metadata decodes to that default. An alternative inherits its command policy unless it supplies an override. Unannotated descriptors retain their existing JSON shape.

`command_input_policy` is pure and nonexecuting. Use the same raw slash recognition, verb decoding and aliases as `PROTO-API-10`, and the same first successful alternative as strict parsing. Apply its effective policy even if subsequent domain validation or execution fails. For a recognized command with invalid arguments, use the most restrictive history and echo settings across the command and its alternatives; for an ambiguous verb include every matching canonical name or alias. `None` is more restrictive than `Process`, which is more restrictive than `Persistent`; any suppressed echo wins. Ordinary prompts and inputs without a matching descriptor use the default. Resolving policy neither admits an action nor invokes a handler, authorizes input, changes parser diagnostics or returns user text. It does not change the policy-free lexical classifier.

Command descriptor and registration semantics (`PROTO-API-08`): `CommandSpec` is a required, serializable grammar-bearing descriptor; there is no coarse `takes_argument`/`arg_kind` mode and no legacy unparsed-argument execution path. A grammar contains one or more complete alternatives; an empty argument list explicitly describes a no-argument form. Strict parsing selects the first complete match in declaration order subject to the reserved-keyword rule below. Tolerant completion merges compatible candidates from viable alternatives in declaration order, retaining the first candidate for an equivalent insertion in the active range. Within an alternative, optional and repeated arguments consume the longest match that still permits the remaining arguments to match. At a grammar position, an exact `Literal` or `Choice` value is reserved against a generic `Token` in sibling alternatives; selecting that keyword branch and then finding an invalid suffix does not fall back to the generic `Token` branch. `SessionId` is a distinct typed branch and may accept the same text when its complete alternative matches. Each argument has a stable non-empty name, kind, cardinality, and optional completion source. Repeated values appear as repeated `CommandArgument` entries. A free-text remainder decodes shell-like segments into one value while retaining whitespace between words; a raw remainder is the exact embedded-syntax source slice. Either remainder is final in its alternative and appears at most once. Literal and choice values are non-empty and unique by value, independently of descriptions; argument names within an alternative are unique. Completion sources are valid only for token-valued arguments. Registration rejects malformed command/alias names, malformed descriptors, duplicate names/aliases, and any alias colliding with a canonical name. Command and literal matching is case-sensitive. Names and aliases are one ASCII command token: `/` followed by one or more ASCII letters, digits, `_`, or `-`. `specs()` returns canonical descriptors in deterministic name order.

All suggested command parts must explain their purpose. Command names and aliases use `summary`; every literal (including subcommands and confirmation tokens), individual choice and named option requires its own description, including fixed option values. Short and long spellings share one description. Both registration paths reject missing, blank or control-bearing static descriptions and summaries before installing the command. No default or legacy string-only choice decoding is provided. Descriptions are display-only and never affect recognition, ordering, policy, or insertion.

Contextual and segmented sources supply nonblank, safe descriptions for the candidates they expose. Each intermediate stop uses its own navigation description, never an arbitrary descendant's description. Ignore undescribed dynamic suggestions before deduplication. Session titles that are absent or blank use a safe session description. Do not infer descriptions from the input or invent candidates for free text or private values.

Registered caller commands may supply safe segmented sources and narrow history through `CommandInputs`. Keyed sources are scoped to the owning descriptor, not global overrides of unrelated commands. Obtain immutable resources outside the pure completion path, without holding registry locks while invoking callbacks. The checkpoint path uses synchronous verified metadata only, never loads dynamic services or writes. Empty or failed source lookup can only narrow eligibility, never make unverified fields durable. Resolve history through the matching command including malformed invocations, enforcing the most restrictive policy; never widen eligibility. Generic interaction callbacks cannot be a prerequisite for unrelated commands.

Confirmation classification is pure and invocation-specific. Only valid registered caller invocations can be previews or confirmations. The current `CommandCaller` holds one private, typed pending confirmation, distinct from its general typed state. The trusted frontend must associate the pending capability with the originating command, caller and exact armed preview generation. Arm only after successful rendering or delivery, bind at input ingress, and consume at most once. Never allow another command to claim a preview, restore an older preview, serialize the private state or accept a client-supplied generation. Failed delivery, cancellation, supersession and disconnect cannot leave a usable confirmation. No command-specific parser, fallback registry or command-name test belongs in Protocol or frontend interaction plumbing.

**Named options**: An alternative may declare optional long `--name` and one-character short `-n` spellings for a flag or a single required separate token value. Canonical names, long spellings, and short aliases are unique within the alternative and do not collide with its positional names. Reject remainder kinds for option values. Only raw, unquoted and unescaped option prefixes are recognized. A standalone `--` ends option recognition and is not a positional word. Numeric negative tokens remain positional unless consumed as values. Unknown options, grouped/attached spellings, missing values and duplicate non-repeatable names (including mixed aliases) reject the alternative. A quoted or escaped option-like word is ordinary data. An explicit terminator allows leading-hyphen text. Alternatives with no options retain their previous behavior.

Parse option occurrences in source order into `CommandInvocation.options`; do not consume any positional slots. Each occurrence uses the canonical name, original byte spans and the count of preceding positional lexical words, excluding the command, options, values and terminator. A free-text argument decodes only remaining positional words, preserves the original gap for source-adjacent words, and joins over removed options with one space. Its span is a bounding span. Once a `RawRemainder` payload starts, no further option or lexer processing applies; preserve the exact raw bytes including apparent options and incomplete quotes. Input policy, strict parsing and completion agree on these rules.

`CommandRegistry::default()` (and `new()`) pre-registers only `/help`, whose grammar explicitly accepts no arguments and whose output is based only on the registry's own `specs()`. `parse_command` and `CommandRegistry::parse` perform strict parsing; `CommandRegistry::prepare` resolves the canonical handler, stores the parsed invocation, and calls the ordinary handler’s required pure `kind(&invocation)` or records `Caller` before any operation admission or ID allocation. Each handler classifies from the full parsed form, never a command-name whitelist. `CommandRegistry::execute` consumes only ordinary prepared values: an independent `Query` receives `None`, a nested `Query` receives `Some(nested())`, and an `Action` receives `Some(root or nested OperationContext)`. It rejects a `Query` with a root completion permit and an `Action` without an operation; it does not create or consume permits. Unknown names, unmatched forms, excess arguments, incomplete quotes/escapes, malformed one-line commands, and parse/kind errors fail before admission. Diagnostics are value-free and exclude original input, argument values, offending tokens, and candidates.
Slash-command recognition (`PROTO-API-08`): `parse_command`, `CommandRegistry::parse`, and `CommandRegistry::prepare` apply the unchanged strict raw-source rule: after leading Unicode whitespace, input must begin with an unquoted and unescaped literal `/`. A slash decoded from quoted or escaped text does not start a command. Strict preparation rejects input without the marker, and tolerant `complete_input` returns `None`; ordinary prompt text is never resolved as a command. Once the marker is present, existing shell-like tokenization and argument grammar apply unchanged. `CommandRegistry::execute` consumes only the already-prepared invocation and does not parse raw text.

The shared lexer treats Unicode whitespace outside quotes as separators; concatenated unquoted, single-quoted, and double-quoted segments form one token. Single-quoted contents are literal. An unquoted backslash escapes the next character. Within double quotes, `\"` and `\\` decode to the escaped character; a backslash before any other character is retained literally with that character. Empty quoted segments form an empty token. Strict parsing rejects an unfinished quote or trailing escape. The parser accepts one command line only. It does not perform shell execution, interpolation, expansion, operators, comments, or wildcard matching. `RawRemainder` is opaque to this lexer after its separator; its owning command validates its embedded syntax. Domain validation and authorization remain with the command owner: completion candidates are suggestions, not an allowlist or permission to execute.

`complete_input` is pure and zero-I/O. It uses the same command resolution, lexer, grammar alternatives, cardinalities, and literal matching as strict parsing, but tolerates an unfinished token/quote/escape solely to identify the argument slot and offer candidates. Tolerant completion never makes an input executable that strict parsing rejects. It matches `Literal`/`Choice` values and explicit `candidate_source` values; `Sessions` reads `CommandCompletionContext::sessions`, while `Context { key }` reads only the corresponding `contextual_candidates` entry. It does not infer candidates from `CommandContext::extra` or hidden application state. Candidate providers supply only display-safe values, labels, and descriptions.

Named-option completion recognizes the same tolerant positions and limits: unused declared name spellings, or value candidates only from the declared value kind/source. It is pure and zero-I/O. Replacement covers the correct complete token, including its suffix, respects byte and UTF-8 boundaries, and validates that an insertion occupies the intended option rather than a positional slot. Do not offer candidates in an opaque raw tail or options after the terminator.

Session candidates preserve input ordering, match full ID prefixes and title prefixes case-insensitively, and insert the complete escaped ID. Display can show a shortened ID and the recorded directory (middle elision for long names). Pure shared session label helpers are used for popup rows and completion text; display names are inert and never used for path or session lookup.

Completion ID display standard (`PROTO-API-08`): session and child candidates share `completion_id_label`. Start with the terminal-safe ID, middle-elided to at most 16 characters using the same rule as `short_session_id`. Append a nonblank display title as ` (title)` when available. Separate further context from this label with ` — `. Never append collision ordinals or collapse distinct candidates with identical display text. Matching, identity and insertion use the original data; insert the full escaped ID. Plain discovery lists retain full IDs for copying.

`complete_input_with_segments` is a pure, opt-in variant of `complete_input`. It uses supplied safe leaves only when the active grammar selects the matching `Context { key }` source; all segment boundaries are caller-defined UTF-8 byte offsets within decoded leaves. The generic engine does not know model syntax, commands, argument names, or domain separators. When `list_separator` is set by the caller from the active grammar, completion replaces only the list item containing the cursor and preserves every neighboring item and separator. Invalid leaves are ignored rather than cutting a character or guessing boundaries; the ordinary grammar-derived spacing rule still applies only to complete argument slots.

Cursor and `replace_range` values are UTF-8 byte offsets. An out-of-range cursor clamps to input length; an offset within a code point moves backward to its start. Ordinary completion replaces the complete current command/argument token, including quote and escape syntax and any suffix after the cursor; list-aware segmented completion replaces only the current embedded item while preserving all other source bytes. `CompletionCandidate::insert_text` is a full lexical encoding of the candidate's logical value for that slot, not raw candidate text. Replacing the selected range and strictly reparsing must yield the same decoded logical value and argument slot, including the enclosing CSV list; `trailing_space` is appended outside the encoded token only for a complete grammar slot. Completion labels, descriptions, hints, and parser errors MUST NOT echo input text.

The schema supports fixed literals/choices, optional and repeated positions, session-ID suggestions, caller-supplied contextual candidates, decoded free-text remainder, and opaque raw remainder without a command-specific completer or a new service. Existing root `Services` ownership of `CommandRegistry`, daemon `command.list`/`command.complete`/`command.execute`, and their existing request/output DTOs remain the integration path; no Core/bus API or command RPC is added. This API handles registered slash-command input only; ordinary prompts, independent `execute_command` argv, and daemon non-command RPCs are unchanged. Protocol specifies these reusable forms, not built-in command syntax: runtime forms and safety semantics are owned by `AGT-API-09`, `AGT-ACC-17`, and `AGT-ACC-26`; `/reload` by `CFG-API-01` and `CFG-ACC-17`; and frontend-local forms by `CLI-API-03`, `CLI-API-06`, `CLI-API-08`, and `CLI-ACC-13`.

Protocol owns the pure `model_catalog_completion_candidates` projection over a preloaded root `ProviderRegistry` snapshot. The command grammar declares three distinct `Context` keys: `model.providers` returns enabled-provider candidates; `model.specs` and `model.specs.csv` provide segmented complete `provider/model:level` targets, with a comma separator only for the latter. Offer `auto`, `default` and all distinct explicitly advertised `thinking_levels`, including custom tokens. When no usable levels remain (including an empty array), instead offer both aliases and all seven built-in levels, marking the latter as support unknown in candidate descriptions. Never invent corresponding catalog capabilities; derive labels and descriptions only from safe catalog fields. The shared engine selects by descriptor source. TUI and daemon use this projection directly, without per-key provider requests, changed daemon completion schemas, command-name branches, or model-ID inference. Catalog entries remain suggestions, never a parsing or inference allowlist. Existing `/config` completion behavior and grammar are unchanged.

A shared, pure `complete_input_with_sources` entry point accepts flat contextual candidates and multiple borrowed segmented sources (source key, leaves, optional list separator) in the same grammar traversal. It chooses by the active descriptor argument, not the command spelling. Existing single-source completion delegates to the same logic. `ProviderModelCatalog` exposes a common safe status projection, and `ModelCatalogSnapshot` supplies the aggregate refresh status and count-only summary for action owners; neither publishes events.

Caller-bound commands (`PROTO-API-08`): both registration paths share validation, deterministic listing and collision rules. A `CallerCommand` prepares as `CommandKind::Caller`. Only `execute_caller` accepts that route; it consumes the prepared invocation exactly once and borrows an exclusive per-origin `CommandCaller`, never serialized, supplied by a trusted ingress rather than request parameters. Ordinary `execute` and caller-bound execution reject the wrong route without invocation. Caller-bound handlers classify their specific parsed form and let the actual owner admit any mutation. Their optional returned ID is the owner-issued correlation, never new completion authority. A handler uses its own private typed continuation, replacing or taking it once; dropping a caller discards all continuations.

An ingress may take an independent registry `snapshot()`, preserving every registered command and alias and binding `/help` to that snapshot. Listing, completion, help and preparation use the same effective registry. A privately composed fallback uses ordinary registration and preparation and may claim only a vacant name. Daemon registry selection never depends on connection type or origin (`DMN-API-03`).

Presentation (`PROTO-API-08/09`): commands can explicitly return a formatted `message` in the main stream or a `popup` for a long result. `CommandOutput::presented` generates the corresponding plain `content` for unstyled clients. Ordinary output omits `presentation` and retains its previous JSON. Explicitly presented replies are private direct responses, never published to a topic, passed to generic display hooks, inferred from `extra` or reinterpreted as business effects. Independently, extensions may publish `FrontendPresentationEvent` on `frontend.presentation` from the exact live session scope matching the payload. No global audience, replay or automatic subscription; this is lossy UI delivery, not operation evidence. `operation.message` is a separate owner-published safe summary and is never derived from, or duplicated by, command output or presentation.

Command operation classification and propagation (`PROTO-API-08`, `PROTO-API-12`): A trusted frontend calls `CommandRegistry::prepare` after the unchanged raw slash scanner; `prepare` performs strict parsing and, for ordinary shared handlers, calls the parsed handler's required `kind` before admission. The following ordinary ingress rules exclude the separate `Caller` route. Only then does ingress issue one ID and root context for a top-level `Action`, before action admission; a standalone `Query` receives neither an ID nor an operation context. Preview-only and confirmation-prompt forms are `Query`; only the invocation that performs the mutation is `Action`. Nested commands receive `Some(nested())` with the existing ID, source identity, and no new permit, including nested queries. Every direct `SharedCommand::execute` caller likewise classifies the parsed invocation before admission. Outer action handlers retain their root permit and pass only nested contexts to delegated services; only the outer owner publishes the one required `operation.message`. Pre-ingress parse/classification rejection, direct Query, and preview feedback use direct results only and have no operation message. An action rejected at admission returns a correlated error but has no completion or message. A worker rejection after an action has been admitted is a terminal failure owned by that operation and does produce its single failed activity completion and, where the action is message-worthy, its one safe message attempt.

`SharedCommand::feedback()` and `PreparedCommand::feedback()` declare the action presentation route (`CommandFeedback::Direct` by default, `OperationMessage` for owner-published feedback). This declaration never suppresses queries. Caller-bound admitted mutations are owner-published; direct presentation remains for pre-admission results, queries and previews.

The independent `CommandTerminal` capability requests private control delivery for the prepared action, never a second display path. Only shared actions consult the parsed handler capability. Queries and caller-bound requests have no such terminal. No command spelling, receipt, or display route implies the capability.

CLI message draining (`PROTO-API-08`, `PROTO-API-12`): Plain/TUI clients establish their global `operation.message` consumer before admitting an action and drain it while awaiting the direct result. They perform a final drain across the operation's terminal boundary before returning to the next prompt, so an already-enqueued best-effort summary is not stranded until later input. This does not wait for observer delivery or change the independent direct result.



- **`PROTO-API-10` (Tolerant Generic Command-Verb Classification)**: Provides pure, zero-I/O lexical classification of the first slash-command verb for callers that need to classify input before strict command parsing. It is generic lexical machinery and defines no command names, descriptor grammar, handler, or privacy policy.

```rust
// Spec: PROTO-API-10
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandNameClassification {
    /// Fully decoded first token, or the unambiguous decoded prefix when `ambiguous`.
    /// Always includes the raw, literal leading `/`.
    pub decoded_name: String,
    /// UTF-8 byte span for `decoded_name`; excludes an uncertain suffix and arguments.
    pub raw_span: CommandByteSpan,
    /// True only when an unfinished quote or trailing escape obscures the token boundary.
    pub ambiguous: bool,
}

pub fn classify_command_name(input: &str) -> Option<CommandNameClassification>;
```

`classify_command_name` skips leading Unicode whitespace and returns `None` unless the first non-whitespace source character is an unquoted, unescaped literal `/`, matching `PROTO-API-08` slash recognition. It uses the tolerant Protocol lexer but reads only the first token. When that token ends at unquoted Unicode whitespace or at input end with balanced quotes and escapes, it returns the fully decoded token and its exact raw span with `ambiguous = false`. When an unfinished quote or trailing escape occurs before the first token boundary, it returns only the decoded prefix before the first unfinished construct, with a raw span covering only that prefix and `ambiguous = true`; it does not return the obscured suffix or any following argument text. Malformed or incomplete quote/escape text after an unquoted separator does not affect the first-token result. Callers may compare a complete name exactly and may conservatively protect an owner-provided name that an ambiguous prefix could still become, but an ambiguous classification is never an executable parse result. The helper neither validates command-name syntax nor resolves a descriptor, parses arguments, relaxes strict parsing/completion, invokes a handler, nor decides whether input is private.

The lexical examples `/con"fig"` and Rust input literal `"/con\\fig"` decode to `/config` when the first token is complete; `/config" hidden ...` instead returns an ambiguous `/config` prefix whose span ends before the unmatched quote. These examples describe lexical behavior only and do not register or define a command. Quoted or escaped leading slashes still return `None`. The result contains no original input or argument text. Command descriptor semantics remain owned by `CMD-API-01` in `contracts/command/spec.md`; Protocol neither duplicates those descriptors nor depends on `rcode-command-contract`.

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

// Spec: PROTO-API-11
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StatusValueDemand {
    pub session_metadata: bool,
    pub session_activity: bool,
    pub background_busy_count: bool,
    pub primary_model: bool,
    pub config_version: bool,
    pub live_session_count: bool,
    pub turn_metrics_summary: bool,
}

impl StatusValueDemand {
    /// Combines requirements by logical OR in every field.
    pub const fn union(self, other: Self) -> Self;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StatusVariableDeclaration {
    pub key: &'static str,
    pub demand: StatusValueDemand,
}

/// Finite built-in status-display declarations in ascending case-sensitive key order.
pub fn status_variable_declarations() -> &'static [StatusVariableDeclaration];
/// Returns `None` for an unknown key; otherwise returns its declared input demand.
pub fn status_value_demand(key: &str) -> Option<StatusValueDemand>;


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

Generic built-in status variables (`PROTO-API-11`): `status_variable_declarations()` is the finite, deterministic, static declaration table for every built-in key accepted by `project_status_value`, including `busy`; `status_value_demand` is its exact case-sensitive lookup, returning `None` for unknown keys. `StatusValueDemand::union` combines requirements without allocation. The table is the single source for declared key membership and demand, and `project_status_value` returns `None` for every key without a declaration: `session` and `session_created_at_ms` require `session_metadata`; `turn_status` and `session_state` require `session_metadata` and `session_activity`; `busy` requires `session_activity`; `background_busy` requires `background_busy_count`; `model` requires `primary_model`; `config_version` requires `config_version`; `live_session_count` requires `live_session_count`; and every summary-backed display key named below requires `turn_metrics_summary`.

`project_status_value` remains the one typed per-key projection for these declarations. `busy` projects `Some(false)` and `Some(true)` as the inert strings `"false"` and `"true"` respectively, and returns `None` when unavailable. `live_session_count` projects a supplied count as a base-10 string, including `"0"`, and returns `None` when unavailable or without an injected value; it is global and does not require focus. `status_value_needs_summary` is true exactly when the declared demand includes `turn_metrics_summary`; it is false for `busy`, `live_session_count`, and all other demands.

Demand names only typed fact categories, not their source, freshness policy, fetch schedule, disclosure policy, or frontend rendering. Protocol does not hydrate values, call `SessionController`/`MetricsReader`, inspect provider registries, or choose which template a caller selects. Provider-owned `StatusBarItemProvider` items remain separate from this built-in declaration table. The existing per-turn `TurnMetricsView` footer projection and `turn_status_value_needs_metrics` retain their distinct contract.

Template scanning and safe projection (`PROTO-API-09`): `scan_status_template` is the single status-template grammar implementation shared by frontends and yields borrowed literal/placeholder slices without allocating a token vector. It recognizes exactly the existing status style tags `{bold}`, `{italic}`, `{dim}`, `{underline}`, `{rust}`, `{reset}`, `{#RRGGBB}`, and `{bg:#RRGGBB}` (six ASCII hex digits); `{{` and `}}` yield one literal brace each. A complete nonempty braced name that is not a recognized style tag is a placeholder; an unmatched brace or empty `{}` remains literal. The scanner does not apply terminal styling and has no UI dependency.

Formatted frontend presentation uses the same `scan_status_template` style, RGB color, reset and brace-escape grammar as status bars. It has no variable environment: unknown or placeholder expressions remain literal including braces. Keep logical newlines, wrap by display width in the rendering frontend and do not execute terminal controls. `push_literal` first closes any lexical ambiguity by escaping an unmatched opening brace in the preceding template, then escapes both brace characters and encodes unsafe controls as visible text so inserted data cannot become markup, newlines or terminal commands. `plain_text` removes recognized styling only, unescapes braces once, preserves line breaks and neutralizes unsafe controls. No automatic status evaluation or rescanning of data.
`status_value_needs_summary(key)` is true exactly for `last_root_turn_status`, `last_root_turn_completed_at_ms`, `last_root_turn_duration_ms`, `recorded_root_turns`, `recorded_subagent_turns`, `provider_completed_responses`, `tool_successes`, `tool_failures`, `input_tokens`, `output_tokens`, `cache_read_input_tokens`, `cache_write_input_tokens`, `subagent_provider_completed_responses`, `subagent_tool_successes`, `subagent_tool_failures`, `subagent_input_tokens`, `subagent_output_tokens`, `subagent_cache_read_input_tokens`, and `subagent_cache_write_input_tokens`; it is false for `live_session_count` and every other key. Frontends scan only actually selected top/bottom templates with `scan_status_template` and apply this classifier to each `Placeholder`, ignoring literals, escapes, and style tokens; they request a durable summary only if a selected placeholder returns true.

`project_status_value` accepts only typed facts in `StatusDisplayInput`; it never accepts `ScopeId`, `StatusBarRegistry::items()`, arbitrary provider strings, raw config, or raw JSON, and computes only the requested key. For `session`, `session_id: None` is valid no-focus input and returns no label. With a target, it calls `safe_status_title` with the target and other known session IDs; the helper rejects blank titles and titles containing any complete nonempty known ID, and otherwise replaces Unicode control characters with spaces, borrowing unchanged text when possible. The helper has no fallback; only the `session` display key maps its `None` result to the CLI's exact generic label `"session"`. `turn_status` preserves the CLI's ID-free `"turn running"` value when either supplied activity fact is true, is empty when both are known false, and is absent when activity is unknown or there is no focus. `session_state` is `"busy"` when either `busy` or `turn_active` is true, `"idle"` only when target metadata exists and both are known false, and `"unknown"` otherwise, including no focus. Missing values are never fabricated as idle. Values are inserted as inert text and never reparsed as placeholders, braces, or style tags. Existing provider and registry behavior remains unchanged.

The projector recognizes the built-in keys `session`, `turn_status`, `background_busy`, `busy`, `model`, `config_version`, `session_state`, `session_created_at_ms`, `live_session_count`, `last_root_turn_status`, `last_root_turn_completed_at_ms`, `last_root_turn_duration_ms`, `recorded_root_turns`, `recorded_subagent_turns`, `provider_completed_responses`, `tool_successes`, `tool_failures`, `input_tokens`, `output_tokens`, `cache_read_input_tokens`, `cache_write_input_tokens`, `subagent_provider_completed_responses`, `subagent_tool_successes`, `subagent_tool_failures`, `subagent_input_tokens`, `subagent_output_tokens`, `subagent_cache_read_input_tokens`, and `subagent_cache_write_input_tokens`; unknown keys return `None`. `background_busy_count: None` returns `None`, `Some(0)` preserves the existing empty display, and a positive count uses the existing background-busy label. `model` is rendered only from `primary_model`; `session_created_at_ms` comes from `created_at_ms`; global `config_version` and `live_session_count` remain projectable without focus.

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


- **`PROTO-API-12` (Operation Identity, Typed Activity Completion, Global Operation Messages, & Correlated Producer Operations)**: Defines generic correlation, activity-completion, and safe operation-message primitives for trusted frontends and operation-owning services. It does not define command grammar or a CQC editor API, grant authorization, or add a Core capability.

```rust
// Spec: PROTO-API-12
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct OperationId(String);
impl OperationId {
    pub fn as_str(&self) -> &str;
}

/// One process-wide issuer shared through root `Services` by every trusted frontend.
pub struct OperationIdIssuer {
    next: std::sync::atomic::AtomicU64,
}
impl OperationIdIssuer {
    pub fn new() -> Self;
    /// Atomically issues a non-reused process-local ID; exhaustion fails before admission.
    pub fn issue(&self) -> rcode_core::CoreResult<OperationId>;
}

/// The one canonical closed set of operation-message kind identifiers (`PROTO-API-12`).
pub mod operation_message_kinds {
    pub const SESSION_CREATE: &'static str = "session.create";
    pub const SESSION_CLOSE: &'static str = "session.close";
    pub const SESSION_DELETE: &'static str = "session.delete";
    pub const SESSION_MODEL_UPDATE: &'static str = "session.model.update";
    pub const CONFIG_RELOAD: &'static str = "config.reload";
    pub const CONFIG_SET: &'static str = "config.set";
    pub const CONFIG_UNSET: &'static str = "config.unset";
    pub const CONFIG_SAVE: &'static str = "config.save";
    pub const SUBAGENT_FAILED: &'static str = "subagent.failed";
    pub const SUBAGENT_CANCELLED: &'static str = "subagent.cancelled";
    pub const SUBAGENT_MAX_ITERATIONS: &'static str = "subagent.max_iterations";
    pub const MODEL_CATALOG_REFRESH: &'static str = "model.catalog.refresh";
    pub const VAULT_KEY_FILE_FALLBACK: &'static str = "vault.key_file_fallback";
    pub const CONFIG_EXTENSION_CONFLICT: &'static str = "config.extension.conflict";
}

/// Non-serializable typed terminal result, delivered only on the initiating operation's private route.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReloadTerminalStatus {
    Applied,
    Partial,
    Unchanged,
    Failed(SafeReloadFailure),
}

/// Closed safe codes only; never contains error or warning text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SafeReloadFailure {
    Source,
    Validation,
    Rejected,
    ObserverPanicked,
    Cancelled,
    Unavailable,
    Other,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReloadTerminalEvent {
    pub operation_id: OperationId,
    pub status: ReloadTerminalStatus,
    pub version: Option<u64>,
}

/// Non-blocking delivery into the one slot reserved for an explicit CLI reload before admission.
pub trait ReloadTerminalObserver: Send + Sync {
    /// MUST deliver unless that frontend is gone or the route has been sealed.
    fn deliver_reserved(&self, event: ReloadTerminalEvent);
}

struct ReloadTerminalRoute {
    observer: std::sync::Arc<dyn ReloadTerminalObserver>,
    attempted: std::sync::atomic::AtomicBool,
}

/// A non-serializable context; nested contexts retain identity and a private reload route,
/// but cannot complete the outer action.
pub struct OperationContext {
    operation_id: OperationId,
    completion: Option<ActivityCompletionPermit>,
    reload_terminal: Option<std::sync::Arc<ReloadTerminalRoute>>,
}
impl OperationContext {
    /// Constructed once by trusted direct ingress, or by the trusted consumer admitting an
    /// event-driven action with its already-issued ID.
    pub fn new(operation_id: OperationId) -> Self;
    /// Trusted explicit CLI-reload ingress creates a root completion context and captures one
    /// reserved private slot before admission.
    pub fn with_reload_terminal_observer(
        operation_id: OperationId,
        reserved_slot: std::sync::Arc<dyn ReloadTerminalObserver>,
    ) -> Self;
    pub fn operation_id(&self) -> &OperationId;
    /// True only when this context owns the root activity-completion permit.
    pub fn is_completion_owner(&self) -> bool;
    /// Same operation ID and shared private reload slot, with no completion permit.
    pub fn nested(&self) -> Self;
    /// Claims the one-shot private reload slot and delivers non-blockingly when its route is live.
    /// Returns true iff this call claimed the slot, independent of frontend teardown.
    pub fn notify_reload_terminal(
        &self,
        status: ReloadTerminalStatus,
        version: Option<u64>,
    ) -> bool;
    /// Consumes the context; returns a permit only when this was the root owner context.
    pub fn take_completion(self) -> Option<ActivityCompletionPermit>;
}

/// Non-Clone, single-owner authority to construct the outer operation's completion event.
#[must_use]
pub struct ActivityCompletionPermit {
    operation_id: OperationId,
}
impl ActivityCompletionPermit {
    pub fn into_event(
        self,
        kind: String,
        status: ActivityStatus,
        session_id: Option<SessionId>,
    ) -> ActivityCompletedEvent;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivityStatus {
    Succeeded,
    NoOp,
    Partial,
    Failed,
    Cancelled,
}

/// Direct result envelope; wire shape is `{ "operation_id": ..., "outcome": ... }`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OperationResult<T> {
    pub operation_id: OperationId,
    pub outcome: T,
}
#[async_trait::async_trait]
pub trait OperationReloader: Send + Sync {
    async fn reload_operation(
        &self,
        operation: OperationContext,
    ) -> rcode_core::CoreResult<OperationResult<rcode_core::ConfigReloadOutcome>>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionCloseOutcome {
    /// False means the session was not live and no close transition occurred.
    pub closed: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnCancelOutcome {
    /// True means cancellation was accepted for a matching active turn; it is not terminality.
    pub accepted: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionDeleteStatus {
    Deleted,
    NotFound,
    ClosedButNotDeleted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionDeleteOutcome {
    pub session_id: SessionId,
    pub status: SessionDeleteStatus,
    pub was_live: bool,
}
```

Operation-message construction preserves the existing status and trusted `OperationSource` attribution. `OperationMessage::background` and `ActivityCompletionPermit::into_message_and_event` take the required `kind: &'static str` immediately before `content`; the latter retains the permit's operation identity and returns the corresponding activity event and one message.

`OperationId` is an opaque, non-credential correlation value issued by the one process-wide `OperationIdIssuer` in root `Services`, shared by every trusted frontend and concurrent connection. IDs are non-reused, not derived from JSON-RPC, session, turn, or event-envelope IDs, and are issued only for actions after command parsing/classification and before action admission/execution; rejected parse/classification has no action ID. A standalone query has no operation ID or context; a nested query inherits the outer ID through `nested()` without a completion permit. Each admitted outer action has exactly one issuer ID; nested actions never mint another. First-session-prompt creation and the ensuing turn submission are separate outer actions with distinct IDs.

`OperationContext::new` creates the one root context, including its non-clone completion permit. For direct actions, trusted ingress passes that root context and its trusted `source_id` to exactly one owner; event-driven submission consumers create the sole root from the already-issued frontend ID and source identity after admission. `CommandKind::Action` handlers retain the root permit and source identity and pass only `nested()` contexts to delegated services; the registry and Agent wrappers never consume or publish on their behalf. The `/reload` handler transfers its root context to `OperationReloader`, which consumes the permit only when it is root. Standalone command queries receive no context; nested queries receive `nested()` and never a completion permit. Parse/classification rejection has no ID or completion; rejected action admission has a correlated error but no completion. The actual root owner consumes the permit and makes one `topics::ACTIVITY_COMPLETED` publication attempt for every admitted action terminal outcome, including no-op, failure, and cancellation. For the message-worthy actions specified below, that same outer owner makes one `topics::OPERATION_MESSAGE` publication attempt from the trusted source identity before returning the terminal direct result; neither nested delegates nor result/event consumers make another attempt. Both are independent best-effort `Broadcast` attempts and do not wait for listeners. The activity event uses the actual owner's scope; the operation message uses the root/global scope and contains no session-routing key. A failed message attempt does not rewrite the typed result; required `Reliable` lifecycle publications follow the ordered rules below.

`ActivityCompletedEvent` is the internal value-free terminal indication containing `operation_id`, a source-defined stable safe `kind` code, `ActivityStatus`, and an optional internal `session_id` routing key. `kind` MUST NOT contain a slash-command name/grammar, user input, or other user-controlled text. The `session_id` field is skipped by serialization and never appears in a wire payload. The event envelope uses the actual action owner's scope and lineage; it is not rebased merely to force global or session delivery. `session_id: Some(...)` marks a session-targeted action, and `None` is reserved for genuinely sessionless actions. A missing live session scope does not turn a session-targeted action into a global action. Activity supplements actual lifecycle/state events and never establishes or implies state by itself.

The typed `OperationSource` on contexts, caller state and submitted turns is trusted ingress metadata; nested operations and children preserve it. `OperationMessage.source` projects to exactly one neutral identifier (`source_id`). Actual watcher, signal and internal reloads without operation context use the same publisher with no operation ID. A failed, cancelled or exhausted child gets one summary from its execution owner; `ToolCallCompletedEvent` carries internal `ToolFeedback` (`Standard` or `Delegated`) so delegated diagnostics do not also present the model body. Neither this marker nor the internal turn source changes existing wire payloads.

Message-worthy operations (`PROTO-API-12`, `CTR-EVT-03`) are admitted session create, close, delete, or model-mutation actions and admitted configuration reloads; each has exactly one `operation.message` attempt by its actual outer action owner, independent of the separate activity completion and actual lifecycle/config events. A caller-bound ConfigEditor action emits one per admitted mutation, including no-ops and failures; reads, previews, confirmation prompts, `NoEntries`, and other non-actions use only their private direct result. The same rule applies to CLI fallback paths. Summaries report only safe target/result facts and relevant counts, versions, or status; admitted no-op/partial/failure outcomes use safe status rather than raw diagnostics. Direct queries, previews, pre-admission errors, and parse/classification rejection never publish a message. A message is not evidence of state; consumers rely on the authoritative state/event or direct result as before.

`OperationMessage.kind` is required and uses this one canonical set of case-sensitive stable built-in IDs. `operation_message_kinds` exports the corresponding constants; producers MUST NOT substitute command text or invent an ID from user input:

| Constant | `kind` | Producer/owner |
| :--- | :--- | :--- |
| `SESSION_CREATE` | `session.create` | Session action owner (controller, command or fallback) |
| `SESSION_CLOSE` | `session.close` | Session action owner (controller, command or fallback) |
| `SESSION_DELETE` | `session.delete` | Session action owner (controller, command or fallback) |
| `SESSION_MODEL_UPDATE` | `session.model.update` | Session action owner (controller, command or fallback) |
| `CONFIG_RELOAD` | `config.reload` | `OperationReloader` outer owner |
| `CONFIG_SET` | `config.set` | `ConfigEditor`/Loader outer owner |
| `CONFIG_UNSET` | `config.unset` | `ConfigEditor`/Loader outer owner |
| `CONFIG_SAVE` | `config.save` | `ConfigEditor`/Loader outer owner |
| `SUBAGENT_FAILED` | `subagent.failed` | `agent_runtime` execution owner |
| `SUBAGENT_CANCELLED` | `subagent.cancelled` | `agent_runtime` execution owner |
| `SUBAGENT_MAX_ITERATIONS` | `subagent.max_iterations` | `agent_runtime` execution owner |
| `MODEL_CATALOG_REFRESH` | `model.catalog.refresh` | Actual outer refresh-action owner; `llm_providers` for autonomous loads |
| `VAULT_KEY_FILE_FALLBACK` | `vault.key_file_fallback` | Vault extension (`VEX-API-03`) |
| `CONFIG_EXTENSION_CONFLICT` | `config.extension.conflict` | Loader (`CFG-API-10`); one background warning listing only admitted public conflict paths, never values |

An autonomous catalog-load summary uses `kind = operation_message_kinds::MODEL_CATALOG_REFRESH`, `source_id = "internal"`, and no `operation_id`, once per provider load; an admitted explicit refresh uses the same kind, the caller's trusted source, and one aggregate summary for the action. A successful per-provider snapshot is committed and its `models.updated` attempt precedes that summary. Failed, cancelled, stale, or superseded discovery never emits `models.updated`; summary content MUST remain safe and must not echo untrusted provider/model text.

First use of local key-file custody is a best-effort global background warning (`VAULT_KEY_FILE_FALLBACK`, `source_id = "internal"`, no `operation_id`, `ActivityStatus::Partial`). Explicitly warn that obtaining both files defeats protection. Do not expose paths, credentials or backend errors. No user operation is implied.

For all `operation.message` producers, a safe target is a generic target description unless its public label is known to be owner-generated. Neither successful lookup nor sanitizing, truncating or recognizing the shape of a caller-assigned ID establishes that provenance. This restriction applies to summaries, not the structured identifiers of private results or lifecycle events.

Every actual public lifecycle event carries `operation_id: Option<OperationId>` when causally tied to an admitted operation; unrelated/background events use `None`. The producer runs all mutable payload hooks first, then stamps the trusted operation ID as the final payload mutation immediately before publication; hooks cannot forge, clear, or replace it. `session.created`, `session.closed`, `session.deleted`, `session.metadata_updated`, `session.turn.submitted`, `session.turn.started`, `session.turn.completed`, `agent.subagent.spawned`, and `agent.subagent.completed` otherwise retain existing payload fields, scopes, envelope IDs, and ownership. Nested events carry the same outer ID when causally part of that operation. Core-owned config events remain unchanged and report actual facts. Activity uses the actual action-owner scope; session-targeted completions are routed only to explicitly subscribed clients for that exact session, while safe global subscriptions receive only genuinely sessionless completions. `operation.message` is separately root/global and contains no session ID; it does not replace or duplicate any lifecycle fact. Explicit subscriptions, live-scope authorization, trusted provenance, no-replay cutoffs, and best-effort client forwarding remain independent. For lifecycle events, a root-lineage event is never routed to a session stream by payload `session_id` alone; activity's private session-routing key follows the distinct rules above.
Connection-level event delivery remains explicitly controlled: only an explicit `events.subscribe` or `events.unsubscribe` for an eligible live session or safe global scope changes that connection's event stream. Session creation, turn submission, an operation ID/issuer, source identity, and creator status never implicitly enroll or route a connection; status GET/watch is a separate control plane. The daemon requires an explicit global selector for `operation.message`; its subscription acknowledgement returns the subscribing connection's own trusted `source_id`, which clients may compare locally. Subscription-control queries return direct replies only and publish no activity or event-bus control notifications. Wire notifications go only to currently subscribed clients, best-effort without replay or a creator exception. This does not alter the in-process `Reliable`/`Broadcast` EventBus modes or define daemon wire DTOs/barriers.

Direct business-action results use `OperationResult<T>` with the same `operation_id` as producer events; they are independently awaitable without daemon observer/client delivery or event receipts. They are not independent of required in-process `Reliable` publication: the owner completes required event publications in their established order before returning the terminal result, and publication errors retain the publisher's actual outcome. The separate `activity.completed` and `operation.message` `Broadcast` attempts never substitute for the result and their delivery failure does not rewrite it. Correlated JSON-RPC errors carry the ID in `error.data`; Core error text is not activity or message content. `CommandOutput` remains inert; a TUI/Plain frontend may display direct command text or safely rendered error text, but MUST NOT derive, duplicate, or suppress operation messages, notifications, focus, refresh, history, or state from content, `is_error`, `extra` (including successful informational `deleted_session_id`), result success/error, or publication IDs.

`SessionController` direct action methods (`create_session`, `attach_session`, `close_session`, `update_session_metadata`, `patch_session_model`, `cancel_turn`, `delete_session_confirmed`, and `submit_turn_and_wait`) accept one `OperationContext` and return `CoreResult<OperationResult<...>>`. Root calls make the controller the activity and message owner for session create/close/delete/model-mutation actions; calls nested inside a shared command publish actual lifecycle facts with the same ID and leave both activity and message publication to the outer permit holder. Each message-worthy action produces at most one summary from its actual safe outcome; a consumer of `session.created`, `session.closed`, `session.deleted`, or `session.metadata_updated` never emits a second notice. Model edits from CLI and RPC use the same owner-serialized `patch_session_model` path and the store's one-lease atomic patch; Agent/runtime callers use the same per-live-incarnation serialization and MUST NOT hold an external same-ID `SessionLease`. `delete_session_confirmed` remains separate from live-only close, consumes the store's under-lease `StoreDeleteOutcome` without a prior listing, and emits `session.deleted` only for `Deleted`. It returns `Deleted` for actual deletion, `NotFound` for absence without a preceding live close, and `ClosedButNotDeleted` when a live close occurred but deletion was absent or failed; that latter case is `Partial` and preserves only the actual `session.closed` event. A deletion error with no preceding live close remains a direct error. Internal fallback storage follows the same contract.

`SessionController::submit_turn_and_wait` is the direct terminal-turn entry: direct ingress supplies a root `OperationContext`, while a nested caller supplies `nested()`. It submits one input through the same admission/work path as event-driven `SESSION_TURN_SUBMITTED` and returns `OperationResult<TurnCompletedEvent>` from the actual accepted job. It MUST NOT execute the same input both directly and through a submission event. The result does not wait for `SESSION_TURN_COMPLETED` observation, but is returned only after the owner's required in-process `Reliable` lifecycle publications complete in order. Every accepted job settles exactly once, including a queued job cancelled by session close; that job returns a typed `Cancelled` terminal event with its original turn operation ID and still publishes its ordered reliable completion. Rejection before admission is a correlated direct error without activity completion. If an admitted event-driven `turn.submit` is rejected by the worker, the correlated error is returned and its action owner emits exactly one failed activity completion, but no fabricated `session.turn.completed` event. A worker rejection does not count as an accepted job. A first-prompt flow uses one operation ID for session creation and a distinct issuer ID for the subsequent turn submission. `cancel_turn` returns admission-only `TurnCancelOutcome { accepted }`; acceptance does not assert that the original turn has ended or that side effects were rolled back.

`OperationReloader` is the Protocol-owned object-safe async root service trait `#[async_trait::async_trait] pub trait OperationReloader: Send + Sync { async fn reload_operation(&self, operation: OperationContext) -> rcode_core::CoreResult<OperationResult<rcode_core::ConfigReloadOutcome>>; }`, using Protocol's existing `async_trait` dependency. The ConfigLoader extension registers its implementation as `Arc<dyn OperationReloader>` in root `Services`, separately from Core's `Arc<dyn rcode_core::ConfigReloader>`; it adapts `ConfigReloader::reload_now` without changing that Core API or Core event fields. When passed a root permit, Loader owns activity completion and the single configuration-reload `operation.message` attempt; when passed a nested context, it leaves both to the outer owner. On every admitted explicit CLI reload terminal path Loader also attempts the private recovery signal as specified below. This covers `Applied`, `Partial`, `Unchanged`, rejection/source failure, and committed observer-panic failure; the safe public summary excludes raw errors/warnings, paths, and values. `Unchanged` may still publish the actual `config.restart_required` fact when the final pending path is cleared. Direct results do not await observers. Core `config.*` topics retain their existing `Broadcast` mode and order; they are not upgraded to `Reliable` or treated as a delivery barrier. Neither event observation nor private status is a substitute for actual state. Protocol imports no `ConfigContract`, daemon, or frontend transport types; config-editor private events remain owned by CQC.

`OperationContext` is the trusted, non-serializable handoff for explicit CLI reload's private typed recovery route. Trusted CLI ingress reserves exactly one delivery slot for the initiating frontend and captures it with `with_reload_terminal_observer` before action admission; `nested()` shares the same `Arc`-backed slot while carrying no outer completion permit. `ReloadTerminalObserver::deliver_reserved` is synchronous and non-blocking: it MUST deliver to the reserved slot unless the frontend is gone or the route is sealed, and the slot cannot be dropped as full while that route remains present. `notify_reload_terminal` constructs the event using the context's operation ID and atomically claims the slot before one delivery; it returns false only when no slot exists or a nested caller already claimed it. The private, non-serializable `ReloadTerminalEvent { operation_id, status, version }` carries only `ReloadTerminalStatus::{Applied, Partial, Unchanged, Failed(SafeReloadFailure)}` and an optional version; `SafeReloadFailure` is a closed safe-code enum, never raw errors/warnings, config values/paths, generic UI data, or `CommandOutput`. The signal has no public `EventBus` topic, broadcast, or replay. Its sole purpose is CLI recovery after the terminal reload path; it is not rendered as a user-visible message, and its version is not proof of commit. Explicit CLI history recovery runs exactly once after its matching terminal signal for every admitted outcome, including `Unchanged`; no RPC return value or command output substitutes. No remote config editor or Protocol-owned editor event is introduced.
The public safe reload summary is the outer owner's single `operation.message` attempt, separate from the private recovery route, direct operation result, and actual Core `config.*` facts. No second status/notification is derived from the private signal, command output, direct result, or config events. The private signal remains value-free and carries no raw diagnostics.
The shared caller-bound `/config` handler (`CCM-API-01..03`) dispatches parsed invocations to `ConfigEditor` (`CQC-API-03`) on a private CLI or daemon connection. Loader takes its quiesce/serialization guard before planning; holding the guard or tracking overlay state is not itself action admission. Reads, warning-only `ConfirmationRequired` save previews, and `NoEntries` issue no operation ID and publish no activity or operation message; a preview may retain its exact one-shot plan but does no mutation, candidate submission, or write. For an admitted mutation (`set`, `unset`, warning-free immediate `save`, or confirmed `save`), Loader issues one ID from the shared root `OperationIdIssuer` after classification and before mutation admission and retains the root completion permit as sole owner. It emits exactly one value-free `activity.completed` for every admitted terminal outcome, including no-op, failure, panic, and cancellation; errors before admission emit none. It makes exactly one safe global `operation.message` attempt for each admitted action, regardless of result; nested/editor/result/event wrappers do not make another. Confirmation gets a fresh ID and consumes the prior one-shot exact plan without replanning; a conflict after admission is a failed action. The direct command response includes the same owner ID only for admitted actions and remains the direct private response. Neither its text nor the continuation is published or supplied to another connection. Activity and message contain no configuration data, paths, warnings, or raw errors; the frontend issues no ID and synthesizes no completion or notice.

### Invariants

- **`PROTO-INV-01` (Pure Contract Layer)**: `rcode-protocol` contains only DTOs, typed key/topic/hook constants, pure validation/narrowing helpers (`WorkspacePolicy::narrow`, `ToolDefinition::validate`, `ToolDefinition::normalize_arguments`), and thin thread-safe registries/traits with zero I/O, external schema retrieval, or async runtime spawning.
- **`PROTO-INV-02` (Monotonic Permission Narrowing)**: `WorkspacePolicy::narrow` MUST stay purely lexical with zero filesystem I/O, reject any child `workspace_root` outside parent `workspace_root`, take `min()` of `default_timeout_ms` and `max_output_bytes`, and compute the intersection of `allowed_commands`. The returned `ancestor_roots` MUST be derived solely from the parent as the parent's existing chain followed by the parent's own root (lexically normalized; an empty or `.` root is appended as explicit `.`, never dropped), yielding a root-first chain containing every strict ancestor. `requested.ancestor_roots` MUST be ignored and never trusted: ancestry is seeded only on the root policy or derived through `narrow` by the sanctioned writers of `CTR-API-03` (`rcode-tool-runtime` seeds the root policy, `rcode-agent-runtime` derives nested policies), and no caller may inject, shorten, or widen a chain. `WorkspacePolicy` serializes `ancestor_roots` as a required JSON array; no serde default or other empty-substitution may silently erase missing ancestry.
- **`PROTO-INV-03` (Tool Name Reservation, Visibility, & Definition Validity)**: A `ToolRegistry` name is either unreserved or owned by exactly one registry-lifetime `ToolReservation`; at most one callable `Tool` may be registered per name. A reservation is not a registration: reservation-only names are absent from `get`, `get_with_definition`, `list`, and `definitions`. Only visible callable registrations with valid current definitions whose names match their registered names are resolvable/listed/disclosed. `register` and `register_reserved` sample one definition, validate it outside registry locks, and reject invalid definitions without changing registration or reservation state. `get`, `get_with_definition`, `list`, and `definitions` recheck the current dynamic definition before disclosing a tool handle, current name, or schema; each operation samples a candidate's definition once, validates and uses that exact sample, and invokes neither `Tool::definition` nor schema validation while holding a registry lock. Invalid or name-mismatched dynamic definitions are omitted from `get`/`get_with_definition`/`list`/`definitions`; `is_registered` continues to report callable registration regardless of current validity or visibility. The executor resolves through `get_with_definition` and uses that exact definition snapshot for argument normalization and execution admission, without rereading `Tool::definition`; a failing definition/argument check produces no tool execution and is surfaced as the normal value-free tool error. A single-name visibility change is atomic for that name; `set_visibility_batch` validates every entry (registry ownership, existing callable registration, unique names) before committing any update, and a successful batch is one atomic visibility transition, so concurrent `get`/`list`/`definitions` never observe a partially applied group. `list` and `definitions` each derive registry membership and visibility from one read snapshot before dynamic definition validation outside the lock. Visibility changes affect only future lookups, never `Arc<dyn Tool>` handles already returned or tool executions already in flight. Duplicate reservations/registrations/names, foreign or mismatched reservations, invalid registration definitions, and reservation-only visibility changes are rejected instead of overwriting. Reservations and visibility stay fully generic: no official tool name, built-in enable flag, or extension-specific policy may be encoded in `rcode-protocol` (`PROTO-EXC-05`).
- **`PROTO-INV-04` (Session Lease Scope, Propagation, & Writer Hygiene)**: A `SessionStore` backend that is shared by more than one process (for example the shared JSONL namespace) implements `lease_session` as a per-`SessionId` exclusive lease with these properties: (a) at most one lease per session is held across all cooperating processes, and distinct session IDs never block each other; (b) a turn acquires exactly one lease before its first store access and propagates that same handle explicitly to every nested agent/subagent operation, including forks (typed scope state may carry the handle, but never a boolean "already leased" marker); it never re-acquires, never retains a lease while idle, and never relies on a process-global or thread-local reentry bypass; (c) a second acquisition for a held session — same process or another — waits cancellation-safely without blocking the async executor, and dropping the acquisition future leaves no detached blocking waiter and releases nothing it does not own; (d) cached writers are lease-scoped: no writer state outlives a lease or is reused after a lease gap, `release` flushes and discards cached writer state and surfaces cleanup errors, while dropping the last handle releases the underlying lease without an asynchronous flush or error reporting, and any later acquisition MUST discard rather than reuse a writer left from a previous lease; (e) `create_session`, `delete_session`, and `load_session` serialize with turns on the same session through the same lease; (f) `list_sessions` is the only passive lease-free metadata read, while `load_session` is a standalone leased read that waits; the passive listing is non-atomic, so an entry deleted by another cooperating process before its metadata is read is skipped rather than failing the listing, while any non-`NotFound` failure (permission, malformed metadata, corruption, or any other I/O error) is propagated as the listing error and never swallowed, and an absent backend namespace root still yields an empty successful listing rather than an error; (g) checkpoint verification of shared session state happens under the same lease at restore preflight and fails closed when the state observed there changed after the checkpoint; the lease is held only for that preflight and released before the remaining restore preparation and apply, so later shared-writer drift is accepted and is never overwritten by restore. `SessionLease` is an opaque declaration: no file handle, OS-lock type, filesystem path, or blocking-wait primitive crosses `rcode-protocol` (`PROTO-INV-01`, `PROTO-EXC-01`).

## What It MUST NOT Do

- **`PROTO-EXC-01`**: MUST NOT perform any I/O, network, or filesystem access.
- **`PROTO-EXC-02`**: MUST NOT spawn async tasks or contain agent loop / orchestration business logic.
- **`PROTO-EXC-03`**: MUST NOT implement `rcode_core::Extension` (`CORE-API-01`).
- **`PROTO-EXC-04`**: MUST NOT depend directly on `tokio`, HTTP, TLS, UI, or any crate under `extensions/`, `user_extensions/`, `presets/`, or `build_support/`.
- **`PROTO-EXC-05`**: MUST NOT encode official extension identities, built-in tool names, built-in enable flags, or `rcode-tool-runtime` configuration semantics in `ToolRegistry` or any `PROTO-API-04` type.

- **`PROTO-EXC-06`**: MUST NOT hardcode extension-owned or frontend-owned business command names, aliases, argument grammars, or candidate values in `rcode-protocol` or pre-register them in `CommandRegistry`; only `/help` (with an explicit no-argument grammar and output derived solely from `CommandRegistry::specs()`) may be pre-registered. The command grammar types are generic protocol machinery, not a registry of built-in business commands.
- **`PROTO-EXC-07`**: MUST NOT expose arbitrary raw child-agent histories or copy child bodies/metrics into root conversation messages. `SessionReplay` contains only ordinary root history and validated registered child final-reply content. Explicit private inspection uses the separate scoped display projection in `PROTO-API-06`, including inherited conversation content.
## Dependencies & Configuration

- **Crate Dependencies**:
  - `rcode-core` (for `CoreError`, `CoreResult`, `Scope`, `ScopeId`, `StateKey`, `HookKey`, `EventTopic`)
  - `serde` (with `derive`, `rc`), `serde_json`
  - `jsonschema = { version = "=0.66.0", default-features = false }` (sole new direct dependency; version centralized through `rcode/Cargo.toml` `[workspace.dependencies]`, for offline Draft 2020-12 validation)
  - `async-trait`
  - `futures-core` (zero-runtime `Stream` trait for `LlmEventStream`)
- **Lease and ID generation boundary**: `SessionLease` is an opaque declaration only; implementations own the OS file-lock, async backoff, and writer-cache mechanics. `rcode-protocol` gains no filesystem-locking or `uuid` dependency, and generated-ID conventions (`PROTO-API-01`) bind only the component that mints an identifier.
- **Forbidden Direct Dependencies**: Zero direct dependency on `tokio`, `reqwest`, `rustls`, filesystem crates, UI crates, or any extension/preset crate. (Note: `rcode-core` transitively brings `tokio`, which is permitted by `ARCH-INV-02`.)
- **Configuration**: Zero runtime configuration.

## Acceptance / Verification

- **`PROTO-ACC-01`**: Unit tests verify `Serialize`/`Deserialize` round-trips for all `PROTO-API-01` DTOs and all `PROTO-API-03` serializable event payloads, including a required root-first JSON-array round-trip of `WorkspacePolicy::ancestor_roots` and a deserialization failure when that field is absent (no silent empty default). `ActivityCompletedEvent`'s public serialized fields round-trip; its internal `session_id` is skipped by serde, serialization never emits it, and deserialization defaults it to `None`.
  - `LlmResponseChunkEvent` and `LlmResponseCompletedEvent` serialize `Some(u64)` as a JSON unsigned integer and round-trip it; `None` is omitted from serialization, and legacy JSON without `llm_call_id` deserializes to `None`.
  - Legacy token-usage JSON without measurements remains readable; a missing measurement differs from a reported zero. The legacy counts retain their existing semantics.
  - `ToolCallResult.is_error` round-trips through `DialogMessage::tool_result` as a boolean under `TOOL_RESULT_IS_ERROR_KEY`; legacy tool messages without the key read as success (`false`), and unrelated `extra` values remain intact.
  - Persisted `ThinkingDisplay` round-trips as assistant message metadata without changing answer content or unrelated metadata; older messages without the key remain readable.
  - Supported native dialect tags and opaque payloads round-trip through assistant messages and completed events. Missing, malformed, future, or unknown continuation envelopes do not prevent message reads but never enable replay. A legacy `dyn LlmProvider` has no continuation capability by default.
- **`PROTO-ACC-02`**: `cargo check -p rcode-protocol` succeeds with zero direct dependencies on `tokio`, HTTP/TLS, I/O, or extension crates.
- **`PROTO-ACC-03`**: Unit tests verify all `keys::*`, `topics::*`, and `hooks::*` constant names, delivery modes, and error policies match `contracts.spec.md` (`CTR-API-03`, `CTR-EVT-02`, `CTR-HOOK-02`), including `topics::SESSION_DELETED` as the `Reliable` `session.deleted` topic, `topics::ACTIVITY_COMPLETED` as the `Broadcast` `activity.completed` topic, and `topics::OPERATION_MESSAGE` and `topics::MODELS_UPDATED` as root/global `Broadcast` topics. `OperationMessage` has exactly its public optional `operation_id`, required `kind: &'static str`, `source`, `status`, and safe `content` fields and no session-routing key; its public projection is `{ operation_id?, source_id, kind, status, content }`, and each kind maps to the sole canonical list in `PROTO-API-12`. `ModelCatalogUpdatedEvent` has exactly `provider_id`, `generation`, and `count`, is root/global, and rejects unknown fields. `ActivityCompletedEvent` carries an optional internal session-routing ID that is not serialized; its envelope uses the actual action-owner scope, session-targeted actions are not global, and only genuinely sessionless completions have `session_id: None`. Optional lifecycle `operation_id` fields round-trip and default to absent without changing their existing scopes or payload fields.

- **`PROTO-ACC-04`**: Unit tests verify `ToolRegistry` (including duplicate rejection and allowlist filtering), `ProviderRegistry` root binding and owner semantics, `ArtifactStore`, `AgentMailbox` bounded FIFO overflow/drain (including the `AgentMailbox::new(0)` edge: zero capacity stays bounded, drops every incoming message, and `push` returns `true` for overflow), and `WorkspacePolicy::narrow` monotonic narrowing guarantees, including ordered multi-level ancestor-chain derivation (parent chain followed by the parent's root), isolation from `requested.ancestor_roots`, and explicit `.` preservation when the parent root is empty or `.`.
  - Constructing a registry from each real root binds it to that root's `ConfigStore`; a child cannot replace the root service. Plugin declarations succeed before freeze, fail after freeze, and remain init-only by caller obligation; exact duplicate IDs fail even after disable or capability drop. A successful reservation is initially absent from `get`/`list`, and disabling or dropping its owner never frees it. Foreign IDs and provider-ID mismatches cannot mutate another reservation.
  - Only one configured-provider owner can be claimed during startup. `validate_ids` is read-only, rejects duplicates and collisions with enabled or disabled plugin reservations, and leaves all providers unchanged. `replace_all` repeats the complete checks while holding the write lock; a conflicting batch leaves the old configured set unchanged, and concurrent readers observe only the old or new complete configured set. Configured updates cannot overwrite or remove plugin providers. `get` and sorted `list` include enabled providers only.
  - `ModelCatalogProducer` exposes the specified synchronous snapshot and asynchronous refresh handoff; only `ConfiguredProviderOwner::install_catalog` installs it, the owner retains the strong producer handle, and registry methods delegate without retaining a caller `Scope`. With no producer installed, enabled plugin IDs remain visible as `Unsupported`; disabling or replacing an instance prevents its stale catalog result from being surfaced. Catalog DTOs and `ModelCatalogUpdatedEvent` reject unknown fields.
- **`PROTO-ACC-05`**: Deterministic tests verify `ToolDefinition::validate` and `normalize_arguments`, plus `ToolRegistry` reservation/visibility semantics. Schema cases cover forced Draft 2020-12, valid fragment-only `$ref`/`$dynamicRef`, rejection of non-fragment refs, another `$schema`, and unknown required vocabularies; format stays annotation-only, and no case requires network or filesystem access. Invalid root shape, property/type/required metadata mismatch, duplicate/empty names, malformed schemas, invalid defaults, and unknown keys without explicit permission return value-free errors. Required-before-default is preserved, omitted optional defaults are injected and validated, and supplied values plus injected defaults satisfy recursive object/array, enum, and other schema constraints. `register` and `register_reserved` reject invalid definitions without adding callable tools or changing reservations. Hidden registrations remain absent from `get`/`list`/`definitions` while `is_registered` stays `true`; reservation-only names report `is_reserved == true`/`is_registered == false`; `set_visibility` requires the owning reservation and a callable registration. A dynamic tool that changes its current name or schema is revalidated on each lookup: invalid or name-mismatched versions are absent from `get`/`list`/`definitions`, while valid versions expose the exact current schema. `get_with_definition` returns the exact single validated snapshot used for an invocation; the executor normalizes against it without a second definition read. An `Arc<dyn Tool>` returned before hiding remains usable while future lookups return `None`; `list`/`definitions` order stays deterministic (ascending tool name).
- **`PROTO-ACC-06`**: Deterministic batch-visibility tests verify `set_visibility_batch` validate-all-before-commit: a batch containing one foreign/reservation-only reservation or a duplicate name is rejected and leaves every name's visibility unchanged; a valid multi-name batch switching a set of reserved tools from one visibility map to another applies as one atomic transition. Concurrent reader threads started behind a `std::sync::Barrier` repeatedly call `list`/`definitions`/`get` while the batch commits; every observed `list`/`definitions` result restricted to the batch names is exactly the old visibility map or exactly the new one (never mixed), each single-name `get` observes old or new, and an `Arc<dyn Tool>` obtained before the commit remains usable. Synchronization uses only barriers/oneshot-style gates, with no sleeps.
- **`PROTO-ACC-07`**: Deterministic mock-based tests verify the session lease surface: `dyn SessionStore` and `dyn SessionLease` are object-safe and usable behind `Arc`; `lease_session` returns a handle whose `session_id` equals the acquired ID; `append_message`/`load_messages`/`fork_messages` take no session ID and operate only on that bound session; an explicit `release` is idempotent, and operations after release return the identity-populated `CoreError::External` without writing; cloning the `Arc` does not acquire a second lease; `SessionController::load_session_messages` defaults to returning an empty vector; and `cargo check -p rcode-protocol` still shows no direct `tokio`, filesystem, or `uuid` dependency (`PROTO-ACC-02`).
  - Existing third-party lease and controller implementations can omit the metrics methods and report the feature as unsupported. Journal operations on released built-in leases return the same identity-populated error as history operations.
  - Legacy `SubagentSpec` JSON omits the resume target and still requests a new child. Explicit target IDs round-trip verbatim. Unsupported lease implementations do not invent registered children.
- **`PROTO-ACC-08`**: Deterministic mock-based tests verify passive-listing semantics under concurrent deletion (`PROTO-API-06`, `PROTO-INV-04`): `list_sessions` acquires no lease, so a call completes while another caller holds a session lease, and the listing is non-atomic by contract. When the store reports `NotFound` for an entry enumerated before its metadata is read (simulating another cooperating process deleting that session mid-listing), the listing skips that entry and returns the remaining metadata in ascending `SessionId` order; when the store reports any non-`NotFound` failure for an entry — permission, malformed metadata, corruption, or another I/O error — the `list_sessions` call fails with that propagated error instead of silently dropping the entry; and a store whose namespace root is absent (enumeration reports `NotFound` for the root itself) still returns `Ok` with an empty list, preserving the initial empty-root semantics rather than treating the root as a vanished entry.
- **`PROTO-ACC-09`**: Deterministic tests verify the grammar-bearing `CommandSpec` and argument/completion DTO JSON round-trips; registration rejects malformed command/alias syntax, duplicate/colliding names and aliases, and malformed descriptors; canonical-name and alias resolution produce a one-shot `PreparedCommand`. `prepare` and `execute` preserve the same parsed invocation, classification, ordered alternatives, reserved-literal precedence, and handler dispatch. Tests cover required/optional/alternative/repeated arguments, exact case-sensitive literals/choices, free-text whitespace and quote decoding, raw-remainder byte preservation, UTF-8 spans, and rejection of unknown/excess/missing/incomplete/malformed input before operation admission. The shared lexer still treats concatenated segments, single-quoted content, unquoted escapes, double-quote escapes (`\"`, `\\`, preserving unknown backslashes), and empty quoted tokens exactly as specified without shell expansion/operators/comments. Tolerant completion uses the same grammar but never authorizes a value rejected by strict preparation. Candidate sources, cursor clamping/UTF-8 boundaries, full-token replacement ranges, safe insertion escaping, and value-free diagnostics/hints retain their existing behavior.
  - Exercise flags before, among and after positional words with ordered spans and positional indices; aliases, missing and duplicate values, quoted/escaped literals, terminator, negative values, untouched raw tails, restrictive policy, and named-option completion with suffix and Unicode ranges.
  - Verify required descriptions survive descriptor serialization and completion, including aliases, each choice, long and short options, option values and intermediate stops. Reject invalid static metadata in both registration paths; test ordering, collisions and source isolation with repeated spellings in different slots.
  - Exercise the shared namespace, route mismatch rejection, one-shot typed caller state, legacy JSON omission, typed presentation round trips, inert brace/control characters and the explicit session-only event.
  - Slash-dispatch tests verify that leading Unicode whitespace followed by a raw `/` enables strict parsing and tolerant completion, while a quoted or escaped initial slash does not: strict parsing rejects those inputs before handler invocation and `complete_input` returns `None`. This source-based recognition rule does not change shell-like argument decoding, UTF-8 byte spans or cursor behavior, or the existing no-expansion, no-operator, and no-comment rules.
  - Model catalog completion tests use a preloaded snapshot and verify the separate grammar-selected provider, single-target, and embedded-CSV candidate sets; segmented replacement preserves other list items and separators, and strict parsing recovers the same logical value. Completion performs no provider I/O, does not make catalog rows an inference allowlist, and leaves existing `/config` completion unchanged.
  - Verify that opt-in segmented sources advance one boundary at a time, including a unique leaf, shared prefixes, a leaf alongside a branch, embedded separators, Unicode, quotes, existing suffixes and malformed offsets. Verify intermediate versus final spacing and unchanged ordinary completion for all other sources.
  - Verify default DTO omission and round trips, command/alternative inheritance and overrides, aliases, strict alternative order, malformed input, ambiguous prefixes, quoted or escaped leading slashes, opaque raw remainders and independent history/echo decisions.

- **`PROTO-ACC-10`**: Native-continuation tests verify `native_continuation()` is dyn-compatible and defaults to `None`, capability and envelope provider/model/dialect/scope matching, the exact closed v1 envelope schema, redacted `Debug`, and lossless opaque payload serialization. Canonical-helper tests verify the exact effective-request fields and exclusions, map-order independence, message/tool/parameter and nested-array order preservation, timestamp/display/native-key/timeout/retry independence, range and serialization errors without partial bytes, and that runtime/adapters hash the returned bytes unchanged; changed, missing, truncated, or reordered authoritative prefixes and incomplete, duplicate, orphan, or malformed tool pairs fail closed before provider I/O without dropping messages or rerunning tools. Registry integration preserves an already-captured provider `Arc` for its in-flight request; before a subsequent native-continuation dispatch it rechecks that the provider ID remains enabled. Disable or unavailability aborts without fallback; replacement alone does not abort or retarget, and dispatch continues through the exact previously captured `Arc`.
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

- **`PROTO-ACC-19`**: Deterministic tests verify `classify_command_name` accepts only a raw leading slash after optional Unicode whitespace; returns the fully decoded first token and exact UTF-8 byte span when complete; marks a token ambiguous when an unfinished quote or trailing escape prevents finding its boundary and returns only the unambiguous decoded prefix/span; and ignores malformed argument suffixes after an unquoted separator. Cover concatenated quote segments and escapes, including `/con"fig"` decoding to `/config` when complete and `/config" hidden ...` returning an ambiguous `/config` prefix without the suffix. Quoted or escaped leading slashes return `None`; the result contains no argument/full-input text, does not define a command, and leaves strict raw-marker recognition and shell-like tokenization after a recognized marker unchanged.
- **`PROTO-ACC-20`**: Deterministic tests verify the static status declaration table exactly covers the built-in keys accepted by `project_status_value` in deterministic key order, with exact demand fields for session metadata/activity, background busy count, primary model, config version, live-session count, and turn-metrics summary. Unknown keys have no declaration, demand, or projected value; demand union is fieldwise logical OR; summary demand matches `status_value_needs_summary`; `busy` preserves unavailable versus `false`/`true`; and `live_session_count` preserves unavailable versus zero and positive decimal values without focus. Demand and projection use only supplied typed facts and perform no source lookup or hydration.
- **`PROTO-ACC-21`**: Deterministic operation tests verify trusted frontends share one process-wide `OperationIdIssuer`, issuing non-reused IDs across concurrent operations/connections; IDs never substitute for JSON-RPC, session, turn, or event-envelope IDs. Trusted ingress supplies a stable opaque source identity per active client instance; source IDs are never taken from untrusted requests, command metadata, or raw actor IDs. First-prompt creation and submission use distinct IDs. Only root contexts own completion permits; nested contexts preserve identity without completion authority.
  - Command tests verify `CommandRegistry::prepare` parses and invokes required `SharedCommand::kind(&CommandInvocation)` before admission or action-ID allocation, with no command-name whitelist. Read-only, preview, and confirmation-prompt forms classify as `Query`; only mutation forms classify as `Action`. A top-level Action receives one root permit; nested Actions reuse the same operation through `nested()`. Independent Query dispatch uses `None` with no operation ID; nested Query dispatch uses `Some(nested())` without completion authority. `CommandRegistry::execute` rejects a Query with a root completion permit and rejects an Action without an operation.
- Tests exercise direct service calls, prepared commands, direct `SharedCommand` execution, and owner fallback paths: outer action handlers retain their root permit and delegate with `nested()`; nested action handlers do not mint permits. `/reload` transfers the root context to Loader. `CommandOutput.content`, `is_error`, `extra` (including successful informational `deleted_session_id`), returned errors, and publication IDs never create, suppress, correlate, or deduplicate activity or an operation message or trigger UI follow-up.
- Admitted action owners publish exactly one activity completion for each terminal outcome, including no-op, failure, and cancellation. For each admitted session create/close/delete/model-mutation and config reload, tests verify exactly one safe global operation-message attempt by the outer owner; ConfigEditor emits one for every admitted mutation, including failures and no-ops. The message carries a trusted source_id and safe target/result summary, has no session-routing key or raw/private content, and is independent of activity and business events. Queries, previews, confirmation prompts, rejected admissions, parse failures, and subscription control publish no message. Direct results do not wait on daemon observers, subscriber delivery, or event receipts. Required in-process `Reliable` lifecycle publications complete in producer order before a terminal result is returned; activity and operation-message `Broadcast` delivery remains independent.
- Event-control tests verify that only explicit `events.subscribe`/`events.unsubscribe` for an eligible live session or safe global scope changes a connection's event stream. `operation.message` additionally requires an explicit global selector; its ack exposes the subscriber connection's own source_id, which clients compare locally without server-side `is_self`. Creation, turn submission, operation IDs, source IDs, and creator status never enroll or bypass authorization; controls return direct replies only, notifications reach only currently subscribed clients with best-effort/no-replay semantics and no creator exception, and status GET/watch remains separate.
- Event round-trips verify optional lifecycle `operation_id` defaults to `None` for legacy/unrelated events. Producers stamp trusted correlation after mutable hooks and immediately before publish; hook mutation cannot forge or erase it. Envelope IDs and scopes remain unchanged. `OperationMessage` is root/global, independently projected with its source_id, and does not inherit a session ID or expose raw actor IDs; clients do not use source_id for authorization or deduplication. Activity serialization omits its internal `session_id`; session-targeted completions are not routed to global subscribers, and root-lineage lifecycle events are never routed into a session stream using payload `session_id` alone.
- Controller tests verify create, attach, close, metadata update, `patch_session_model`, confirmed delete, cancel acceptance, and terminal-turn results retain their operation IDs. The applicable session mutation owner emits exactly one safe summary; a lifecycle-event or direct-result consumer creates no duplicate notice. `StoreDeleteOutcome` distinguishes actual deletion from absence under the store lease; only `Deleted` emits `session.deleted`, while a live close followed by absent/failed deletion returns `ClosedButNotDeleted` and emits only the real close. `StoreModelPatchOutcome { meta, changed }` returns authoritative post-operation metadata and accurately reports whether it changed. Concurrent model and unrelated metadata edits preserve both fields; patches merge under one lease without a separate load/whole-map write, missing sessions are not recreated, and unchanged `Preserve`/set/clear patches avoid writes across memory, JSONL, shared, and runtime-fallback stores.
  - Accepted queued turns settle exactly once even if the session closes before execution; they return a typed cancelled terminal outcome and publish ordered reliable completion before the direct result. Rejection before action admission has no completion. An admitted `turn.submit` rejected by the worker returns a correlated error and one owner failure completion without a fabricated `session.turn.completed`; ordinary pre-ingress rejection has neither operation ID nor completion. Direct and event-driven paths share one execution and never execute the same input twice; direct results do not await bus observers.
  - `OperationReloader` tests verify object-safe root registration separately from Core `ConfigReloader`; explicit CLI reload reserves its mandatory typed private one-shot slot before admission and shares it through nested contexts. Delivery is non-blocking and required while the initiating frontend is live and unsealed; only a gone/sealed frontend suppresses it. Each admitted CLI terminal path emits at most one safe `ReloadTerminalEvent { operation_id, status, version }`, never broadcasts/replays or projects command output. Core `config.*` events retain their existing `Broadcast` mode and order, without becoming a delivery barrier. Effective-config processing remains independent; an event or version alone never attests a commit.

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
| `PROTO-DEC-10` | Carry one trusted `OperationId` and source identity through each admitted outer operation; give only its designated owner completion and one-message authority; publish value-free `activity.completed` and a safe global `operation.message` independently from direct results and actual lifecycle events; keep rich/private recovery effects on private routes | Reuse request/event IDs, caller-supplied source IDs, or command metadata; publish completion/message from each wrapper; use source identity for authorization or deduplication; wait for broadcast delivery to produce direct terminal results; infer state from summaries or completion alone; broadcast private UI/config payloads | Preserves producer authority, gives every frontend a common safe operation summary without duplicate notices or Core changes, supports concurrent frontends and fallback paths, and keeps state evidence, direct results, and private recovery distinct (`CTR-EVT-03`, `PROTO-API-03`, `PROTO-API-06`, `PROTO-API-08`). |
