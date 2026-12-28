# Shared Domain Protocol Specification (`rcode-protocol`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `PROTO`

## Purpose

`rcode-protocol` defines the shared language of sessions, turns, tools and providers. Extensions interact through these zero-I/O contracts without depending on one another (`DIR-INV-02`, `ARCH-INV-01`, `ARCH-INV-02`). Independent domains may own separate contract crates (`CTR-API-04`, `ARCH-DEC-09`).

## Responsibilities

| Domain | Owned contract |
|:---|:---|
| Conversation | IDs, messages, extensible metadata, usage and workspace policy (`PROTO-API-01`) |
| Coordination | Typed state, artifacts and mailboxes (`PROTO-API-02`); event and hook bindings (`PROTO-API-03`) |
| Execution | Tool validation, reservation and execution (`PROTO-API-04`); providers, discovery, caching and continuation (`PROTO-API-05`) |
| Sessions | Stores, leases, replay, controllers and child agents (`PROTO-API-06`); live metrics (`PROTO-API-07`) |
| Commands | Grammar, registry, completion and caller state (`PROTO-API-08`); tolerant verb classification (`PROTO-API-10`) |
| Display | Status items, templates and turn footers (`PROTO-API-09`); variable declarations and demand (`PROTO-API-11`) |
| Operations | Identity, completion authority, lifecycle correlation and global messages (`PROTO-API-12`) |

## Public Contract

Cross-cutting primitives (`CoreError`, `CoreResult`, `Scope`, `ScopeId`, `StateKey<T>`, `HookKey<P>`, `EventTopic<T>`, `DeliveryMode`, `HookErrorPolicy`) are owned by `rcode-core` (`CORE-API-01..07`) and `contracts.spec.md`.

### Reading the contract

- Tables specify public field types or enum variants. `Wire` denotes a serializable shape, not permission to publish it. Names and variant spelling are exact unless a mapping is given. `Value` is `serde_json::Value`; standard-library paths and Core prefixes are shortened in signatures.
- `Option<T>` allows absence; unless omitted, `None` serializes as `null`. **(omit)** defaults a missing field and skips it on output when absent or empty (including empty measurements). **(default)** accepts a missing field without an omission rule. **(flatten)** inlines the record. **(local)** excludes a field from the wire. Other non-optional fields are required unless explicitly stated otherwise.
- Public signatures show required inputs, ownership and outcomes. An opaque handle exposes behavior only, not its storage layout. Default methods are specified by their observable fallback. Extension-constructed DTOs have public fields or explicit constructors; changes must preserve the compatibility rules below.

### `PROTO-API-01` — Identifiers, messages and usage

Under `CTR-INV-12`, new child IDs are canonical `agent-<word>-<word>-<word>` across tools, storage and frontends and unique within their session.

A transfer stores a paired `Role::Tool` acknowledgement, never a second execution. Append one independent model-visible `Role::System` report at a safe batch boundary in the owning context, with control ID, description, status and bounded output. Reserve versioned runtime-only `bgtask` acknowledgement and `bgtask_report` provenance in message extras. Bind the original owner, turn, execution, invocation, provider identity and accepted extra to the real outcome. Exclude private fields from model and hook input, cache fingerprints and public projections; never persist rendered Markdown. Unresolved work after restart is `outcome_unknown`, never replayed.

Ordinary queued input and durable owner-context reports use one injection delivery layer (`PROTO-API-06`). Live input retains its existing queue, deadlines and withdrawal semantics. A committed or pending report is not user-withdrawable: list/pop/remove of ordinary pending input must never remove it. Delivery to the same context does not require a live execution for mandatory reports.


#### Identifiers and messages

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `SessionId` · Wire | Public `String` newtype |  |
| `AgentId` · Wire | Public `String` newtype |  |
| `TurnId` · Wire | Public `String` newtype |  |
| `Role` (enum) · Wire | `System`; `User`; `Assistant`; `Tool` | `snake_case` variants. |
| `ToolCallRequest` · Wire | `id: String`; `name: String`; `arguments: serde_json::Map<String, Value>` | `arguments`: Structured JSON object arguments validated against `ToolDefinition::parameters`. |
| `ToolCallResult` · Wire | `call_id: String`; `name: String`; `output: String`; `is_error: bool`; `truncated: bool` | `is_error`: Whether the tool call failed; copied to tool-result `DialogMessage` metadata. |
| `DialogMessage` · Wire | `role: Role`; `content: String`; `tool_calls: Vec<ToolCallRequest>` (omit); `tool_call_id: Option<String>` (omit); `timestamp_ms: u64`; `extra: serde_json::Map<String, Value>` (omit) | `extra`: Open extension slot for future features (e.g., reasoning traces, attachments, custom tags) without editing `rcode-protocol`. |
| `ThinkingDisplay` · Wire | `turn_id: TurnId`; `text: String` |  |
| `TurnDisplayAnchorKind` (enum) · Wire | `ExecutionInput`; `FinalReply` | `snake_case` variants. |
| `TurnDisplayAnchor` · Wire | `session_id: SessionId`; `agent_id: AgentId`; `turn_id: TurnId`; `record_id: String`; `root_record_id: String`; `parent_record_id: Option<String>` (omit); `parent_agent_id: Option<AgentId>` (omit); `kind: TurnDisplayAnchorKind`; `root_reply_ordinal: Option<u64>` (omit); `interval_index: Option<u32>` (omit) | Reject unknown fields. Exact origin and execution provenance for one persisted input or accepted tool-free reply. `FinalReply` denotes a reply completing a response, even before further injection. Runtime binds new real replies to the exact zero-based response interval; absent on inputs and legacy anchors. `root_reply_ordinal`: Present only on a child `FinalReply`; unique and nonwrapping within `root_record_id`. |

| Constant | Wire value | Meaning |
| :--- | :--- | :--- |
| `THINKING_DISPLAY_KEY` | `thinking_display` | Reserved `DialogMessage.extra` key for persisted display-only thinking. |
| `TOOL_RESULT_IS_ERROR_KEY` | `tool_result_is_error` | Reserved `DialogMessage.extra` key for a tool result's `ToolCallResult::is_error` boolean. |
| `TOOL_RESULT_OUTCOME_KEY` | `tool_result_outcome` | Reserved `DialogMessage.extra` key for an explicit unknown tool-execution outcome. |
| `TOOL_RESULT_OUTCOME_UNKNOWN` | `outcome_unknown` | The only defined value for `TOOL_RESULT_OUTCOME_KEY`. |
| `PROVIDER_CONTINUATION_KEY` | `provider_continuation` | Reserved `DialogMessage.extra` key for an assistant-only provider-native continuation envelope (`PROTO-API-05`). |
| `TURN_DISPLAY_ANCHOR_KEY` | `turn_display_anchor` | Reserved `DialogMessage.extra` key for a Runtime-authored input/final-reply display anchor. |

**`DialogMessage`**

| Signature | Contract |
| :--- | :--- |
| `system(content: impl Into<String>, timestamp_ms: u64) -> Self` |  |
| `user(content: impl Into<String>, timestamp_ms: u64) -> Self` |  |
| `assistant(content: impl Into<String>, tool_calls: Vec<ToolCallRequest>, timestamp_ms: u64) -> Self` |  |
| `tool_result(result: &ToolCallResult, timestamp_ms: u64) -> Self` | Builds a `Role::Tool` message, copying `call_id` to `tool_call_id`, `output` to `content`, and `is_error` as a JSON boolean to `extra[TOOL_RESULT_IS_ERROR_KEY]` (including `false`). |
| `tool_outcome_unknown(call_id: String, timestamp_ms: u64) -> Self` | Builds a `Role::Tool` error result stating that no outcome was observed and side effects may have occurred; records no fabricated `ToolCallResult`. |

#### Usage and turn metrics

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `TokenUsage` · Wire | `input_tokens: u64`; `output_tokens: u64`; `measured: TokenMeasurements` (omit) | Supports `Default`. `measured`: Optional normalized provider-reported measurements, independent of the legacy counts. |
| `TokenMeasurements` · Wire | `input_tokens: Option<u64>`; `output_tokens: Option<u64>`; `cache_read_input_tokens: Option<u64>`; `cache_write_input_tokens: Option<u64>` | Supports `Default`. |
| `TurnMetricsSummary` · Wire | `root_turns: u64`; `subagent_turns: u64`; `totals: TurnMetricsTotals`; `subagent_totals: Option<TurnMetricsTotals>` (omit); `last_root_turn: Option<TurnMetricsRecord>` | Supports `Default`. Append order determines the last root turn. Count each execution once in `totals`, only children in `subagent_totals`. New journals report even zero children; missing legacy child totals are unknown. |
| `TurnMetricsView` · Wire | `record: TurnMetricsRecord` (flatten); `total_tokens: Option<u64>` (omit) | One execution record plus an optional derived total across fully reported input and output tokens. `record`: Serialized as the record's fields, not a nested `record` object. |
| `TurnMetricsPage` · Wire | `records: Vec<TurnMetricsView>`; `next_cursor: Option<String>` | One append-ordered page of session journal records. |

**`TurnMetricsSummary`**

| Signature | Contract |
| :--- | :--- |
| `push(&mut self, record: &TurnMetricsRecord)` | Adds one record once, preserving append order for the last root turn. |

#### Completion and session metadata

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `FinishReason` (enum) · Wire | `Stop`; `ToolCalls`; `MaxTokens`; `Cancelled`; `Error` | `snake_case` variants. |
| `ContextMode` (enum) · Wire | `Isolated`; `ForkedSnapshot`; `SharedWorkspace` | `snake_case` variants. `Isolated` starts with the task only. `ForkedSnapshot` copies validated parent history except any active trailing tool batch (`PROTO-API-06`); writes diverge. `SharedWorkspace` adds ancestor-session artifact read/append access to isolated history. |
| `SessionMeta` · Wire | `session_id: SessionId`; `title: Option<String>`; `directory: Option<PathBuf>` (omit); `created_at_ms: u64`; `tags: Vec<String>` (omit); `metadata: BTreeMap<String, String>` (omit); `extra: serde_json::Map<String, Value>` (omit) | The owner records a canonical absolute `directory` once. Attach, metadata edits and restore preserve it. Caller metadata cannot set it; missing legacy directories stay unknown. |

Reserve `SessionMeta.extra["session_settings_v1"]` for the runtime-owned JSON object of qualified settings (`CQC-INV-90`). Reject caller injection; preserve it across metadata and model edits. It contains no credentials, is not conversation content and must not enter model requests.

`SessionMeta::main_role(&self) -> Option<&str>` borrows only the name of the selected main role (`AGT-API-03`) for metadata-based display. Missing or null selections yield `None`. Never use this display accessor for authorization.


#### Model selection

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `ThinkingLevel` (enum) · Wire | `None`; `Minimal`; `Low`; `Medium`; `High`; `Xhigh`; `Max`; `Custom(String)` | Supported reasoning / thinking effort levels (`PROTO-API-05`). One string on the wire. Known spellings stay canonical; custom levels round-trip exactly. |
| `ModelSpec` · Wire | `provider: String`; `model: String`; `thinking_level: Option<ThinkingLevel>` (omit) | Canonical complete `provider/model:thinking_level` model target (`PROTO-API-01`), distinct from the split provider request DTO. |
| `SessionModelConfig` · Wire | `primary: Option<ModelSpec>`; `fallbacks: Vec<ModelSpec>` (omit) | Inspect raw key presence before decoding to distinguish missing fallbacks from a present empty list. |

Reserved `SessionMeta.metadata` keys for per-session main-agent model selection (`PROTO-API-01`).

| `session_metadata_keys` constant | Name |
| :--- | :--- |
| `MODEL` | `model` |
| `MODEL_FALLBACKS` | `model_fallbacks` |

**`ModelSpec`**

- `parse(raw: &str) -> CoreResult<Self>`
- `parse_list(raw: &str) -> CoreResult<Vec<Self>>`
- `format_list(specs: &[Self]) -> String`

**`SessionModelConfig`**

- `from_metadata(metadata: &BTreeMap<String, String>) -> CoreResult<Self>`
- `apply_to_metadata(&self, metadata: &mut BTreeMap<String, String>)`

#### Execution context

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `AgentContextState` · Wire | `session_id: SessionId`; `agent_id: AgentId`; `parent_agent_id: Option<AgentId>`; `depth: u32`; `context_mode: ContextMode`; `allowed_tools: Option<Vec<String>>`; `role: Option<String>` (omit) | `allowed_tools`: Optional narrowed allowlist of tool names; `None` inherits parent's effective allowlist. `role`: Frozen main role name or the child’s own role; absent for unroled agents. |
| `TurnState` · Wire | `session_id: SessionId`; `agent_id: AgentId`; `turn_id: TurnId`; `iteration: u32`; `provider: String`; `model: String`; `started_at_ms: u64` |  |
| `WorkspacePolicy` · Wire | `ancestor_roots: Arc<[PathBuf]>`; `base_directory: Option<PathBuf>` (omit); `workspace_root: PathBuf`; `default_timeout_ms: u64`; `max_output_bytes: usize`; `shell: ShellPolicy`; `files: FilePolicy` (default empty rules); `virtual_files: VirtualFilePolicy` (default empty rules) | `ancestor_roots` is a required root-first JSON array of strict ancestors, empty for root. Relative boundaries use one absolute `base_directory` or legacy process cwd; never rebase absolute roots. The immutable policy snapshots use `PROTO-API-04`. |

**`WorkspacePolicy`**

| Signature | Contract |
| :--- | :--- |
| `narrow(&self, requested: &WorkspacePolicy) -> CoreResult<WorkspacePolicy>` | Narrow by `PROTO-INV-02`. |

#### Model target syntax

`ModelSpec::parse` accepts only complete `provider/model:level` strings: it splits on the first `/` and the last `:`, requires nonempty provider, model, and suffix, and rejects suffixless inputs. `parse_list` applies that same rule to each existing comma-separated entry; `format_list` always writes the suffix, using `default` for an unspecified level. `default` and `auto` are accepted suffix aliases for unspecified upstream thinking and are canonicalized as `default`; `none` remains the explicit `ThinkingLevel::None`, and other suffixes use the known `ThinkingLevel` snake_case spellings or a case-sensitive `Custom(String)` preserved verbatim. A level token must be nonempty and contain no whitespace, control characters, `:` or `,`. The reserved aliases are never custom effort values. String serde, full-target parsing, catalog metadata, request fingerprints, persistent targets, overrides and subagent inheritance preserve these distinctions. No provider/model whitelist is inferred from catalog contents. This strict parser applies to role and fallback strings, command and RPC inputs, stored `SessionMeta` metadata, and checkpoint-restored model strings; old suffixless values are invalid and receive no migration fallback. The typed `LlmRequest` fields and serde contract remain unchanged: provider and model stay separate, and `thinking_level: Option<ThinkingLevel>` distinguishes omitted/default (`None`) from explicit `Some(ThinkingLevel::None)`. `default_provider` and `default_model` remain separate configuration fields. An explicitly selected subagent model whose suffix is `default`/`auto` clears inherited thinking rather than inheriting the parent's level.

#### Reserved message metadata

Reserved `DialogMessage.extra` metadata (`PROTO-API-01`): `tool_result_is_error` is the reserved boolean on `Role::Tool` messages. `DialogMessage::tool_result` always writes `ToolCallResult::is_error` as a JSON boolean, including `false`; on older stored tool messages where the key is absent, readers MUST interpret the result as success (`false`). A present non-boolean value is malformed and MUST NOT be truthiness-coerced. Preserve unrelated `extra` entries. `PROVIDER_CONTINUATION_KEY` is reserved for an assistant-only version-1 `ProviderContinuation` envelope (`PROTO-API-05`), independent of `THINKING_DISPLAY_KEY`; it does not change the existing display-only thinking semantics. Unknown, older, or malformed continuation values remain readable as message metadata but are never replayable; the exact envelope and prefix rules are specified under `PROTO-API-05`.

Outcome-unknown tool messages (`PROTO-API-01`): `TOOL_RESULT_OUTCOME_KEY` is reserved for `Role::Tool`, and its only defined value is the string `TOOL_RESULT_OUTCOME_UNKNOWN` (`"outcome_unknown"`). `DialogMessage::tool_outcome_unknown` sets `tool_call_id = Some(call_id)`, leaves `tool_calls` empty, sets `TOOL_RESULT_IS_ERROR_KEY` to JSON `true`, and sets this outcome marker. Its content states that no outcome was observed and side effects may have occurred; it carries no raw call/result values and does not construct a `ToolCallResult`. Preserve unrelated `extra` entries. The marker is valid only in this exact error-result shape and when paired with its corresponding assistant call (`PROTO-API-05`).

#### Identifier generation

Identifier preservation and generation (`PROTO-API-01`): `SessionId`, `AgentId`, and `TurnId` are opaque string newtypes; their constructors accept any string and validate no format. Explicit identifiers supplied by a caller, event payload, or persisted metadata — including auto-create `SessionId`s and externally stored session IDs — MUST be preserved verbatim and never rewritten. Identifier minting is owned by the component that generates it: the authorized official generators (`rcode-agent-runtime`, `rcode-frontend-cli`, `rcode-frontend-daemon`) mint lowercase hyphenated UUIDv4 values for session and turn IDs (`session-<uuid>` or `turn-<uuid>`) and readable random-word IDs for newly spawned children instead of a process-global counter, so cooperating processes sharing one session namespace cannot collide; user extensions keep their own generated-ID policy subject to `CTR-INV-12`. A session's root agent identity remains deterministic: `<session_id>.agent-0`, derived from the session ID and never independently generated; child agent and subagent turn IDs are minted as `agent-<word>-<word>-<word>` and `turn-<uuid>`. `rcode-protocol` neither generates identifiers nor depends on `uuid` (`PROTO-EXC-04`).

### `PROTO-API-02` — Typed state and shared workspaces

Matches `CTR-API-03`.
| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `ArtifactEntry` · Wire | `key: String`; `author: AgentId`; `content: String`; `created_at_ms: u64` |  |
| `ArtifactStore` | Opaque | Thread-safe, append-only versioned store for shared workspaces. Supports `Default`. |
| `AgentMailbox` | Opaque | Bounded, thread-safe FIFO for `agent.mailbox.message` in one agent context. |

| `keys` constant | Name | Value type |
| :--- | :--- | :--- |
| `SESSION_META` | `session.meta` | `SessionMeta` |
| `AGENT_CONTEXT` | `agent.context` | `AgentContextState` |
| `TURN_STATE` | `turn.state` | `TurnState` |
| `TOOL_PRIMARY_MODEL` | `tool.primary_model` | `ModelSpec` |
| `CHILD_DISPLAY_SINK` | `child.display_sink` | `Arc<dyn ChildDisplaySink>` |
| `WORKSPACE_POLICY` | `workspace.policy` | `WorkspacePolicy` |
| `SHARED_ARTIFACTS` | `shared.artifacts` | `Arc<ArtifactStore>` |
| `AGENT_MAILBOX` | `agent.mailbox` | `Arc<AgentMailbox>` |

**`ArtifactStore`**

- `new() -> Self`
- `append(&self, entry: ArtifactEntry)`
- `latest(&self, key: &str) -> Option<ArtifactEntry>`
- `history(&self, key: &str) -> Vec<ArtifactEntry>`
- `keys(&self) -> Vec<String>`

**`AgentMailbox`**

| Signature | Contract |
| :--- | :--- |
| `new(max_capacity: usize) -> Self` |  |
| `push(&self, msg: AgentMailboxMessage) -> bool` | Appends a message; if full, drops the oldest unread message and returns `true` to signal overflow. A zero-capacity inbox (`AgentMailbox::new(0)`) remains bounded and stores nothing: every incoming message is dropped and `push` returns `true` for overflow. |
| `drain_all(&self) -> Vec<AgentMailboxMessage>` | Drains all currently queued messages in FIFO order. |
| `len(&self) -> usize` |  |
| `is_empty(&self) -> bool` |  |

**`ChildDisplaySink`** (trait, `Send + Sync`)

Record borrowed producer events synchronously, not serialized event envelopes.

- `record(&self, event: ChildDisplayEvent<'_>)`

### `PROTO-API-03` — Event and hook bindings

The three tool presentation topics use the same `CTR-EVT-01` capture policy. Project the nearest inherited `AGENT_CONTEXT` at publication into an immutable `AgentEventOwner` with session, agent and root/child identity. Missing or invalid context cannot establish root ownership. Use the same capture for turn and LLM transcript events to distinguish child publishers independently of scope nesting.

`CTR-EVT-02` and `CTR-HOOK-02` own registration, delivery and error policy. The `topics` and `hooks` tables give the corresponding typed Protocol bindings. Scoped attach and activity invalidations and global `live_session_count` invalidation follow `CTR-EVT-02`.

`ModelCatalogUpdatedEvent` and `topics::MODELS_UPDATED` mirror the root/global `models.updated` registration in `CTR-EVT-02`; the event is distinct from `OperationMessage` and carries no operation correlation.

The `llm.response.chunk` and `llm.response.completed` payloads carry the optional `llm_call_id` identity for one actual provider-method invocation. Every answer-text chunk and its accepted completion from the same invocation use the same ID; distinct invocations within one root or child execution use distinct IDs. An ID is meaningful only with the existing payload `session_id`, `agent_id`, and `turn_id` plus the exact existing `Turn Scope` (`EventEnvelope.scope_id`) and its `EventEnvelope.scope_lineage`; it is execution-scoped, not globally unique, and equal bare integers from different executions do not correlate. A completion synthesized without a provider-method invocation has no ID. The field does not alter the envelope, topic delivery, or any other event or response DTO.

#### Session and turn events

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `SessionCreatedEvent` · Wire | `meta: SessionMeta`; `scope_id: ScopeId`; `operation_id: Option<OperationId>` (omit) |  |
| `SessionClosedEvent` · Wire | `session_id: SessionId`; `reason: String`; `operation_id: Option<OperationId>` (omit) |  |
| `SessionDeletedEvent` · Wire | `session_id: SessionId`; `operation_id: Option<OperationId>` (omit) |  |
| `SessionMetadataUpdatedEvent` · Wire | `meta: SessionMeta`; `operation_id: Option<OperationId>` (omit) |  |
| `TurnSubmittedEvent` · Wire | `session_id: SessionId`; `turn_id: TurnId`; `input: String`; `source_frontend: String`; `operation_id: Option<OperationId>` (omit) |  |
| `TurnStartedEvent` · Wire | `session_id: SessionId`; `agent_id: AgentId`; `turn_id: TurnId`; `config_version: u64`; `operation_id: Option<OperationId>` (omit) |  |
| `TurnCompletionStatus` (enum) · Wire | `Completed, ShortCircuited, Cancelled, MaxIterationsReached, Failed` | `snake_case` variants. |
| `TurnCompletedEvent` · Wire | `session_id: SessionId`; `agent_id: AgentId`; `turn_id: TurnId`; `status: TurnCompletionStatus`; `final_content: Option<String>`; `error: Option<String>`; `total_usage: TokenUsage`; `turn_metrics: Option<TurnMetricsView>` (omit); `operation_id: Option<OperationId>` (omit) |  |
| `TurnInjectionStatus` · Wire | `Opened`, `Queued`, `Interrupting`, `Inserting`, `Inserted`, `Removed`, `Failed`, `Closed` | `snake_case` variants. |
| `TurnInjectionUpdatedEvent` · Wire | `target: InjectionTarget`; `id: Option<String>` (omit); `source_id: Option<String>` (omit); `status: TurnInjectionStatus` | Entry transitions identify the entry and trusted origin. Open/close identify only the execution. Never include message text. |
| `UserInjectionCommittedEvent` · Wire | `target: InjectionTarget`; `id: String`; `source_id: String`; `content: String` | Publish once after a successful user injection append, before the next model request. No pending, withdrawn, failed or system content. Deduplicate by target and ID. |
| `SystemInjectionCommittedEvent` · Wire | Same fields as `UserInjectionCommittedEvent` | Publish ordinary system content once after durable append, before the next model request. Exclude pending, withdrawn, failed and mandatory report entries. Deduplicate by target and ID. |

#### Child and mailbox events

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `SubagentSpawnedEvent` · Wire | `session_id: SessionId`; `parent_agent_id: AgentId`; `child_agent_id: AgentId`; `depth: u32`; `context_mode: ContextMode`; `task_summary: String`; `operation_id: Option<OperationId>` (omit) |  |
| `SubagentCompletedEvent` · Wire | `session_id: SessionId`; `parent_agent_id: AgentId`; `child_agent_id: AgentId`; `status: TurnCompletionStatus`; `output: String`; `total_usage: TokenUsage`; `turn_metrics: Option<TurnMetricsView>` (omit); `operation_id: Option<OperationId>` (omit) |  |
| `AgentMailboxMessage` · Wire | `session_id: SessionId`; `from: AgentId`; `to: AgentId`; `kind: String`; `body: String` |  |

#### Provider events

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `LlmRequestSentEvent` · Wire | `session_id: SessionId`; `agent_id: AgentId`; `turn_id: TurnId`; `provider: String`; `model: String`; `message_count: usize`; `tool_count: usize` |  |
| `LlmResponseChunkEvent` · Wire | `session_id: SessionId`; `agent_id: AgentId`; `llm_call_id: Option<u64>` (omit); `turn_id: TurnId`; `delta: String` |  |
| `LlmThinkingChunkEvent` · Wire | `session_id: SessionId`; `agent_id: AgentId`; `turn_id: TurnId`; `delta: String` |  |
| `LlmResponseCompletedEvent` · Wire | `session_id: SessionId`; `agent_id: AgentId`; `turn_id: TurnId`; `llm_call_id: Option<u64>` (omit); `message: DialogMessage`; `finish_reason: FinishReason`; `usage: TokenUsage` | `message`: Committed assistant message, including any persisted display or native metadata. |
| `LlmErrorEvent` · Wire | `session_id: SessionId`; `agent_id: AgentId`; `turn_id: TurnId`; `provider: String`; `message: String`; `retryable: bool` |  |

#### Tool events

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `ToolBatchRequestedEvent` · Wire | `session_id: SessionId`; `agent_id: AgentId`; `turn_id: TurnId`; `batch_id: String`; `calls: Vec<ToolCallRequest>` |  |
| `ToolCallStartedEvent` · Wire | `session_id: SessionId`; `agent_id: AgentId`; `turn_id: TurnId`; `call: ToolCallRequest` |  |
| `ToolOutputChunkEvent` · Wire | `session_id: SessionId`; `agent_id: AgentId`; `turn_id: TurnId`; `call_id: String`; `stream: String`; `chunk: String` | `stream`: `stdout` or `stderr`. |
| `ToolCallCompletedEvent` · Wire | `session_id: SessionId`; `agent_id: AgentId`; `turn_id: TurnId`; `result: ToolCallResult`; `duration_ms: u64` |  |
| `ToolBatchCompletedEvent` · Wire | `session_id: SessionId`; `agent_id: AgentId`; `turn_id: TurnId`; `batch_id: String`; `results: Vec<ToolCallResult>` | `results`: Ordered 1:1 with the original `ToolBatchRequestedEvent::calls`. |

#### Presentation and operation events

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `FrontendOutputDisplayEvent` · Wire | `session_id: Option<SessionId>`; `content: String`; `is_stream_chunk: bool` |  |
| `FrontendPresentationEvent` · Wire | `session_id: SessionId`; `presentation: Presentation` |  |
| `ActivityCompletedEvent` · Wire | `operation_id: OperationId`; `kind: String`; `status: ActivityStatus`; `session_id: Option<SessionId>` (local) | `kind`: Stable owner-defined code; never command text or user-controlled content. `session_id`: Internal session-routing key; it is never serialized or exposed on the wire. |
| `OperationMessage` | `operation_id: Option<OperationId>`; `kind: &'static str`; `source: OperationSource`; `status: ActivityStatus`; `content: String` | One safe root/global operation summary; source identity is trusted provenance, not an actor ID. `kind`: Required, stable producer-supplied identifier from the closed `PROTO-API-12` list. |

#### Hook payloads

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `TurnInputHookPayload` | `session_id: SessionId`; `turn_id: TurnId`; `input: String`; `short_circuit_reply: Option<String>` |  |
| `TurnCompleteHookPayload` | `event: TurnCompletedEvent` |  |
| `SubagentSpawnHookPayload` | `request: SubagentSpawnHookRequest`; `deny_reason: Option<String>` | The hook request mirrors `SubagentSpec` with `name: Option<String>` solely to represent a legacy unnamed resume. Fresh launches require nonblank names before and after hooks. Resume cannot rename a child. |
| `SubagentResultHookPayload` | `result: SubagentResult` |  |
| `LlmRequestHookPayload` | `session_id: SessionId`; `agent_id: AgentId`; `turn_id: TurnId`; `request: LlmRequest`; `short_circuit_response: Option<LlmResponse>` |  |
| `LlmResponseHookPayload` | `session_id: SessionId`; `agent_id: AgentId`; `turn_id: TurnId`; `response: LlmResponse` |  |
| `LlmErrorHookPayload` | `event: LlmErrorEvent` |  |
| `ToolExecuteHookPayload` | `session_id: SessionId`; `agent_id: AgentId`; `turn_id: TurnId`; `call: ToolCallRequest`; `short_circuit_result: Option<ToolCallResult>` |  |
| `ToolResultHookPayload` | `session_id: SessionId`; `agent_id: AgentId`; `turn_id: TurnId`; `result: ToolCallResult` |  |
| `ToolErrorHookPayload` | `session_id: SessionId`; `agent_id: AgentId`; `turn_id: TurnId`; `call_id: String`; `tool_name: String`; `error: String` |  |
| `FrontendOutputHookPayload` | `session_id: Option<SessionId>`; `content: String`; `is_stream_chunk: bool` |  |

#### Invalidation events

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `StatusBarUpdatedEvent` · Wire | `session_id: Option<SessionId>`; `key: Option<String>` |  |
| `ModelCatalogUpdatedEvent` · Wire | `provider_id: String`; `generation: u64`; `count: u64` | Reject unknown fields. Public metadata-only update for one committed provider model catalog. `provider_id`: Configured provider instance ID, not the adapter kind. |

| `topics` constant | Name | Value type | Delivery |
| :--- | :--- | :--- | :--- |
| `SESSION_CREATED` | `session.created` | `SessionCreatedEvent` | `Reliable` |
| `SESSION_CLOSED` | `session.closed` | `SessionClosedEvent` | `Reliable` |
| `SESSION_DELETED` | `session.deleted` | `SessionDeletedEvent` | `Reliable` |
| `SESSION_METADATA_UPDATED` | `session.metadata_updated` | `SessionMetadataUpdatedEvent` | `Reliable` |
| `SESSION_TURN_SUBMITTED` | `session.turn.submitted` | `TurnSubmittedEvent` | `Reliable` |
| `SESSION_TURN_STARTED` | `session.turn.started` | `TurnStartedEvent` | `Broadcast` |
| `SESSION_TURN_COMPLETED` | `session.turn.completed` | `TurnCompletedEvent` | `Reliable` |
| `TURN_INJECTION_UPDATED` | `turn.injection.updated` | `TurnInjectionUpdatedEvent` | `Broadcast` |
| `TURN_INJECTION_USER_COMMITTED` | `turn.injection.user_committed` | `UserInjectionCommittedEvent` | `Reliable` |
| `TURN_INJECTION_SYSTEM_COMMITTED` | `turn.injection.system_committed` | `SystemInjectionCommittedEvent` | `Reliable` |
| `AGENT_SUBAGENT_SPAWNED` | `agent.subagent.spawned` | `SubagentSpawnedEvent` | `Reliable` |
| `AGENT_SUBAGENT_COMPLETED` | `agent.subagent.completed` | `SubagentCompletedEvent` | `Reliable` |
| `AGENT_MAILBOX_MESSAGE` | `agent.mailbox.message` | `AgentMailboxMessage` | `Reliable` |
| `LLM_REQUEST_SENT` | `llm.request.sent` | `LlmRequestSentEvent` | `Broadcast` |
| `LLM_RESPONSE_CHUNK` | `llm.response.chunk` | `LlmResponseChunkEvent` | `Broadcast` |
| `LLM_THINKING_CHUNK` | `llm.thinking.chunk` | `LlmThinkingChunkEvent` | `Broadcast` |
| `LLM_RESPONSE_COMPLETED` | `llm.response.completed` | `LlmResponseCompletedEvent` | `Broadcast` |
| `LLM_ERROR` | `llm.error` | `LlmErrorEvent` | `Broadcast` |
| `TOOL_BATCH_REQUESTED` | `tool.batch.requested` | `ToolBatchRequestedEvent` | `Broadcast` |
| `TOOL_PRESENTATION_STARTED` | `tool.presentation.started` | `ToolPresentation` | `Broadcast` |
| `TOOL_PRESENTATION_UPDATED` | `tool.presentation.updated` | `ToolPresentation` | `Broadcast` |
| `TOOL_PRESENTATION_COMPLETED` | `tool.presentation.completed` | `ToolPresentation` | `Broadcast` |
| `TOOL_CALL_STARTED` | `tool.call.started` | `ToolCallStartedEvent` | `Broadcast` |
| `TOOL_CALL_OUTPUT_CHUNK` | `tool.call.output_chunk` | `ToolOutputChunkEvent` | `Broadcast` |
| `TOOL_CALL_COMPLETED` | `tool.call.completed` | `ToolCallCompletedEvent` | `Broadcast` |
| `TOOL_BATCH_COMPLETED` | `tool.batch.completed` | `ToolBatchCompletedEvent` | `Broadcast` |
| `FRONTEND_OUTPUT_DISPLAY` | `frontend.output.display` | `FrontendOutputDisplayEvent` | `Broadcast` |
| `FRONTEND_PRESENTATION` | `frontend.presentation` | `FrontendPresentationEvent` | `Broadcast` |
| `STATUS_BAR_UPDATED` | `status_bar.updated` | `StatusBarUpdatedEvent` | `Broadcast` |
| `ACTIVITY_COMPLETED` | `activity.completed` | `ActivityCompletedEvent` | `Broadcast` |
| `OPERATION_MESSAGE` | `operation.message` | `OperationMessage` | `Broadcast` |
| `MODELS_UPDATED` | `models.updated` | `ModelCatalogUpdatedEvent` | `Broadcast` |

| `hooks` constant | Name | Value type | Error policy |
| :--- | :--- | :--- | :--- |
| `SESSION_BEFORE_TURN` | `session.before_turn` | `TurnInputHookPayload` | `FailFast` |
| `SESSION_AFTER_TURN` | `session.after_turn` | `TurnCompleteHookPayload` | `IsolateAndLog` |
| `AGENT_BEFORE_SUBAGENT_SPAWN` | `agent.before_subagent_spawn` | `SubagentSpawnHookPayload` | `FailFast` |
| `AGENT_AFTER_SUBAGENT_COMPLETE` | `agent.after_subagent_complete` | `SubagentResultHookPayload` | `IsolateAndLog` |
| `LLM_BEFORE_REQUEST` | `llm.before_request` | `LlmRequestHookPayload` | `FailFast` |
| `LLM_AFTER_RESPONSE` | `llm.after_response` | `LlmResponseHookPayload` | `FailFast` |
| `LLM_ON_ERROR` | `llm.on_error` | `LlmErrorHookPayload` | `IsolateAndLog` |
| `TOOL_BEFORE_EXECUTE` | `tool.before_execute` | `ToolExecuteHookPayload` | `FailFast` |
| `TOOL_AFTER_EXECUTE` | `tool.after_execute` | `ToolResultHookPayload` | `FailFast` |
| `TOOL_ON_ERROR` | `tool.on_error` | `ToolErrorHookPayload` | `IsolateAndLog` |
| `FRONTEND_ON_OUTPUT_DISPLAY` | `frontend.on_output_display` | `FrontendOutputHookPayload` | `IsolateAndLog` |

`models.updated` is published under the root `Scope` after a successful per-provider catalog snapshot is committed and readable through `ProviderRegistry`; `generation` identifies that committed snapshot and `count` is its model-row count. Publish no event for failed, cancelled, stale, or superseded discovery. It carries no model IDs, endpoint, headers, credentials, or operation ID; daemon and other consumers receive it only through their existing explicit global event selection, never by matching `provider_id` to a session.
Operation-message semantics (`PROTO-API-03`, `PROTO-API-12`): `operation.message` is one typed, root/global Protocol `Broadcast`, with exact public projection `{ operation_id?, source_id, kind, status, content }` and no session-routing key. `kind` is required, a stable producer-supplied built-in ID from the single canonical list in `PROTO-API-12`, and is never user-controlled. `source_id` is required, stable, opaque trusted origin-instance provenance: examples include `plain:<instance>`, `tui:<instance>`, and `rpc:<connection>` for active clients, and `internal`, `watcher`, `signal`, `tool:<opaque-instance>`, or `agent:<opaque-instance>` when applicable. Trusted ingress/composition assigns it; untrusted request fields, command arguments, and metadata MUST NOT supply or replace it. It never contains a raw `AgentId` or other raw actor ID. Daemon subscription acknowledgement exposes the subscribing connection's own `source_id`; clients may compare locally, but Protocol/EventBus and daemon do not compute `is_self`, compare viewers, or add viewer pronouns. The ID is descriptive only: it grants no origin authorization and is not used to deduplicate, coalesce, or retry messages.

The outer operation owner creates at most one concise, neutral, actionable `message` from its safe typed outcome, naming the safe target and result and including relevant counts, versions, or status when applicable. It excludes private input or values, prompts, raw tool output, raw errors, capabilities, and raw actor IDs; source-specific identity does not change the message contract. The message is independent of actual lifecycle/business events, value-free `activity.completed`, and direct results: none is converted into, suppressed by, or used to duplicate the message. For child/tool execution, the producer owns any safe diagnostic once; it does not republish or reuse model-facing child status as a second user notice. Existing `SubagentResult`, `SubagentCompletedEvent`, tool results supplied to the model, turn answers, and LLM answer-suppression behavior remain unchanged.

Status invalidation authority (`PROTO-API-03`, `CTR-EVT-02`): `StatusBarUpdatedEvent` remains value-free and unchanged. A real runtime attach publishes `StatusBarUpdatedEvent { session_id: Some(attached_session_id), key: None }` under that exact `Session Scope`, in addition to the separate root-scoped live-membership invalidation; an already-live attach no-op emits neither attach invalidation nor `session.created`. On an actual change to the runtime worker's queued-or-running busy boolean, the runtime may publish `StatusBarUpdatedEvent { session_id: Some(session_id), key: Some("session_state") }` under the affected `Session Scope`; it carries no state value and is not gated on a selected template, a watch, or a registered provider. A bar watch may derive a value-free repaint hint from this canonical scoped event but MUST NOT replace it. Existing create, close, metadata, and root-completion lifecycle-to-status bridges remain in force, without duplicate invalidations for the same change. The root/global live-count invalidation remains exactly `StatusBarUpdatedEvent { session_id: None, key: Some("live_session_count") }`, only for observable process-local live-membership changes; it carries no count or session IDs and is not a provider value.
For new live-incarnation status GET/watch correlation only (not legacy `status.updated` routing), accept a session-scoped envelope only when its `scope_id` is the authoritative current `Session Scope` or its existing `scope_lineage` verifies that same scope as the publisher's session ancestor. A bare `SessionId`, metadata equality, event-ID order, or arbitrary descendant `scope_id` is not an incarnation match.
### `PROTO-API-13` — Tool presentation

Add shared `backgrounded` status. It settles the original invocation row as an acknowledgement without final content or callback. Terminal reports have separate stable presentation identities bound to their original execution and task. Live, replay, list, detail and child inspection use the same verified original call, actual result, accepted extra and `Tool::render_result` rules on the report only. Unknown outcomes and invalid provenance never yield a provider frame.


Tool presentation is a display-only projection. The three typed topics in `../../contracts.spec.md` (`CTR-EVT-02`) carry self-contained snapshots. Raw events, model-facing results, hook behavior and feedback ownership remain independent. Presentation never grants authority or changes execution.

Both frontends use `is_root_tool_presentation(owner: Option<&EventOwner>, presentation: &ToolPresentation) -> bool` on live snapshots. Require captured root ownership matching the session and its root agent, matching payload identity, `is_root`, no parent execution and a nonempty execution ID. Independently fence the live session incarnation and envelope lineage. Never infer ownership from lineage length, source strings or payload alone. This process-local check does not change wire or replay data.

| Public shape | Contract |
|:---|:---|
| `ToolPresentation` | Session, agent, turn, call and stable execution IDs, optional parent execution ID, root/child attribution, tool name, title, mode, status, revision, summary, optional content, references, duration in ms when known and truncation. Snake-case wire names. |
| `ToolPresentation.turn_interval` | Optional live-only `TurnInterval` on the last ordered execution of a fully settled managed batch. Never include this field in message metadata. |
| Mode | `inline`, `collapsible`, `stream` and `reference` retain their detail policies. No mode implicitly inserts a raw transcript body. `reference` links to typed detail without repeating its body. Default: generic collapsible with safe name/status fallback. |
| Live child reference | Publish the typed launch link even without a title change. Use the common preview API for authorized latest activity of that exact running child execution. Never copy a bridge body or historical activity into it. |
| Status | Running, succeeded, failed, cancelled or outcome unknown. Revisions increase within one execution; a terminal snapshot seals it. Merge by session and execution, ignore stale/duplicate revisions, never concatenate replacement snapshots. Missing starts are valid. |
| References | A producer can attach a typed child agent ID, resolved only inside the owning session using private inspection. No inferred links from strings, arguments or names. Missing details remain explicitly unavailable. |

`Tool` has optional presentation declaration and execution-with-presentation methods; `ToolExecutor` and `SubagentSpawner` accept optional presentation-aware dispatch through additive methods. Defaults delegate to existing execution unchanged. Pass per-invocation handles explicitly, never through a global current-call slot. Tools can declare title, mode, summary and references, not override identity or authoritative outcome. Provider titles may include a compact display-only request target alongside the original intent. Preserve that title through live updates, background reports and replay. Use safe plain display values, not ANSI or executable markup. The shared zero-I/O projection owns merging, compact metadata, summary/detail selection and ordered history conversion.

Reserve `DialogMessage.extra.tool_presentation` on tool messages for versioned display metadata only. Never copy the canonical output, arguments or provider context into it. Omit this key from model-facing requests, continuation fingerprints and cache identity. Unknown, missing or invalid metadata uses generic projection in message order with a stable session-local legacy identity; never parse result text. Preserve unrelated metadata. The controller exposes optional session-bound tool list and detail reads (default unsupported), including in-flight snapshots and settled history. Bound pages, previews and detail reads, distinguish unsupported from empty, and avoid taking an active turn's lease recursively.

Wire v1: `ToolPresentation` has `session_id: SessionId`, `agent_id: AgentId`, `turn_id: TurnId`, `execution_id, call_id, name, title, summary: String`, `is_root, truncated: bool`, `revision: u64`, `mode: ToolPresentationMode`, `status: ToolPresentationStatus`, `references: Vec<ToolReference>` (tagged by kind, subagent with child_agent_id), optional `parent_execution_id, content: String` and optional `duration_ms: u64`. Omit absent optional fields. Use snake_case enum tags. Metadata v1 stores the same snapshot minus content with version 1. Runtime alone authors the reserved key (`PROTO-API-01`). Reference detail never reprints the canonical bridge body. Legacy IDs and cursors bind to the validated view, never a bare offset after history removal.

Protocol owns `tool_invocation_execution_id(record_id: &str, iteration: u32, position: usize) -> String` and `parse_tool_invocation_execution_id(id: &str) -> Option<(&str, u32, usize)>`. Managed invocations use `tool:<UTF-8 byte length>:<record_id>:<iteration>:<zero-based position>` with canonical unsigned decimal numbers. Record IDs are nonempty and may contain colons. Reject malformed, overflowing, noncanonical and unrelated IDs. Within the same owner and execution, order an iteration's invocations by position before grouping reports and placing its footer. Preserve existing order for opaque IDs. All producers and consumers use this codec; daemon forwards the unchanged IDs.

`ToolPresentation.consumed_report_execution_ids: Vec<String>` (omit when empty, missing defaults empty) carries the ordered report presentation identities from a successfully settled wait. Persist them in runtime-owned compact presentation metadata and preserve on replay. Never accept provider-authored links, send them to the model or use them for request identity.

**Confirmed failures**: In every mode, including `reference`, a failed invocation with a matching error result shows a bounded, terminal-safe single-line reason in its summary. A status label alone is insufficient when a reason exists. Explicit detail pages expose the full stored error under existing output bounds. This error is distinct from a successful bridge body. Preserve typed links; no tool-name exceptions or duplicate feedback. Cancellation, unknown outcomes and missing results do not authorize invented reasons.
An inline view showing the same reason in its visible result body omits that duplicate from the header. Keep the reason in the shared summary for views without that visible detail. Use meaningful provider titles and summaries only; a missing title needs no additional display label beyond the tool name.

Use the same projection for live, list, replay and child inspection. Derive the reason from the corresponding canonical error, including legacy status-only summaries. Do not persist an additional copy of the error or include the full body in notifications. The Markdown callback rules are unchanged.

Add object-safe `Tool::presentation` and `execute_presented`, `ToolExecutor::execute_batch_presented` with input-aligned handles, and `SubagentSpawner::run_subagent_presented` retaining captured policy. Execution defaults forward unchanged; undeclared tools use generic projection. `SessionController::list_tool_presentations` and `view_tool_presentation` return optional pages and details (default unsupported). Pages contain `items` in invocation order and optional `next_cursor`; details contain `presentation` and optional `next_offset`. List limits 1–100 (default 50); UTF-8 byte offsets and limits 1–16384 for detail (offset defaults to zero, limit to 16384). Reject stale or invalid cursors and split code points; bound live previews to 4096 bytes.

**Provider display (`PROTO-API-04/13`)**. `ToolPresentation.preview: Option<ToolPreview>` and `result_markdown: Option<String>` are additive display fields. Omit absent values and accept legacy absence. Neither belongs in metadata, history, model input, hooks or cache identity. Lists remain body-free; events, authorized child inspection and detail expose the same live or final display data. Never forward raw argument objects. A provider may project intentionally visible content from the original request, explicitly labelled as requested content when rewritten.
`ToolResultDisplay` groups `markdown: String`, `max_lines: Option<NonZeroU16>` and `header_suffix: Option<String>`. Expose the latter two on `ToolPresentation` as optional `result_max_lines` and `result_header_suffix`; the suffix is terminal-safe single-line plain text (at most 256 UTF-8 bytes) and may stand alone with empty Markdown. Preserve the line hint only with Markdown. It is advisory for clients, never a server-side line cut. Body-free lists omit the callback display fields. `hook_rewritten: bool` defaults false and is omitted when false. Retain this flag in compact metadata and background report provenance for replay; never retain additional payload copies to reconstruct hook edits.

`ToolPresentationHandle::set_preview(Option<ToolPreview>)` replaces or clears an invocation's transient live preview. `ToolPreview` contains `title`, `message` (plain text), `max_lines` (1–32 visual rows) and `kind` (`status`, `thinking`, `answer`, `tool`) for visibility. Keep the title prefix and message tail within the existing 4096-byte UTF-8 budget. Suppress unchanged or sealed updates. Publish revisioned replacements, never synthetic raw chunks. Clear on settlement, cancellation or ownership loss.

Clients use different colors for title and message. Prioritize the single-line title, truncating its end with an ellipsis only if necessary. Keep the latest message rows after wrapping within the provider's line budget, marking a clipped beginning with an ellipsis. Insert `: ` only between a visible title and actual visible message text. If no message text fits, show only the title. Apply these rules at the client's width, not at the producing terminal's width.

`ToolPresentationHandle::submit_extra(&self, extra: serde_json::Map<String, serde_json::Value>) -> CoreResult<()>` accepts one structured provider observation object per invocation, at most 16 KiB as compact JSON. Reject duplicate, late and oversized submissions without replacing accepted data. Close submission at execution return or cancellation. Only an actual confirmed result may retain extra. Discard it on unobserved, malformed, rejected or unknown outcomes.

`Tool::render_result(&self, call: &ToolCallRequest, result: &ToolCallResult, extra: Option<&serde_json::Map<String, serde_json::Value>>, hook_rewritten: bool) -> Option<ToolResultDisplay>` is an object-safe, deterministic display-only callback defaulting to `None`. After hooks, output limits and batch identity validation, the unique invocation owner freezes the result and extra before calling the captured provider once outside locks. Supply the original assistant call and the framework's rewrite flag from the same invocation, including for background reports and replay (legacy absence means false). Neither preview capture nor provisional completion may render. Callback failure never changes execution.

Persist only the accepted object as optional `DialogMessage.extra.tool_presentation.provider_extra` alongside the matching canonical tool result. It is storage metadata, not conversation content. Keep it out of LLM input, hooks, raw events, presentation DTOs, token accounting, continuation fingerprints and cache identity. Tools MUST NOT use extra, background report data, checkpoints or other tool storage to persist presentation content. This includes rendered Markdown, ANSI styling, preformatted diffs, labels, separators and other layout fragments, even inside structured fields. Persist only bounded semantic observations needed for reconstruction. Generate all formatting in `render_result`. Source text and individual diagnostic facts remain verbatim data even when they contain markup. Preserve the canonical call, actual model result and required framework metadata; never duplicate or repurpose them as a display cache. On replay, resolve the corresponding visible provider and pair by ordered assistant batch, position and identity, never a global call ID. Supply the same saved extra, or `None` for legacy absence. Missing or ambiguous provenance, unknown outcomes, unavailable providers or empty returns produce no frame. Never re-execute tools. Reference bridge output is excluded. Preserve raw detail access separately.

Record the provider's optional stable `Tool::display_id(&self) -> Option<&str>` and final display eligibility in compact metadata, never in presentation DTOs. Only confirmed matching provider outcomes (including real errors) qualify. Validate the entire ordered batch and session, call and tool attribution before callbacks. A valid unknown outcome suppresses only its own frame. Never pass saved extra without a matching stable provider ID. Omit unverifiable or mismatched frames. Malformed private fields must not disable reference redaction. Strip private extra from frontend replay copies after projection; preserve stored messages.

Limit rendered Markdown to 64 KiB including an explicit omission marker at a UTF-8 boundary, identical for live and restored displays. Detail renders only its requested invocation. Close preview writes and clear with a replacement or terminal snapshot when the invocation ends. Only the authoritative owner may supply terminal presentation state.

Render a nonempty callback result as Markdown directly below its tool, within a four-sided frame spanning the transcript width, with one space inside each vertical border where space permits. Embed the tool header in the top edge with the corner replacing the status glyph. Preserve status information and apply terminal safety and visibility controls. Do not frame tools without a result. These are shared client rules, including daemon clients, live views and restored sessions.


For an executable raw schema, registration must establish that projecting the `PROTO-API-04` framework fields preserves all otherwise valid tool argument maps with any legal framework inputs. Reject schemas that cannot be proved safe with a diagnostic naming the offending keyword and location. Preserve compatible per-property constraints and safe local references. This also applies when resampling dynamic definitions; do not weaken validation or advertise an unusable control.

Use the invocation description as the presentation title when no distinct provider title exists. Retain meaningful provider identities such as subagent names. Keep error reasons independent of this title. Persist resolved presentation and background metadata as before; replay does not revalidate historical arguments against a newer schema.

Tool results and background reports follow `CTR-INV-12` for reusable references.
Acceptance: round-trip all modes, reject invalid linkage, deduplicate out-of-order updates, preserve legacy results and model input, and keep parallel, nested and repeated call IDs distinct.

### `PROTO-API-04` — Tools and registry visibility

`ShellPolicy` carries the effective ordered operation rules, default action and startup selection from `TOOL-API-02`. `FilePolicy` captures ordered access rules from `TOOL-API-02`. Child policies inherit the captured parent policy; a child cannot substitute its own execution rules. `allowed_tools` may exclude `shell` entirely. No prompt, approval, executable handle or IPC endpoint belongs in persisted policy.

`ApprovalBroker` is an in-memory rendezvous, not a broadcast event. A frontend registers for interactive requests before execution. Route a pending operation to one eligible live responder for its session; concurrent requests remain independently identifiable. Requests carry a fresh single-use ID, session, agent, turn and call identities, a description and an `operation` object tagged by `type` (`shell`, `file` or `virtual_file`). Shell operations include kind, expanded target, args and cwd. File operations carry `action` (`read`, `write`, `edit`), `workspace_root`, `path`, `resolved_path`, and for moves `destination` and `resolved_destination`. Bind decisions to that exact operation and resolved paths; approval does not override a narrower inherited boundary. The responder grants or denies that operation only. Require matching responder ownership and request identity, reject stale/duplicate responses, and retire pending state on cancellation, timeout, disconnect or shutdown. Missing approval capability, delivery failure or loss of the owner denies the operation. Never treat loss as approval, replay grants, or expose approval traffic as model or transcript content.
Each shell operation also carries required strings `command` (the complete original shell source submitted for execution, before expansion) and `shell_type` (the executing shell dialect). These fields provide display context, not a grant for other operations in the same command. Preserve the original text including whitespace and line breaks.
The approval also carries the required `description: String` of the operation. It expresses intent only and never substitutes for source or the expanded operation.
An explicit denial may carry nonblank `what_to_do_instead` text. Reject advice with an allow decision. Only an explicit decision can supply advice. Relay it to the parent tool as user feedback, never to the worker or as a separate injection.
`ApprovalDecision::Deny(Option<String>)` denotes an explicit responder rejection only. Automatic refusal returns `Unavailable(ApprovalUnavailable)` with the actual cause: `NoResponder`, `Disconnected`, `Unsubscribed`, `SessionClosed`, `Shutdown` or `DeliveryFailed`. Preserve that cause from the first terminal transition. Do not attribute lifecycle cleanup or channel loss to user intent. Cancellation and timeout of the caller remain distinct from a decision.

Virtual file approvals use `ApprovalOperation::VirtualFile { action: FileOperation, path: String, destination: Option<String> }`, serialized with `type: "virtual_file"` and the existing snake_case action. Paths are complete virtual URIs; destination is present only for a same-prefix move. Resolve and pin one provider instance before waiting, and bind the pending approval internally to that instance, caller, operation and exact paths. After the response revalidate trusted caller identity and cancellation; never look up the prefix again or transfer the grant to another instance. For a move, evaluate both endpoint rules first: any `Deny` fails without approval or provider access; otherwise any `Ask` produces one request containing both endpoints. Existing approval decisions, routing, denial advice and unavailable causes apply unchanged.

Reserve top-level `description` and `bgtask` across all exposed tools. Reject conflicting registrations and dynamic definitions. Project both consistently into generated and raw schemas. `Tool::requires_description(&self) -> bool` defaults to false. A supplied description is a nonblank single-line phrase of at most 32 Unicode scalar values. Instruct the model to describe intent briefly, without commentary or repeating the command. Reject invalid input before effects with actionable guidance. This field is independent of the tool definition's own documentation.

Validate framework fields separately from the tool's arguments, including after hook rewrites. Never forward `bgtask` to tools. Only tools declaring a required description receive that validated top-level field alongside their normalized arguments; do not add it to other providers' execution arguments. Retain the original call description for presentation, background identity and replay. Approval uses the description paired with the effective command.

Optional `bgtask` allows only optional nonblank `id`, `mode` (`auto` default, `foreground`, `background`) and `policy` (`always` default, `on_failure`, `never`). Reject unknown options including nested `description`. Omission uses auto. Resolve the background description from the top-level phrase, otherwise the invocation summary or tool name. Keep resolved descriptions in stored tasks, acknowledgements and reports. The scoped background service owns atomic admission, transfer of the running invocation, lookup, cancellation and completion notifications. No implementation-specific sibling service is required.

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `ParamType` (enum) · Wire | `String`; `Integer`; `Number`; `Boolean`; `Array`; `Object` | `snake_case` variants. |
| `ParameterSpec` · Wire | `name: String`; `description: String`; `param_type: ParamType`; `required: bool`; `default: Option<Value>` |  |
| `ToolDefinition` · Wire | `name: String`; `description: String`; `parameters: Vec<ParameterSpec>`; `raw_json_schema: Option<Value>` (omit) | `raw_json_schema`: Optional raw JSON Schema override for complex nested parameters. |
| `ToolDefinitionError` (enum) | `InvalidDefinition`; `InvalidArguments` |  |
| `ToolVisibility` (enum) | `Visible`; `Hidden` | Only visible tools participate in future lookups. Hiding preserves registration and existing calls (`PROTO-INV-03`). |
| `ToolReservation` | Opaque | Cloneable registry-lifetime reservation. |
| `ToolRegistry` | Opaque | Thread-safe tool registry with a default constructor. |

`ToolDefinitionError` implements `Display` and `std::error::Error`.

**`ToolDefinition`**

| Signature | Contract |
| :--- | :--- |
| `validate(&self) -> Result<(), ToolDefinitionError>` | Validates this descriptor and its defaults without parsing caller-supplied arguments. |
| `normalize_arguments(&self, arguments: serde_json::Map<String, Value>) -> Result<serde_json::Map<String, Value>, ToolDefinitionError>` | Validates this descriptor, normalizes the owned input, and validates supplied and injected values. |

**`Tool`** (trait, `Send + Sync`)

| Signature | Contract |
| :--- | :--- |
| `definition(&self) -> ToolDefinition` |  |
| `definition_scoped(&self, scope: &Scope) -> ToolDefinition` | Defaults to `definition()`; never retain the caller scope. |
| `async execute(&self, scope: &Scope, workspace_policy: &WorkspacePolicy, args: serde_json::Map<String, Value>) -> CoreResult<String>` | Executes the tool. `workspace_policy` is the caller-captured effective policy snapshot for this call, supplied explicitly by the executor; the `Scope` remains the source from which that live policy was captured and the source for cancellation, agent context, turn state, and services, but the snapshot itself is passed separately rather than read again here. |
| `output_is_error(&self, output: &str) -> bool` | Defaults to `false`. The executor invokes it on successful `execute` output to set `ToolCallResult.is_error`; the virtual-aware file tool classifies its structured failure and partial outcomes using trusted execution provenance, not the output's appearance. Existing `Err` handling remains unchanged. |
| `output_truncated(&self, output: &str) -> bool` | Defaults to `false`. The executor combines this with its own truncation flag; virtual envelopes use trusted execution provenance. |
| `preserve_output(&self, output: &str) -> bool` | Defaults to `false`. When true, the executor does not byte-truncate that output; virtual envelopes require trusted execution provenance, not a JSON-shaped string alone. |


#### Virtual file service (`PROTO-API-04`)

`VirtualFileRegistry` is a thread-safe, dynamically mutable host registry exposed as the typed root `Arc<VirtualFileRegistry>` service. The first participating extension obtains the canonical root instance through `Scope::get_or_init_service` during `init`, including plugin-only compositions; never shadow it on a child scope. Registration and removal are available after initialization. Registry operations perform no provider I/O and never hold a registry lock while calling a provider.

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `VirtualFileRegistry` | Opaque | `new() -> Self`; `register(&self, prefix: &str, provider: Arc<dyn VirtualFileProvider>) -> CoreResult<VirtualFileRegistration>`; `unregister(&self, registration: &VirtualFileRegistration) -> CoreResult<()>`; `get(&self, prefix: &str) -> Option<VirtualFileProviderHandle>`. Registration is atomic and never replaces a provider. |
| `VirtualFileRegistration` | Opaque, cloneable | Bound to its registry and one registration generation; only this capability can unregister that generation. Dropping it does not unregister. A foreign, stale or already removed token fails without mutation, including after prefix reuse. |
| `VirtualFileProviderHandle` | Opaque, cloneable | Pins `Arc<dyn VirtualFileProvider>` and a `VirtualFileInstanceId`; exposes `provider(&self) -> &Arc<dyn VirtualFileProvider>` and `instance_id(&self) -> VirtualFileInstanceId`. Existing handles remain usable after unregister. |
| `VirtualFileInstanceId` | Opaque, cloneable, equality- and hash-comparable | Unique to one registration instance and never reused during the process lifetime, including across registries and prefix reuse; not a provider-supplied version or persistent identity. |
| `VirtualFileRequest` | `agent: AgentContextState`; `turn: TurnState`; `intent: FileOperation`; `path: String` | Construct from trusted caller scope state, not tool arguments; require matching session and agent identities and fail closed if context is missing or inconsistent. `intent` is the original `Read`, `Write`, or `Edit` operation and remains unchanged across preimage read and commit; there is no `operation` alias. `path` is the exact nonempty opaque suffix after `://`. Use for every provider read and commit, including an edit preimage. |
| `VirtualFileVersion` | Opaque provider-defined `String` newtype | Equality token, not an ordering or content hash; preserve verbatim. |
| `VirtualFileSnapshot` | `text: String`; `version: VirtualFileVersion`; `feedback: Option<VirtualFileFeedback>` | Complete provider text and its version, not a rendered edit or diff. Feedback on an edit preimage is internal and never exposed. |
| `VirtualFileFeedback` · Wire | `message: Option<String>` (omit); `data: Option<Value>` (omit); `warnings: Vec<String>` (omit); `suggestions: Vec<String>` (omit) | Supports `Default`, with absent options and empty vectors. Provider-supplied optional feedback; omit the entire object when all fields are absent or empty. |
| `VirtualFileExpected` | `Missing`; `Version(VirtualFileVersion)` | Explicit absence or exact observed version, for conditional commit. |
| `VirtualFileChange` | `Put { text: String }`; `Delete`; `Move { destination: String, destination_expected: VirtualFileExpected, text: String }` | `destination` is the exact nonempty opaque suffix under the same prefix; `text` is the editor's final staged text. Move atomically checks source and destination expectations, writes that text to destination and deletes source, or changes neither. |
| `VirtualFileCommit` | `expected: VirtualFileExpected`; `change: VirtualFileChange` | Session editor supplies the final text or operation, not edit instructions. |
| `VirtualFileCommitResult` | `version: Option<VirtualFileVersion>`; `actual_text: Option<String>`; `feedback: Option<VirtualFileFeedback>` | New version for a put or move; `None` for delete. `actual_text`, when present for a put or move, is the exact persisted text for that returned version; `None` means unchanged from submitted text. Delete has no `actual_text`. |
| `VirtualFileRule` · Wire | `path: String`; `operation: Option<FileOperation>` (omit); `action: FileAction` | Complete virtual URI; exact path match, ASCII-case-insensitive prefix. Missing operation matches all operations. |
| `VirtualFilePolicy` · Wire | `rules: Vec<VirtualFileRule>` (default) | Ordered, first match wins; no match denies. Empty policy is the default. |

Invalid or reserved prefixes and duplicate registrations return `CoreError::External` with fixed value-free diagnostics; foreign, stale or removed registration tokens do likewise. No failure mutates the registry. Provider read and commit failures propagate through their existing `CoreResult` error path; a version mismatch is an error and never a successful commit. No new `CoreError` variant is required.

**`VirtualFileProvider`** (trait, `Send + Sync`)

| Signature | Contract |
| :--- | :--- |
| `async read(&self, request: &VirtualFileRequest) -> CoreResult<Option<VirtualFileSnapshot>>` | Return `None` only for a missing path. Preserve the original requested `intent`, including `Edit` for preimage reads and subsequent commit. |
| `async commit(&self, request: &VirtualFileRequest, commit: VirtualFileCommit) -> CoreResult<VirtualFileCommitResult>` | Atomically compare every expectation and apply the final result, or fail without mutation on mismatch. Never interpret edit instructions. |

A prefix uses ASCII URI scheme syntax: initial letter followed by letters, digits, `+`, `-` or `.`; matching and uniqueness are ASCII-case-insensitive. Reserve all one-letter schemes as well as `file`, `http`, `https`, `ftp`, `ftps`, `ws`, `wss`, `ssh`, `sftp`, `data`, and `mailto`; reject them at registration and in policy rules. Valid unregistered prefixes are allowed in policy rules. Parse targets before converting to `PathBuf`: Windows drive paths take precedence, so `C://x` is an OS path, not a virtual URI. A `prefix://path` with nonempty suffix selects only the virtual domain, even if unregistered or denied; it never falls back to disk. Other empty or malformed virtual URI candidates fail rather than becoming disk paths. Ordinary OS paths retain existing behavior. The opaque suffix is never normalized, decoded, or treated as a filesystem path.

`WorkspacePolicy::narrow` retains the parent virtual policy unchanged, ignoring any requested replacement, like its file policy. Evaluate virtual authorization independently of disk rules and workspace-root permissions; use the captured policy and existing approval mechanism before provider access. A pure virtual call does not canonicalize or require a disk workspace; in a mixed call disk boundary failures belong to disk targets, not independent virtual targets. A move requires authorization of both endpoints; cross-prefix and virtual/disk moves are rejected before effects. Independent edits may span providers and disk, with per-target results rather than a global transaction.

Virtual hashline read credits and tags bind to the pinned `VirtualFileInstanceId`, ASCII-normalized prefix and exact opaque suffix. Unregister and re-register produces a new instance identity: neither a reused path nor an equal provider version transfers old credits or tags to it.

#### Model-visible virtual results (`PROTO-API-04`)

Any file-tool call involving a virtual target, including a mixed call, returns a JSON object in `ToolCallResult.output`: `{"status":"success"|"failure"|"partial","results":[{"path":string,"status":"success"|"failure","output":string|null,"error":string|null,"truncated":boolean}]}`. Results are ordered by target and include disk targets in mixed calls; each target has exactly one outcome, with `error` non-null only on failure. Overall `success` means all succeeded, `failure` means none succeeded, and `partial` means both; set `ToolCallResult.is_error` for failure or partial. Set its `truncated` when any result is truncated. Bound variable content before serialization, retaining valid JSON and truthful per-target outcomes; never byte-truncate serialized JSON. Disk-only calls preserve their existing output and error behavior. This result contract does not change `Tool::execute`'s signature.

Each successful explicit virtual read or successful virtual commit may additionally include `feedback` in its corresponding `results[]` entry, using the `VirtualFileFeedback` wire shape above. Omit absent or empty feedback, including on disk results and failures; for a move attach commit feedback only to the destination. Never expose edit-preimage feedback or automatically echo `actual_text`. Provider feedback is not file content and never supplies hashline credit. Hooks cannot forge or alter provider feedback: validate replacements against the actual provider feedback and retain the original envelope if inconsistent.

For a successful virtual put or move, the returned `actual_text` when present, otherwise the submitted text, is authoritative for the returned version: use it for write byte counts and edit display, diff, snapshots and credit, never stale staged text. This requires no additional provider calls. Disk behavior is unchanged.

Budget feedback by serialized UTF-8 bytes as part of the existing envelope budget. If a feedback object does not fit, drop it atomically rather than truncating any of its fields, and mark that result and the outer result truncated. Apply the same rule after hook replacement; preserve valid JSON and truthful outcomes.

The virtual-aware file tool returns the structured envelope as `Ok(String)` even for per-target failures, and overrides `output_is_error`, `output_truncated` and `preserve_output` for that envelope. The executor identifies this outcome by trusted invocation provenance that records actual virtual dispatch and a returned result, never by parsing a string that merely resembles an envelope. Disk-only calls retain their prior path even if their content resembles this JSON. Framework pre-rejection, cancellation and timeouts without a confirmed result keep their existing paths and never fabricate target failures.

At final delivery after `tool.after_execute` and before the completion event, validate any hook replacement against the original envelope's target identities and actual statuses. Reject a malformed or inconsistent replacement and retain the original envelope. Budget variable content by serialized UTF-8 byte length, reserialize valid JSON and recompute both result and outer truncation flags and `is_error`; never byte-truncate serialized JSON. If fixed metadata alone exceeds the limit, retain all identities and statuses even above the limit, omit variable output/error details as `null` and set their `truncated` flags. Hashline credit is calculated only from complete lines of final decoded `results[].output`, never from the JSON wrapper.
**`ToolRegistry`**

| Signature | Contract |
| :--- | :--- |
| `new() -> Self` | Construct an empty registry. |
| `reserve(&self, name: &str) -> CoreResult<ToolReservation>` | Claim an unused name exclusively for the registry lifetime; never overwrite. |
| `register(&self, tool: Arc<dyn Tool>) -> CoreResult<()>` | Register an unreserved visible tool. Invalid definitions return value-free `CoreError::External` (`PROTO-INV-03`). |
| `register_reserved(&self, reservation: &ToolReservation, tool: Arc<dyn Tool>, visibility: ToolVisibility) -> CoreResult<()>` | Bind the sole callable to its matching reservation; same validation and failure rules. |
| `set_visibility(&self, reservation: &ToolReservation, visibility: ToolVisibility) -> CoreResult<()>` | Require a local reservation with a callable. Affect only future lookups. |
| `set_visibility_batch(&self, updates: &[(&ToolReservation, ToolVisibility)]) -> CoreResult<()>` | Atomic for concurrent readers. Reject foreign, unbound or duplicate names without changing visibility. Empty input is a no-op. Returned handles and active calls are unaffected. |
| `is_registered(&self, name: &str) -> bool` | Whether `name` has a callable registration, regardless of visibility. |
| `is_reserved(&self, name: &str) -> bool` | Whether `name` is reserved, regardless of whether it has a callable registration. |
| `get(&self, name: &str) -> Option<Arc<dyn Tool>>` | Visible, valid and name-matching only. |
| `get_with_definition(&self, name: &str) -> Option<(Arc<dyn Tool>, ToolDefinition)>` | Same filter; return the handle with its exact sampled definition, validated outside registry locks. |
| `list(&self) -> Vec<String>` | Matching names in ascending order. |
| `definitions(&self, allowlist: Option<&[String]>) -> Vec<ToolDefinition>` | Current matching definitions, restricted by the optional allowlist. |
| `get_with_definition_scoped(&self, scope: &Scope, name: &str) -> Option<(Arc<dyn Tool>, ToolDefinition)>` | Same return and validity rules as `get_with_definition`, sampling `definition_scoped` once. |
| `definitions_scoped(&self, scope: &Scope, allowlist: Option<&[String]>) -> Vec<ToolDefinition>` | Scoped equivalent of `definitions` including filtering and projection. |

**`ToolExecutor`** (trait, `Send + Sync`)

`rcode-tool-runtime` executes batches under the caller’s scope. Capture the narrowed workspace policy from that scope for each call and pass the snapshot explicitly to `Tool::execute`, not via `Scope`. The scope also supplies agent context, cancellation and ancestry. `tool.batch.*` events are observational.

- `async execute_batch(&self, scope: &Scope, batch_id: String, calls: Vec<ToolCallRequest>) -> CoreResult<Vec<ToolCallResult>>`

#### Reservation and validation rules

Reservation/visibility error and ownership semantics (`PROTO-API-04`, `PROTO-INV-03`): duplicate name/reservation failures (including duplicate names within one batch) use the existing `CoreError::DuplicateService` / `CoreError::External` contract; foreign-reservation, definition-name-mismatch, invalid-definition registration, and reservation-only `set_visibility`/`set_visibility_batch` failures use `CoreError::External` with fixed value-free diagnostics. No new `CoreError` variant is introduced, and failures MUST NOT overwrite, alias, or evict an existing reservation/registration. A `ToolReservation` is meaningful only to the registry that created it; dropping or cloning the handle never releases the reservation, which lives for the registry's lifetime. A reservation-only name is not a registration (`is_registered` is `false`, and `get`/`list`/`definitions` ignore it). A hidden callable registration is a registration (`is_registered` is `true`) but is invisible to `get`/`list`/`definitions` until set to `ToolVisibility::Visible`. `set_visibility` is the one-entry case of `set_visibility_batch` and follows the same validate-all-before-commit and atomicity contract. `list` and `definitions` MUST derive registry membership and visibility from one read snapshot, then sample and validate each current dynamic definition outside registry locks; no registry lock is held while calling `Tool::definition` or validating a schema. A single result never mixes pre-batch and post-batch visibility; an empty batch is a no-op.

`keys::TOOL_PRIMARY_MODEL` (`tool.primary_model`) carries the first ordered `ModelSpec` after role, session and explicit selection or recovery but before request hooks, dispatch, retries and fallback including provider and thinking level. Use it alongside inherited agent identity and session settings for scoped definition discovery and execution. Preserve all ordinary lock, name, visibility and validation rules; no mutation of shared definitions. Unscoped registration and lookup remain available.


Executable definition validation (`PROTO-API-04`): `ToolDefinitionError::{InvalidDefinition, InvalidArguments}` has fixed value-free display text and carries no schema, argument, or caller values. `ToolDefinition::validate` checks a non-empty tool name, unique non-empty parameter names, and each declared default against its `ParamType` and applicable schema constraints. `normalize_arguments` validates the same `ToolDefinition` snapshot and normalizes the owned caller map in one operation: it checks every required parameter against the original map before inserting defaults, injects defaults only for omitted optional parameters, and validates every supplied and injected value against `ParamType` and all applicable recursive schema constraints. A missing required field fails even if a default is declared. Invalid definitions return `InvalidDefinition`; malformed or disallowed arguments return `InvalidArguments`. Actual caller-supplied values are validated only at invocation, not parsed or cached during registration or discovery.

`raw_json_schema`, when present on an executable `ToolDefinition`, is validated as standard JSON Schema Draft 2020-12 using an explicitly selected dialect and offline validation. `$schema`, when present, MUST be exactly `https://json-schema.org/draft/2020-12/schema`; other dialects and unknown or unsupported required vocabularies are invalid, and unknown extension vocabularies do not grant validation semantics. `format` remains the Draft 2020-12 annotation by default. Every `$ref` and `$dynamicRef` MUST be fragment-only and resolve within that schema; external resources, custom registries/retrievers, network access, and filesystem lookup are forbidden. The root schema MUST describe an object whose `properties` names match `parameters` exactly, with each property's declared top-level `type` matching its `ParamType` and the root `required` set matching exactly the parameters marked required. Without `raw_json_schema`, the schema is derived from `parameters` and rejects unknown keys. With a raw schema, unknown keys remain rejected unless the root schema explicitly allows additional properties; any admitted additional values are recursively validated. Raw schemas are forwarded verbatim and are never rewritten.

These definition rules apply to executable `ToolRegistry` registrations and the validation helpers, not to provider-only `LlmRequest.tools` DTOs: provider-only definitions retain raw serde/pass-through behavior and are neither executed nor exposed through the registry.

### `PROTO-API-05` — Providers, discovery and cache

Defines the root-scoped provider, catalog, quota and routing contracts without coupling to an extension implementation.

#### Requests and streams

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `LlmRequest` · Wire | `provider: String`; `model: String`; `system_prompt: Option<String>`; `messages: Vec<DialogMessage>`; `tools: Vec<ToolDefinition>`; `temperature: Option<f32>`; `max_tokens: Option<u32>`; `timeout_ms: Option<u64>`; `streaming_timeout_ms: Option<u64>` (omit); `max_retries: Option<u32>`; `thinking_level: Option<ThinkingLevel>` (omit); `extra: serde_json::Map<String, Value>` (omit) |  |
| `LlmResponse` · Wire | `message: DialogMessage`; `finish_reason: FinishReason`; `usage: TokenUsage`; `request_output_duration_ns: Option<std::num::NonZeroU64>` (omit); `extra: serde_json::Map<String, Value>` (omit) | `request_output_duration_ns`: Positive monotonic duration of the successful streamed HTTP request attempt; absent otherwise. |
| `LlmStreamEvent` (enum) | `TextDelta(String)`; `ThinkingDelta(String)`; `Completed(LlmResponse)` | `TextDelta`: Incremental answer text only. `ThinkingDelta`: Explicitly identified readable provider thinking, not answer text. |

- `type LlmEventStream = std::pin::Pin<Box<dyn futures_core::Stream<Item = CoreResult<LlmStreamEvent>> + Send>>` — Async stream returned by `LlmProvider::stream` (no synchronous callback impedance mismatch).
- Streaming providers own transport timing: one request deadline through the first nonempty response body bytes, then independent `streaming_timeout_ms` idle intervals reset by nonempty data (including partial frames and heartbeats), never headers or empty reads. For non-byte sources use equivalent incoming provider data. Absent idle timeout inherits the effective request timeout; zero disables the corresponding deadline. Do not encode transport activity as model output.

#### Model discovery

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `ProviderModelInfo` · Wire | `id: String`; `display_name: Option<String>` (omit); `context_window: Option<u64>` (omit); `max_output_tokens: Option<u64>` (omit); `thinking_levels: Option<Vec<ThinkingLevel>>` (omit); `vision: Option<bool>` (omit); `tool_calling: Option<bool>` (omit) | Reject unknown fields. One allowlisted, safe model description returned by a provider or supplied as a manual row. `id`: Exact nonempty provider model identifier; catalog presence is not an inference whitelist. |
| `ModelCatalogStatus` (enum) · Wire | `Loading`; `Unsupported`; `Failed`; `Stale`; `Available`; `ManualOnly` | `snake_case` variants. |
| `ProviderModelCatalog` · Wire | `provider_id: String`; `status: ModelCatalogStatus`; `generation: Option<u64>` (omit); `models: Vec<ProviderModelInfo>`; `refreshed_at_ms: Option<u64>` | Reject unknown fields. Exact instance ID; missing generation means no commit. `Available` permits an empty model list. Refresh time is Unix ms of the last success. |
| `ModelCatalogSnapshot` · Wire | `providers: Vec<ProviderModelCatalog>` | Reject unknown fields. Supports `Default`. `providers`: Enabled provider instances, sorted by exact `provider_id`. |

#### Prompt-cache records and capabilities

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `PromptCacheBinding` · Wire | `version: u32`; `digest: String` | Reject unknown fields. Versioned opaque cache-routing identity; `digest` is 64 lowercase hexadecimal SHA-256 digits. |
| `PromptCacheStrategy` (enum) · Wire | `OpenaiResponses { affinity: String }`, `AnthropicMessagesAuto`, `Implicit` | Reject unknown fields. Tag: `kind`. `snake_case` variants. Closed cache behavior metadata. It contains no prompt, native payload, or remote cache ID. `affinity` is opaque and stable: 64 lowercase hexadecimal SHA-256 digits. |
| `PromptCacheCandidate` · Wire | `version: u32`; `binding: PromptCacheBinding`; `strategy: PromptCacheStrategy` | Reject unknown fields. A validated cache candidate returned out of band by a provider attempt. |
| `SessionPromptCache` · Wire | `version: u32`; `binding: PromptCacheBinding`; `strategy: PromptCacheStrategy`; `usage: Option<TokenMeasurements>` (omit) | Reject unknown fields. One per-agent cache record. `agent_id` is the lease-method key, not duplicated here. |
| `PromptCacheContext` | Opaque | Cloneable invocation-only cache context. Debug output must not expose records or seed. |
| `LlmPromptCacheResponse` | `response: LlmResponse`; `candidate: Option<PromptCacheCandidate>` | A normal response and its separate optional cache candidate. |
| `PromptCacheStreamCandidate` | Opaque | Invocation-only candidate requiring approval by the producing stream. |
| `PromptCacheStreamApproval` | Opaque | Non-serializable approval capability bound to one stream. |
| `LlmPromptCacheStream` | `stream: LlmEventStream`; `candidate: Option<PromptCacheStreamCandidate>` | The ordinary stream and its separate optional candidate; the candidate is usable only if that stream yields an accepted terminal `Completed` response. |

**`PromptCacheContext`**

| Signature | Contract |
| :--- | :--- |
| `new(records: Vec<SessionPromptCache>, seed: [u8; 32]) -> Self` |  |
| `records(&self) -> &[SessionPromptCache]` |  |
| `into_records(self) -> Vec<SessionPromptCache>` | Recovers the owned records after a provider call without cloning them. |
| `opaque_seed(&self) -> &[u8; 32]` | Per-execution opaque random seed; never persisted or exposed to hooks/events. |

**`From<PromptCacheCandidate> for PromptCacheStreamCandidate`**

| Signature | Contract |
| :--- | :--- |
| `from(candidate: PromptCacheCandidate) -> Self` | Wraps an ordinary candidate already known valid by the provider as approved. |

**`PromptCacheStreamCandidate`**

| Signature | Contract |
| :--- | :--- |
| `deferred(candidate: PromptCacheCandidate) -> (Self, PromptCacheStreamApproval)` | Creates a pending candidate and its stream-bound approval token, initially false. |
| `into_approved(self) -> Option<PromptCacheCandidate>` | Returns the candidate only after provider-side approval. |

**`PromptCacheStreamApproval`**

| Signature | Contract |
| :--- | :--- |
| `approve(&self)` | Approves the candidate after full stream and tail validation. |

#### Native continuations

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `NativeContinuationDialect` (enum) · Wire | `AnthropicMessages`; `DeepseekChat`; `KimiChat`; `OpenaiResponses`; `DeepseekResponses` | `snake_case` variants. Responses and Chat Completions are distinct dialects, including for the same provider. |
| `NativeContinuationCapability` · Wire | `dialect: NativeContinuationDialect`; `scope: String` | `scope`: Stable, nonsecret adapter label; change it whenever the effective route/account identity changes. |
| `ProviderContinuation` · Wire | `version: u32`; `provider: String`; `model: String`; `dialect: NativeContinuationDialect`; `scope: String`; `payload: Value`; `prefix: String` | Reject unknown fields. Version 1 binds exact provider ID, requested model, adapter dialect and nonsecret scope. Preserve opaque JSON and array order. `prefix` is the lowercase SHA-256 hex fingerprint. `Debug` excludes payload and prefix. |
| `NativeContinuationPrefixError` (enum) | `PrefixLengthOutOfRange { prefix_len: usize, message_count: usize }`; `Serialization(serde_json::Error)` |  |
| `ProviderRegistry` | Opaque | Root-bound provider registry. |
| `ProviderOwner` | Opaque | Non-cloneable capability for one extension's current declared set. |
| `ProviderDeclaration` | Pure candidate callback | Returns the owner's complete physical or virtual ID declarations and activation identities for one exact configuration candidate. |

- `fn native_continuation_prefix_bytes(effective_request: &LlmRequest, prefix_len: usize) -> Result<Vec<u8>, NativeContinuationPrefixError>` — Builds deterministic, domain-separated bytes for a prefix of an effective `LlmRequest`. Pure and zero-I/O; returns the canonical preimage and does not compute SHA-256.

**`LlmProvider`** (trait, `Send + Sync`)

| Signature | Contract |
| :--- | :--- |
| `id(&self) -> &str` |  |
| `native_continuation(&self) -> Option<NativeContinuationCapability>` | Synchronous, object-safe; default `None`. |
| `positional_system_injection(&self) -> bool` | Synchronous, object-safe; default `false`. True preserves injected system messages in place. Otherwise the runtime projects only marked system injections as labelled user notices at the same positions for this candidate. Preserve canonical history, native suffix boundaries and prefix validation; never hoist a notice into the system prompt. |
| `async complete(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmResponse>` |  |
| `async stream(&self, scope: &Scope, req: &LlmRequest) -> CoreResult<LlmEventStream>` |  |
| `async complete_with_cache(&self, scope: &Scope, req: &LlmRequest, cache: &PromptCacheContext) -> CoreResult<LlmPromptCacheResponse>` | Default: delegate to `complete` unchanged, without a candidate. |
| `async stream_with_cache(&self, scope: &Scope, req: &LlmRequest, cache: &PromptCacheContext) -> CoreResult<LlmPromptCacheStream>` | Default: delegate to `stream` unchanged, without a candidate. |
| `async list_models(&self, scope: &Scope) -> CoreResult<Option<Vec<ProviderModelInfo>>>` | Default `Ok(None)` means unsupported; an empty list is a successful discovery. |
| `async query_usage(&self, scope: &Scope) -> CoreResult<Option<Vec<UsageLimit>>>` | Defaults to `Ok(None)` for unsupported sources. `Some([])` is a successful empty report. |

**`ModelCatalogProducer`** (trait, `Send + Sync`)

Optional owner for process-wide catalog snapshots and asynchronous refreshes.

| Signature | Contract |
| :--- | :--- |
| `snapshot(&self) -> ModelCatalogSnapshot` |  |
| `async prepare_refresh(&self, scope: &Scope, provider_id: Option<&str>) -> CoreResult<()>` | Default: successful no-op. |
| `async refresh(&self, scope: &Scope, provider_id: Option<&str>) -> CoreResult<ModelCatalogSnapshot>` |  |

**`ProviderRegistry`**

| Signature | Contract |
| :--- | :--- |
| `new(root: &Scope) -> Self` | Binds this registry to the supplied root's ConfigStore. Call only with the composition root. |
| `claim_owner(&self, owner: &str, declaration: ProviderDeclaration) -> CoreResult<ProviderOwner>` | Claim a unique owner before root freeze without activating resources. |
| `get(&self, id: &str) -> Option<Arc<dyn LlmProvider>>` | Resolve enabled physical providers only. |
| `resolve_route` | Resolve a logical target to an eligible physical dispatch through the owning resolver, or directly for physical providers. |
| `list(&self) -> Vec<String>` | Returns enabled provider IDs only, sorted ascending. |
| `enabled_providers(&self) -> Vec<(String, Arc<dyn LlmProvider>)>` | Returns one coherent snapshot of enabled provider instance IDs and provider handles. |
| `with_current_provider<R>(&self, id: &str, expected: &Arc<dyn LlmProvider>, f: impl FnOnce() -> R) -> Option<R>` | Synchronously commit only while this exact provider instance is enabled. The closure cannot await, perform I/O, reenter this registry or publish events. |
| `model_catalog_snapshot(&self) -> ModelCatalogSnapshot` | Returns the coherent process-wide catalog snapshot without I/O. |
| `async refresh_model_catalog(&self, scope: &Scope, provider_id: Option<&str>) -> CoreResult<ModelCatalogSnapshot>` | Refreshes one enabled provider instance, or all enabled instances when `provider_id` is `None`. Delegates to the installed producer; the supplied scope is used only for cancellation and is never retained. |

**`ProviderOwner`**

| Signature | Contract |
| :--- | :--- |
| `replace_all` | Publish the owner's complete enabled subset for an expected declaration generation. Reject stale, foreign, duplicate or mismatched entries without mutation. Omitted declared entries are disabled. |
| `install_router` | Bind the owner's routing service for its virtual entries only; no authority over physical members. |
| `install_catalog(&self, producer: Weak<dyn ModelCatalogProducer>) -> CoreResult<()>` | Installs the single catalog producer through this configured-provider owner; the owner retains its strong handle. |

#### Registry ownership and discovery

`ProviderRegistry::new` MUST be called exactly once for the composition on its root `Scope`; it captures a clone of `root.config_store()` and retains no `Scope`. Register the resulting `Arc<ProviderRegistry>` only in root `Services`. Child scopes inherit that service and MUST NOT construct or shadow a registry. A standalone composition constructs its registry from its actual root scope, so the declaration cutoff is bound to that root's own `ConfigStore`. The registry and its opaque owner handles use only `std`; handles retain a `Weak` reference to private registry state, avoiding an ownership cycle. No registry mutation accepts a replacement `Scope` or `ConfigStore`.

The sole catalog producer is installed through `ProviderOwner::install_catalog`, independently of ownership of provider IDs. `rcode-llm-providers` owns discovery policy (`LLM-API-05`); Protocol performs no discovery or provider I/O. Snapshot, refresh and local revision watch remain the sole shared consumer surface. Without a producer, enabled physical IDs appear as unsupported. Derive virtual listings from current physical catalog rows and registered alias projections without recursive refresh. `auto_discover` never gates explicit refresh. Await default-success `prepare_refresh` before capturing refresh targets, outside locks; propagate errors. Only explicit unfiltered refresh may request pending activation recovery. Hide stale results for retired instances. Catalog data is process-local, never checkpointed; completion performs no I/O.

`ProviderRegistry::watch_model_catalog(&self, wake: &Arc<dyn Fn() + Send + Sync>)` registers a process-local, weak invalidation callback using only `std`. Retaining the callback keeps the subscription live; dropping it unsubscribes. Registry membership, instance or producer changes signal watchers after mutation. The installed producer calls `ProviderRegistry::notify_model_catalog_changed()` after publishing changes to its visible projection, including manual-only reconciliation and observed identity invalidation. Callbacks run outside locks, must be nonblocking and only schedule a reread. Signals carry no data, may coalesce, and create no bus event, RPC subscription or operation. Consumers subscribe before the initial full read and consume pending signals before rebuilding, so that mutations racing a read remain pending. A targeted action result is never an authoritative full snapshot.

Freeze the owner roster, not ID sets, under the root startup-freeze check. Reject duplicate or late claims, empty or duplicate IDs and cross-owner conflicts, including disabled entries. Run every declaration against the same exact snapshot and validate the combined result independently for desired and effective configurations. Never invoke extension callbacks under registry locks. Validation is read-only and cannot activate resources. Use value-free Core errors. No arbitrary register, upsert or remove operation exists.

After startup validation install the complete ownership map at `post_init`. On committed reload publish one complete map under `CTR-INV-04`, preserving unchanged activations and retiring removed, reassigned or changed identities before admitting new work. Pure declaration evaluation must reproduce the validated result without external reads. Entries needing asynchronous activation remain unavailable until a matching generation is ready. Owners cannot change declarations through activation. Readers see coherent generations; admitted calls retain their captured handles. Do not retain the root scope or publish callbacks under locks.

During startup and each reload validation, collect all owner declarations first, then run pure cross-validation against the complete declared graph, including disabled entries. Validate every group against that graph. Publish only the effective generation. Catalog wakes issued inside the commit gate may only signal; never reread through `admit` inline.

#### Usage, dispatch and administration

The root registry exposes quota snapshots, per-provider and aggregate asynchronous queries, and explicit refresh through an optional service. The service queries enabled physical instances only, bounds concurrent work, coalesces identical in-flight requests, isolates failures, and discards obsolete instance results. Snapshots never trigger I/O. For each provider report ID, observation timestamp, state (`ready`, `unsupported`, `failed` or `stale`), limits and optional safe diagnostic. Preserve last successful data as stale on refresh failure. Never infer limits from response token consumption.

Each `UsageLimit` has a stable source-local ID, label, scope (account, organization, project, model, model group or custom, with applicable target information), unit (requests, tokens, percentage, credits, currency with code or custom), and optional finite total, used, remaining, used ratio, window milliseconds and absolute reset timestamp. Ratios are fractions. Unknown values remain absent. Only fresh observations applicable to the physical request may inform routing.

Bind observations to an adapter-defined opaque route/account identity and the physical activation. Recheck identity on access, including same-handle credential changes. No established match means no exclusion. Expire at the earlier of observation plus cache TTL and a known reset; zero TTL allows only direct consumption by the requesting query. Match model and group restrictions only with explicit adapter evidence. Prefer a reported remaining fraction, then one minus used ratio, then remaining divided by a positive total. Reject nonfinite or out-of-range evidence.

Usage queries return ordered provider reports as above. Balance reads return group ID, strategy, distinct live session count and ordered members (ID, session count, health, optional cooldown deadline and known remaining ratio). Include a focused logical and physical binding only for an explicitly authorized live session. Rebalance returns `moved`, `pending` and `unchanged` integer counts. Missing services and unknown targets return explicit unavailable and not-found errors respectively. Targeted virtual catalog refresh refreshes each eligible physical member once and reprojects the group; virtual IDs are not quota sources.

`ModelCatalogProducer::refresh_current` takes a cancellation scope, member ID and expected physical provider handle. Reject unsupported guarded refresh by default; producers must not substitute a newer instance for the captured one. Discard stale group projections. Each virtual selection carries a distinct reservation token. `ProviderRouter::settle` commits or releases exactly that reservation, including cancellation or stale resolution. Validate pending moves against the current group and notify the balance service on session incarnation close.

Resolve logical provider/model/level with the session identity, saved preferences, excluded attempts and current physical candidates. A virtual route returns the physical provider/model, the unchanged level and a generation-bound outcome handle. Preserve the logical selection. Admit both identities together. Route failure feedback uses structured HTTP status and optional retry delay, network, timeout, cancellation or other classification alongside the original Core error; never parse display text. Communicate matching retry exclusions to transports before invocation. A resolver cannot provide or rewrite native history. The shared administrative service exposes group snapshots and rebalance outcomes per `BAL-API-05`.

Invocation-local retry policy and typed failure feedback cover method and stream-item failures. Runtime alone advances members. Admission atomically checks both owner identities and enabled IDs; same-owner replacement retains captured handles for admitted work, but ID transfer invalidates an old admission candidate, including a pinned suffix. Never switch after cancellation, visible text or thinking or with an active native suffix.

Store routing preferences as nonsecret group, optional model exception and physical member IDs only. Session lease operations read and update these independently of logical model settings, preserve unrelated state and return authoritative committed metadata. Absence means no affinity. Never store provider handles or upstream credentials.

Reserve `SessionMeta.extra.provider_routes_v1` for store-backed preferences. Runtime compare-and-patches the expected binding under the held session lease or a short idle lease. Reject stale session incarnations or superseded revisions. Runtime-only sessions never populate this key or checkpoint their ephemeral bindings.

#### Response metadata and timing

`LlmResponse.extra["thinking"]` optionally carries completed readable provider thinking as a JSON string, including assembled streamed thinking. An absent, empty, or non-string field supplies no completed thinking. `ThinkingDelta` is distinct from answer text; exhaustive consumers of `LlmStreamEvent` must handle both variants.

`LlmResponse.request_output_duration_ns` is an optional positive duration obtained by checked subtraction of monotonic timestamps for the successfully accepted streamed HTTP request that produced the response. A provider MUST measure it from immediately before dispatching the successful HTTP attempt, after request preparation, through completion of the response-body read that supplies its accepted native terminal frame. Only that attempt contributes; failed attempts and retry backoff are excluded. The duration includes network delivery, provider queueing and prefill, hidden generation, and proxy delivery; it excludes independent tool-execution gaps, can understate decoding, and is not a measurement or claim of model decode speed. One buffered body read may supply the accepted terminal; no number of fragments or visible-text classification is required. Complete-only, synthetic, failed or cancelled responses, and unavailable, zero, or overflowing timing provide no duration.

For a strict Responses stream, the response is published only after its existing clean-EOF and tail validation succeeds, but the duration stops at the terminal-frame read and excludes the EOF tail; invalid tail data means no accepted response or duration. Existing Chat `[DONE]` compatibility is unchanged: `[DONE]` remains an accepted terminal when `finish_reason` is missing.
This JSON field defaults to `None` when absent and `None` is omitted when serializing; zero is invalid. `stream_output_duration_ns` is not an alias or fallback. This is a source-level replacement, so direct `LlmResponse` struct literals must initialize `request_output_duration_ns`, typically to `None`. No stream event variant or provider method is added.

At successful response append, the runtime may store completed readable thinking in the assistant message as `ThinkingDisplay` under `THINKING_DISPLAY_KEY` (`PROTO-API-01`). `turn_id` identifies the generating turn and `text` is nonempty. Old records or malformed or empty display metadata supply no replayable thinking. The stored key is visible to history readers and in the completed-message event; the runtime removes it from request-message copies before `LLM_BEFORE_REQUEST`. Neither representation is provider-native continuation state.

#### Provider-native continuation

An opted-in provider may return a `ProviderContinuation` only in an assistant response message's `extra[PROVIDER_CONTINUATION_KEY]`. The v1 envelope is a JSON object with exactly seven required fields and no others: `version`, `provider`, `model`, `dialect`, `scope`, `payload`, and `prefix`. `version` MUST equal `1`; `provider` is the exact producing `LlmProvider::id()` registration ID; `model` is the exact requested model string; `dialect` MUST match the provider capability and its wire format; and `scope` MUST exactly match the capability's nonsecret scope. `payload` is the complete dialect-owned JSON wire state, preserved at value fidelity including array order; it MUST NOT contain credentials, raw route secrets, or server-side session linkage. `ProviderContinuation::Debug` omits both `payload` and `prefix`. The five dialect variants serialize as distinct `snake_case` tags: `anthropic_messages`, `deepseek_chat`, `kimi_chat`, `openai_responses`, and `deepseek_responses`.

`native_continuation_prefix_bytes(effective_request, prefix_len)` is the shared pure, deterministic, zero-I/O helper. `effective_request` MUST be the exact final authoritative request delivered to the resolved provider, after permitted hooks and runtime reattachment of eligible continuation metadata from authoritative history. The runtime MUST NOT hash an unvalidated hook request or raw store projection; a directly called adapter uses the `LlmRequest` it actually received. `prefix_len` is a count of messages, not an index adjustment: it is `effective_request.messages.len()` when producing the response envelope, and equals the zero-based index of the assistant message carrying an existing envelope when validating it. Values greater than `messages.len()` return `NativeContinuationPrefixError::PrefixLengthOutOfRange { prefix_len, message_count }`.

The canonical request projection includes exactly `provider`, `model`, `system_prompt`, `messages[..prefix_len]`, `tools`, and `extra`, using the declared `LlmRequest`/DTO serde field names and omission rules. It excludes `temperature`, `max_tokens`, `thinking_level`, `timeout_ms` and `max_retries`. The `extra` map in an effective request contains only nonsecret request extensions that affect wire input; every entry participates. Provider credentials, adapter configuration beyond the listed request fields, capability scope, and raw route/account secrets are not inputs and MUST remain outside this request projection and its `extra` map. The helper does not inspect adapter configuration or use key-name heuristics to find secrets.

Within `messages[..prefix_len]`, each message projects exactly `role` (the snake_case role string), `content`, `tool_calls` (in input order, each call containing exactly `id`, `name`, and `arguments`), `tool_call_id` (a string or JSON `null`), and `extra` (all entries except `TOOL_PRESENTATION_KEY`, `THINKING_DISPLAY_KEY` and `PROVIDER_CONTINUATION_KEY`). `timestamp_ms` is excluded entirely; `TOOL_RESULT_IS_ERROR_KEY` and every other nonexcluded message extra participate. Message order, tool-call order, tool parameter order, and every nested JSON array order are preserved. Recursively canonicalize every JSON object map, including request/message extras, message objects, tool definitions, and tool-call arguments, by sorting member keys in ascending UTF-8 byte order. Encode the resulting projection as compact UTF-8 JSON using `serde_json` string/number encoding, with no insignificant whitespace or trailing newline, independent of source map insertion order. Prefix bytes are exactly `b"rcode.provider-continuation.prefix.v2\0"` concatenated with those canonical JSON bytes. This is a clean cutover of the fingerprint domain, independent of the envelope schema. No legacy digest verification, conversion or fallback is supported.

The helper returns `NativeContinuationPrefixError::Serialization(serde_json::Error)` on canonical-serialization failure, with no partial bytes or lossy fallback; it does not validate provenance or tool pairing. It performs no hashing and adds no `sha2` dependency. Runtime and `llm_providers` MUST compute SHA-256 over exactly the returned bytes; `ProviderContinuation.prefix` is the 64-character lowercase hexadecimal digest, with no additional prefix or transformation.

Native dialects may use an automatically managed opaque scope or an explicit owner-managed nonsecret identity override (`LLM-API-02`). A missing capability cannot authorize native replay. `NativeContinuationCapability` has no version field; any “capability version” check means only `ProviderContinuation.version == 1`. Older records, unknown versions or dialects, malformed values, and envelopes with missing or extra v1 fields remain readable as opaque `DialogMessage.extra` JSON but are never replayable. An adapter directly called with a request MUST independently validate provenance, payload shape, projected assistant content/tool calls, prefix, and tool-result pairing before any network I/O. A required missing, mismatched, truncated, changed, or reordered prefix, or malformed/partial/ambiguous tool pair, fails closed; adapters MUST NOT guess, drop or reorder messages, shorten history, fabricate native items, or rerun tools. A tool call MUST have exactly one matching `Role::Tool` result by `tool_call_id`; orphan, missing, duplicate, or malformed pairs are rejected. The reserved `TOOL_RESULT_IS_ERROR_KEY` is a JSON boolean on tool results; its absence on a legacy message means success (`false`), and malformed present values are not coerced.

`pub fn active_tool_history_start(messages: &[DialogMessage]) -> usize` identifies the active suffix under the settlement rule below. It returns zero if no boundary exists, otherwise the index immediately after the last boundary. This pure helper does not replace full history validation.

The official `openai` provider kind uses `OpenaiResponses` for the OpenAI Responses API; `openai_compat` remains the Chat Completions provider and is the migration path for Chat Completions endpoints. The initial OpenAI Responses request MUST use `store: false`. Continuation uses full local message replay and MUST NOT chain through server-side response IDs. `DeepseekResponses` is a separate dialect from `DeepseekChat`; DeepSeek/Kimi Chat dialect selection is explicit configuration, not inferred. OpenAI Responses and DeepSeek Responses item schemas and stream-event parsing are dialect-specific and MUST NOT be cross-interpreted. No dialect's native payload changes the local message history.

`native_continuation()` is synchronous, uses no storage or network I/O (it may inspect the current injected credential source), and reports what the resolved adapter accepts; its default is `None`. A provider `Arc` returned by `get` is pinned for that already-resolved request, which may finish after a later disable or replacement. Before each later dispatch carrying native continuation state, the runtime rechecks the provider ID through `get`. If the ID is disabled or unavailable (`get` returns `None`), the continuation aborts through the existing failure path without fallback. If the ID remains enabled, the continuation uses the previously captured provider `Arc` and matching capability, even if the registry now maps that ID to a replacement; it MUST NOT retarget the continuation to the new `Arc`. A capability is not a guarantee of upstream acceptance. If the applicable provider, model, dialect, or scope does not match exactly, the envelope is incompatible and cannot be replayed. Resolved credentials and custom routing details cannot be inferred from the nonsecret scope label; operators control explicit overrides (`LLM-API-02`).

Settlement is determined from authoritative ordered history before hooks: the suffix of assistant tool batches and their paired results after the latest user message or final assistant message without tool calls is active. Without a boundary, trailing batches remain active. A new user input ends prior execution, including a stopped loop with complete results, but never repairs unpaired calls. In an active loop every required identity, prefix, role, tool pair and pinned capability MUST still match. For settled entries only, a changed provider, model, dialect, effective scope, absence of native capability or a well-formed but nonmatching request-prefix fingerprint selects ordinary history for those incompatible entries. Omit only their reserved envelopes from the outgoing copy, without modifying history, rerunning tools, or synthesizing reasoning. Invalid envelope shape/version, invalid pairing, prefix computation errors and active binding violations remain failures. Direct adapters never accept a foreign envelope: ordinary projection is the runtime’s responsibility. An active binding MUST NOT be downgraded by hooks.

Historical calls and their results remain ordinary paired messages even if their tool is no longer registered or visible. Advertise only current definitions. This fallback neither authorizes execution nor changes response verification. For display, the unavailable-provider and authorized detail rules of `PROTO-API-13` still apply.

In `PROTO-API-03` LLM hooks, caller-authored data is not a trusted source of native envelopes. `LLM_BEFORE_REQUEST` receives message copies with only `TOOL_PRESENTATION_KEY`, `PROVIDER_CONTINUATION_KEY` and `THINKING_DISPLAY_KEY` removed; ordinary and unrelated message data, including `TOOL_RESULT_IS_ERROR_KEY`, remains intact. `LLM_AFTER_RESPONSE` does not receive the native envelope, while unrelated response data remains intact. `AGT-API-04` governs reattachment from authoritative history and validation after hooks. The completed event carries the appended message, not a redacted projection; `LlmResponseCompletedEvent.message`, committed history, and checkpoint-visible history retain the full stored display and native metadata. Their readers may see sensitive provider output in the native payload; neither raw continuation nor its prefix is diagnostic data. Remove `TOOL_PRESENTATION_KEY` again after hooks.

#### Prompt-cache lifecycle

Session prompt-cache records (`PROTO-API-05`, `PROTO-API-06`) are version 1, closed, nonsecret metadata. `SessionPromptCache.version`, `PromptCacheCandidate.version`, and `PromptCacheBinding.version` MUST equal `1`; unsupported versions, malformed digests, or unknown fields/strategies are invalid cache state. The binding digest is domain-separated SHA-256 over length-prefixed exact provider registration ID, requested model, closed provider dialect, exact resolved endpoint, configured nonsecret prompt-cache scope, and closed cache policy. Only its digest is stored: credentials, raw provider/model/dialect/scope/route labels, endpoint, prompt, native payload, and remote response/cache identifiers MUST NOT appear in a record. `SessionPromptCache.usage` is optional normalized `TokenMeasurements`; no raw usage payload is retained.

`PromptCacheStrategy` has only `OpenaiResponses`, `AnthropicMessagesAuto`, and `Implicit`. OpenAI affinity is a separate opaque 64-character lowercase hexadecimal value bound to the session/agent cache record; it carries no prompt text or boundary descriptor. `AnthropicMessagesAuto` and `Implicit` carry no additional values. No cache field is added to `LlmRequest`, `LlmResponse`, `LlmStreamEvent`, hook/event payloads, `ProviderContinuation`, or `native_continuation_prefix_bytes`; prompt caching remains independent of native continuation and its fingerprint.

`PromptCacheContext` is invocation-only and has no serde representation. The runtime keeps an owned current record vector and one fresh opaque 32-byte random seed per agent execution, constructs a context from the current records for each provider call, and passes it only by borrow. After the call returns, the runtime may consume the context with `into_records` to recover the owned records without cloning, upsert an accepted candidate, and use the resulting vector for the next call while reusing the same seed. Providers receive only the borrowed context and may read its records and seed through the existing accessors only to select or derive safe cache metadata. A stream candidate uses `PromptCacheStreamCandidate`: `From<PromptCacheCandidate>` wraps an already-known candidate as approved; `deferred` returns a pending candidate plus an initially-false `PromptCacheStreamApproval`, which the provider approves only after validating the full stream tail. Runtime calls `into_approved` only after the stream's terminal `Completed` response is accepted. Candidates remain separate from ordinary response/stream data and never enter hooks, events, or `LlmStreamEvent`.

#### Shared history validation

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

### `PROTO-API-06` — Session storage, leases and child agents

A session owns background tasks per agent context. Control IDs are unique within that context, independent of call IDs; generate `toolname-count` when omitted and never replace existing tasks. Preserve identities, outcomes and reports across attach and checkpoint. Acknowledgements occupy original batch positions. Supervisors share a fenced exclusive session lease with concurrent turns and descendants, settling writes before release. Waiters observe completion independently of report delivery and never acquire a competing lease. `bgtask_list`, `bgtask_get`, `bgtask_stop`, and `bgtask_wait` access only the caller’s tasks.

`BgTaskWaitRequest` accepts optional `groups: Option<Vec<Vec<BgTaskId>>>` instead of flat `ids`. A group completes when every member is terminal, including failure, cancellation or unknown outcome. Grouped `any` matches at least one complete group; `all` requires all groups. Reject an empty collection, empty groups, invalid or repeated IDs within a group, self-waits and IDs absent from the caller's context. Groups may share members. On match or timeout return one snapshot per selected task in first-appearance order, including incomplete groups. Preserve the same accepted-result consumption and wake suppression rules as flat waits.

A wait receipt links only returned terminal snapshots with results, in returned order, by original task and invocation identity. Attach links to the wait result on durable acceptance, never to rewritten, abandoned or failed waits. Preserve history order and wake semantics. Within the same session and agent, the earliest committed matching wait owns display of each report once; absent or ambiguous identity cannot establish ownership.


#### Store mutation outcomes

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `ModelFieldPatch<T>` (enum) · Wire | `Preserve`; `Clear`; `Set(T)`; `SetIfAbsent(T)` | `snake_case` variants. |
| `SessionModelPatch` · Wire | `primary: ModelFieldPatch<ModelSpec>`; `fallbacks: ModelFieldPatch<Vec<ModelSpec>>` |  |
| `StoreDeleteOutcome` (enum) · Wire | `Deleted`; `NotFound` | `snake_case` variants. |
| `StoreModelPatchOutcome` · Wire | `meta: SessionMeta`; `changed: bool` |  |

`SessionSettingsInitializer: Send + Sync` exposes `fn initialize(&self, meta: &mut SessionMeta) -> CoreResult<()>`. It operates only on a private candidate under the lease, without IO or reentry. Only missing session settings and model selections may be supplied. Store implementations commit only after successful validation.


**`SessionStore`** (trait, `Send + Sync`)

| Signature | Contract |
| :--- | :--- |
| `async create_session(&self, meta: SessionMeta) -> CoreResult<()>` | Acquire the session lease internally. Reject duplicates without replacing metadata or history. |
| `async list_sessions(&self) -> CoreResult<Vec<SessionMeta>>` | Lease-free, non-atomic committed metadata across cooperating processes, sorted by ID, independent of liveness. Missing namespace means empty. Skip entries deleted before their directory or metadata can be read; return every other error. |
| `async load_session(&self, session_id: &SessionId) -> CoreResult<SessionMeta>` | Acquire and release the lease internally. Missing session: store identity error (`CoreError::External`). Never re-enter a held lease. |
| `async update_session_metadata(&self, session_id: &SessionId, metadata: BTreeMap<String, Option<String>>) -> CoreResult<SessionMeta>` | Patch the latest metadata atomically under an internal exclusive lease. Omitted keys survive, `Some` sets (including empty strings), `None` deletes. The controller resolves model resets before dispatch. Official stores persist and return updated metadata. Custom default: `CoreError::External`. Use the patch API for model-only edits. |
| `async patch_session_model(&self, session_id: &SessionId, patch: SessionModelPatch) -> CoreResult<StoreModelPatchOutcome>` | One exclusive lease, no read/replace race. `Preserve` and equal values do not write. `Clear` removes only its reserved key; `Set` updates only that key. `SetIfAbsent` fills only absent keys under that same lease and never repairs invalid present values. An empty fallback list is stored as the present empty string, including by `SessionModelConfig::apply_to_metadata`. Preserve unrelated metadata, title, tags and extras. Return authoritative metadata and actual change flag. Never recreate a missing session. All stores, including fallback, follow this rule. |
| `async fn initialize_session_settings(&self, session_id: &SessionId, initializer: &dyn SessionSettingsInitializer) -> CoreResult<StoreModelPatchOutcome>` | Under one exclusive lease, fill only absent session setting paths and missing model metadata, validating authoritative present model fields before writing. Invoke the synchronous initializer on the latest metadata inside the transaction. Validate the reserved object and known values, merge absent paths, then derive missing models from the merged settings before any write. Reject invalid input without changes. Preserve empty values, unknown keys and unrelated metadata. Return authoritative `SessionMeta` and whether changed; no write on no-op. Missing session is an error; default unsupported for stores without atomic initialization. |
| `async delete_session(&self, session_id: &SessionId) -> CoreResult<StoreDeleteOutcome>` | Delete metadata and history under one internally acquired exclusive lease. Distinguish `Deleted` from `NotFound` without a prior read. |
| `async lease_session(&self, session_id: &SessionId) -> CoreResult<Arc<dyn SessionLease>>` | Exclusive, cancellation-safe acquisition within the backend namespace, including across cooperating processes (`PROTO-INV-04`). Never hold a lease while calling a method that acquires it internally. |

**`SessionLease`** (trait, `Send + Sync`)

Exclusive, session-scoped lease over the backend's namespace (shared across cooperating processes for a shared backend). All message access for the session happens through this handle; the lease is held for exactly one turn (or one standalone operation) and never across an idle gap.

| Signature | Contract |
| :--- | :--- |
| `session_id(&self) -> &SessionId` | The single session bound to this lease. |
| `async append_message(&self, agent_id: &AgentId, message: DialogMessage) -> CoreResult<()>` |  |
| `async append_message_with_receipt(&self, agent_id: &AgentId, message: DialogMessage) -> CoreResult<MessageAppendReceipt>` | Same serialized commit. `MessageAppendReceipt.removed_positions: Vec<usize>` lists sorted unique zero-based removals from pre-append history plus the new entry. Default delegates once to `append_message` and reports no removal. Stores that remove history messages must override and report exact removals; a custom store participating in background tasks MUST preserve every retained task acknowledgement and report identity/provenance, including control ID and original owner/turn/execution/invocation/provider bindings, without removing, rewriting, or duplicating them. Never infer success after an ambiguous write. |
| `async load_messages(&self, agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>>` | A missing agent within the leased session yields an empty history. |
| `async fork_messages(&self, source_agent: &AgentId, target_agent: &AgentId) -> CoreResult<()>` | Copies the exact point-in-time message snapshot from `source_agent` to `target_agent`; a missing `source_agent` yields an empty target snapshot. |
| `async fork_child_messages(&self, source_agent: &AgentId, target_agent: &AgentId, active_call_ids: Option<Arc<[String]>>) -> CoreResult<()>` | Child-only history snapshot; `None` retains validated complete history, while `Some` identifies the ordered live call batch to exclude from the trailing assistant message. Backward-compatible default: for `None`, load and validate the source before delegating exact `fork_messages` while parent history is paused; `Some` is explicitly unsupported. Any default error leaves the target unchanged. |
| `async record_turn_metrics(&self, record: &TurnMetricsRecord) -> CoreResult<bool>` | Records one admitted execution; `false` means the backend does not support the journal. |
| `async summarize_turn_metrics(&self) -> CoreResult<Option<TurnMetricsSummary>>` | Loads the session's summary; `None` means unsupported, not zero recorded turns. |
| `async load_turn_metrics_page(&self, after_record_id: Option<&str>, limit: usize) -> CoreResult<Option<TurnMetricsPage>>` | Loads an append-ordered page; `None` means this legacy backend does not support paging. `limit` MUST be in `1..=64`; `after_record_id` is an exact same-session cursor. Default: `Ok(None)`. |
| `async register_child_conversation(&self, child: &ChildConversation) -> CoreResult<bool>` | Registers immutable ownership under the bound session; `false` means unsupported. |
| `async register_named_child_conversation(&self, child: &ChildConversation, fork: Option<(&AgentId, Option<Arc<[String]>>)>) -> CoreResult<bool>` | Opt-in atomic named admission, default `Ok(false)` without effects. `Some` supplies the source and active call batch for validated child fork. Conflicts are errors. |
| `async record_child_resume(&self, child_agent_id: &AgentId, resumed_at: u64) -> CoreResult<bool>` | Update only the last resume time of an existing registration under the session lease. Default `Ok(false)` for unsupported stores; never create or authorize a child. |
| `async load_child_conversation(&self, child_agent_id: &AgentId) -> CoreResult<Option<ChildConversation>>` | Loads a registered identity in this session; missing and unsupported return `None`. |
| `async list_child_conversations(&self) -> CoreResult<Option<Vec<ChildConversation>>>` | Lists immutable registrations in this session; `None` means unsupported, not empty. Implementations return each exact child identity once in ascending `child_agent_id` order. Default: `Ok(None)`. |
| `async load_turn_metrics_by_record_ids(&self, record_ids: &[String]) -> CoreResult<Option<Vec<TurnMetricsView>>>` | Selects exact same-session records in journal append order; `None` means unsupported. At most 2,000 supplied IDs are accepted; duplicates do not duplicate results. Default: `Ok(None)`. |
| `async load_prompt_cache(&self, agent_id: &AgentId) -> CoreResult<Vec<SessionPromptCache>>` | This agent only. Default: empty cache. |
| `async store_prompt_cache(&self, agent_id: &AgentId, records: &[SessionPromptCache]) -> CoreResult<bool>` | Merges these records for this agent; `false` means unsupported. Never replaces a whole map. Default: `Ok(false)`. |
| `async load_agent_recovery(&self, agent_id: &AgentId) -> CoreResult<Option<AgentRecovery>>` | Per-agent recovery, not authority. Absent or unsupported defaults to `None`. |
| `async store_agent_recovery(&self, agent_id: &AgentId, recovery: &AgentRecovery) -> CoreResult<bool>` | Atomic replacement. Unsupported defaults to `false`. |
| `async release(&self) -> CoreResult<()>` | Flush, discard writer state and release. Surface cleanup errors; repeat calls succeed. Dropping the last handle releases synchronously and discards residual state without flushing or reporting errors. |

#### Live sessions

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `LiveSessionStatus` | `scope_id: ScopeId`; `title: Option<String>`; `role: Option<String>`; `created_at_ms: u64`; `busy: bool`; `turn_active: bool`; `primary_model: Option<ModelSpec>`; `background_busy_count: Option<usize>` | Process-local, not durable or cross-source atomic. Fence by `scope_id`; return the frozen main role name only; never synthesize title. Busy includes queued work; active requires running root execution. Only valid effective models qualify. Background count excludes target; absent if not requested. |
| `InjectionTarget` · Wire | `session_id: SessionId`; `agent_id: AgentId`; `execution_id: String` | Fresh opaque execution identity for each root or child run, including retries and resumes. |
| `InjectionRole` · Wire | `User`, `System` | `snake_case`; ordinary input always uses `user`. |
| `InjectionRequest` · Wire | `role: InjectionRole`; `content: String`; `timeout_ms: Option<u64>` | Nonblank content. Absent timeout waits indefinitely; zero interrupts immediately. |
| `PendingInjection` · Wire | `id: String`; `sequence: u64`; `role: InjectionRole`; `content: String`; `timeout_ms: Option<u64>`; `created_at_ms: u64`; `source_id: String` | Runtime-issued ID, execution-local admission sequence, Unix milliseconds and trusted operation source. |

**`SessionController`** (trait, `Send + Sync`)

| Signature | Contract |
| :--- | :--- |
| `available_main_roles(&self) -> Vec<AgentRoleInfo>` | Configured main-eligible names and descriptions from the current validated snapshot. Default empty. |
| `async create_session(&self, operation: OperationContext, title: Option<String>, tags: Vec<String>, metadata: BTreeMap<String, String>, directory: Option<PathBuf>, role: Option<String>) -> CoreResult<OperationResult<SessionMeta>>` | Creates one live session with an optional main role. Reject unknown or ineligible roles before creation. When it mints the `SessionId`, it uses the UUIDv4 `session-<uuid>` form (`PROTO-API-01`); its real `session.created` event carries the supplied operation ID. |
| `async list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>>` | Sessions live in this process only, sorted ascending by `SessionId`; sessions visible only through a shared `SessionStore` are absent until `attach_session`. |
| `async list_stored_sessions(&self) -> CoreResult<Vec<SessionMeta>>` | Use passive store or fallback listing without attaching. Default: `CoreError::External` from `session_controller`, `list_stored_sessions is unsupported`. |
| `async read_live_session_status(&self, session_id: &SessionId, include_background_busy: bool) -> CoreResult<Option<LiveSessionStatus>>` | Non-live target: `Ok(None)`. Default: `CoreError::External` from `session_controller`, `read_live_session_status is unsupported`. |
| `async attach_session(&self, operation: OperationContext, session_id: &SessionId) -> CoreResult<OperationResult<SessionMeta>>` | Attach stored metadata via cancellation-safe `load_session`, releasing the lease before handle construction. Register atomically; already live is a no-op. Propagate missing identity and retain operation ID. Never create, overwrite history or existing metadata values (initialize missing session settings and model fields atomically) or publish `session.created`. |
| `async close_session(&self, operation: OperationContext, session_id: &SessionId, reason: String) -> CoreResult<OperationResult<SessionCloseOutcome>>` | Closes only a live session; it never performs durable deletion. |
| `async delete_session_confirmed(&self, operation: OperationContext, session_id: &SessionId) -> CoreResult<OperationResult<SessionDeleteOutcome>>` | Deletes durable session metadata/history only after explicit confirmation. A live target is closed first; `ClosedButNotDeleted` preserves that real partial outcome. |
| `async update_session_metadata(&self, operation: OperationContext, session_id: &SessionId, metadata: BTreeMap<String, Option<String>>) -> CoreResult<OperationResult<SessionMeta>>` | Patches supplied keys only (omitted preserves, null deletes except model keys where null copies reset defaults per `AGT-API-03`) across storage, live handle, and scope, validates reserved model keys, and emits `SESSION_METADATA_UPDATED` with this operation ID only on actual change. Model-only CLI/RPC edits MUST instead use `patch_session_model` to preserve other fields. Unsupported implementations return `CoreError::External`. |
| `async patch_session_model(&self, operation: OperationContext, session_id: &SessionId, patch: SessionModelPatch) -> CoreResult<OperationResult<StoreModelPatchOutcome>>` | Applies only the model-key patch under per-live-incarnation owner serialization. Controller `Clear` copies the frozen main role defaults or, without a role, one current owner snapshot’s defaults for the selected fields atomically via `Set`; omission preserves, `Set([])` disables fallbacks. It calls the store's atomic patch, reconciles live metadata from the authoritative post-operation `meta`, and emits `SESSION_METADATA_UPDATED` only when `changed` is true. Agent/runtime, CLI, and RPC callers share this serialization; no external same-ID `SessionLease` may be held. |
| `async load_turn_status(&self, session_id: &SessionId, record_id: &str, interval_index: Option<u32>) -> CoreResult<Option<TurnMetricsView>>` | Select a frozen interval by zero-based index, latest by default. Prefer exact active snapshots without lease reacquisition; default projects the exact journal row. Only legacy rows without intervals allow whole-execution fallback, and only with absent index. |
| `async cancel_turn(&self, operation: OperationContext, session_id: &SessionId, turn_id: Option<&TurnId>) -> CoreResult<OperationResult<TurnCancelOutcome>>` | Cancels only the active turn (or the specified `turn_id`) within `session_id`, leaving the session alive. Returns admission acceptance without waiting for turn termination. |
| `async list_injection_targets(&self, session_id: &SessionId) -> CoreResult<Vec<InjectionTarget>>` | Live open targets only. No implicit attach. |
| `async enqueue_injection(&self, operation: OperationContext, target: &InjectionTarget, request: InjectionRequest) -> CoreResult<OperationResult<PendingInjection>>` | Admit one entry. |
| `async enqueue_injections(&self, operation: OperationContext, target: &InjectionTarget, requests: Vec<InjectionRequest>) -> CoreResult<OperationResult<Vec<PendingInjection>>>` | Admit a nonempty batch atomically; receipt in request order. |
| `async list_injections(&self, target: &InjectionTarget) -> CoreResult<Vec<PendingInjection>>` | Pending only, in delivery order. |
| `async pop_injection(&self, operation: OperationContext, target: &InjectionTarget, role: InjectionRole) -> CoreResult<OperationResult<Option<PendingInjection>>>` | Withdraw the newest pending entry of this role, or return `None`. |
| `async remove_injection(&self, operation: OperationContext, target: &InjectionTarget, id: &str) -> CoreResult<OperationResult<Option<PendingInjection>>>` | Withdraw the matching pending entry, or return `None`. |
| `async submit_turn_and_wait(&self, operation: OperationContext, session_id: &SessionId, turn_id: TurnId, input: String, source_frontend: String) -> CoreResult<OperationResult<TurnCompletedEvent>>` | Awaits one accepted job's typed terminal result after its ordered Reliable publications. Event-driven submissions share this work path; close must settle accepted queued jobs once. |
| `async retry_turn(&self, operation: OperationContext, session_id: &SessionId, turn_id: TurnId, source_frontend: String) -> CoreResult<OperationResult<TurnCompletedEvent>>` | Only an idle live session; never create, attach or queue behind other work. Use the same direct submission correlation, lifecycle, operation and result as `submit_turn_and_wait`, but no new input. Default unsupported. |
| `async load_session_messages(&self, session_id: &SessionId) -> CoreResult<Vec<DialogMessage>>` | Loads historical dialog messages for the specified session's root agent (`PROTO-API-06`). Default returns an empty vector. |
| `async load_turn_metrics_summary(&self, session_id: &SessionId) -> CoreResult<Option<TurnMetricsSummary>>` | Loads committed metrics with a standalone session read; returns `None` when unsupported. |
| `async load_turn_metrics_page(&self, session_id: &SessionId, after_record_id: Option<&str>, limit: usize) -> CoreResult<Option<TurnMetricsPage>>` | Standalone session page read; `None` means unsupported, not an empty journal. `limit` MUST be in `1..=64`; `after_record_id` is an exact same-session cursor. Default: `Ok(None)`. |
| `async load_turn_metrics_by_record_ids(&self, session_id: &SessionId, record_ids: &[String]) -> CoreResult<Option<Vec<TurnMetricsView>>>` | Standalone exact-ID lookup under one session lease; `None` means unsupported. Results contain only requested records, in journal append order. Default: `Ok(None)`. |
| `async load_session_replay(&self, session_id: &SessionId, max_child_replies: usize) -> CoreResult<Option<SessionReplay>>` | Optional additive replay read. `None` means unsupported; supported reads preserve ordinary root history even when optional child enumeration/history is unavailable. Default: `Ok(None)`. |
| `async list_subagents(&self, session_id: &SessionId) -> CoreResult<Option<Vec<SubagentSummary>>>` |  |
| `async inspect_subagent(&self, session_id: &SessionId, child_agent_id: &AgentId) -> CoreResult<Option<SubagentView>>` |  |

**Live injection (`PROTO-API-06`)**

Each execution owns two independent bounded FIFOs. Atomically admit, inspect, withdraw, claim and close against the exact target. Reject overflow without eviction, invalid batches without partial admission, and stale targets without redirection. Claim both queues together, system FIFO before user FIFO. Claimed entries cannot be withdrawn. The earliest remaining monotonic enqueue deadline interrupts only the current iteration and its descendants; see `AGT-API-04` for settlement.

Pending entries are process-local and never checkpointed. Only committed messages enter history. Explicitly fail undelivered entries on closure. Publish `TURN_INJECTION_UPDATED` under the execution scope as a lifecycle hint, not a snapshot. Use the normal outer operation completion contract for mutations, without `operation.message`. Unsupported controllers return an explicit unsupported error. No transport-specific ACL or client-supplied source.

#### Child execution and replay

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `SubagentSpec` · Wire | `name: String`; `task: String`; `context_mode: ContextMode`; `role: Option<String>`; `system_prompt_override: Option<String>`; `provider_override: Option<String>`; `model_override: Option<String>`; `thinking_level: Option<ThinkingLevel>` (omit); `allowed_tools: Option<Vec<String>>`; `max_iterations: Option<u32>`; `timeout_ms: Option<u64>`; `extra: serde_json::Map<String, Value>` (omit) | Create only. `name` is required and must not be blank after trimming. `allowed_tools`: Optional narrowed allowlist; MUST be a subset of parent's effective tools. |
| `SubagentResume` | `agent_id: AgentId`; `task: Option<String>`; `allow_builtin: bool`; `allow_custom: bool` | Limits from the calling bridge, never persisted authority. |
| `AgentRecovery` | Version, session and agent identity, launch kind, effective behavioral settings and restrictions, inbox contents and capacity, shared artifact reference, retry input provenance and remaining budget, latest request anchor, phase and exact committed-history binding | Typed recoverable data only, excluding raw configuration, credentials, live handles and permission grants (`EXT-INV-07`). |
| `AgentRecoverySettings.streaming_timeout_ms` | Effective streaming idle timeout in milliseconds | Pin across retry and resume. Older records without this field inherit the recorded request timeout. |
| `AgentRecoveryCeiling.workspace_policy` | Optional persisted `WorkspaceCeiling`, distinct from live `WorkspacePolicy` | Preserve ancestor roots, base, root, limits and `allowed_commands` under existing wire keys. Keep previously stored lists inert for round trips; newly captured ceilings write an empty list for older readers. No shell rules, grants or IPC state. Absence grants no authority (`CTR-INV-13`). |
| `ChildConversation` · Wire | `child_agent_id: AgentId`; `parent_agent_id: AgentId`; `role: Option<String>`; `title: Option<String>` (omit); `context_mode: ContextMode`; `created_at: Option<u64>` (omit); `resumed_at: Option<u64>` (omit) |  |
| `SessionReplayChildReply` | `content: String`; `anchor: TurnDisplayAnchor` | `content`: Accepted final answer content only; child task, tool, thinking, and other history are excluded. |
| `SessionReplay` | `root_messages: Vec<DialogMessage>`; `child_replies: Vec<SessionReplayChildReply>`; `tool_results: BTreeMap<usize, ToolResultDisplay>` | Preserve ordinary root history and metadata in order. Include only authenticated, registered child final replies selected by `max_child_replies`. Project optional `PROTO-API-13` result display separately by zero-based root tool message index; default empty. |
| `AgentRoleInfo` · Wire | `name: String`; `description: String` |  |
| `SubagentResult` · Wire | `child_agent_id: AgentId`; `status: TurnCompletionStatus`; `output: String`; `total_usage: TokenUsage` |  |

**`SubagentSpawner`** (trait, `Send + Sync`)

| Signature | Contract |
| :--- | :--- |
| `failure_feedback(&self) -> ToolFeedback` | Only a spawner that owns the diagnostic for every terminal child failure may opt in. Default: `ToolFeedback::Standard`. |
| `async run_subagent(&self, parent_scope: &Scope, captured_policy: Option<&WorkspacePolicy>, spec: SubagentSpec) -> CoreResult<SubagentResult>` | Fork and await a child. Narrow the captured policy, otherwise the inherited policy, per `PROTO-INV-02`. If neither exists, leave policy absent. Parent scope supplies cancellation, context, turn state, services and the lease. |
| `async run_subagents_parallel(&self, parent_scope: &Scope, captured_policy: Option<&WorkspacePolicy>, specs: Vec<SubagentSpec>) -> CoreResult<Vec<SubagentResult>>` | Same policy for each child. Respect concurrency quotas and return results in input order. |
| `available_roles(&self) -> Vec<AgentRoleInfo>` | Returns the currently available subagent roles and their descriptions. Default: empty. |

#### History and cache operations

Child-history fork semantics (`PROTO-API-06`): Every successful `fork_messages` remains the exact compatibility operation: it copies the point-in-time source history without validation, filtering, or metadata interpretation. `fork_child_messages` is child-only and uses `child_history_prefix` (`PROTO-API-05`) on the source snapshot before any target-history mutation. With `None`, it retains and validates the entire source history. With `Some(active_call_ids)`, it excludes only the final assistant message whose complete ordered call-ID list matches the active batch, then validates the retained prefix. A validation or ID-mismatch error MUST leave the target history unchanged; the method does not register a child, and cannot alone admit a fresh child. Fresh forks instead perform equivalent validation and atomically commit the target prefix and registration, with no partial effects on rejection. The backward-compatible trait default supports only `None`: while the parent history is paused, it loads and validates the source with `validate_tool_history` and delegates to exact `fork_messages` only on success. That default returns an existing `CoreError` without target mutation for invalid history; `Some` is explicitly unsupported by the default and returns an error without mutation. Official stores implement `Some`.

Prompt-cache lease contract (`PROTO-API-06`): cache reads and merges address only the bound session and supplied `AgentId`; defaults preserve legacy implementations (`load_prompt_cache` returns empty and `store_prompt_cache` returns `false`). Cache reads and writes use the active lease, follow its cancellation/admission and released-handle rules, and do not reacquire a lease. Implementations merge only the supplied agent's records keyed by binding version and digest; callers cannot replace a session-wide map. Cache failures are optional and MUST NOT turn history, fork, restore, or turn operations into failures. The cache is not inherited by either fork method.

#### Identity and session creation

Session-store error semantics (`PROTO-API-06`): a duplicate `create_session` MUST fail without overwriting existing metadata or history; `delete_session` for a nonexistent session MUST return `Ok(StoreDeleteOutcome::NotFound)`; any other operation addressing a missing session — including `load_session` and `lease_session` — MUST return the existing `CoreError::External` variant populated with the store implementation's extension identity (for `rcode-session-store`, `extension: "session_store"`) — no new `CoreError` variant is introduced (`CTR-ERR-01`). A missing agent is not a session error: `SessionLease::load_messages` returns an empty history, and `SessionLease::fork_messages` from a missing source agent creates an empty target snapshot except for the explicitly declared JSONL case-variant storage-identity failures in `STR-API-03`. Those failures do not alter missing-source `load_messages` behavior. An operation attempted through an already-released lease MUST fail with the same identity-populated `CoreError::External` and MUST NOT write, reuse a cached writer, or resurrect the lease; `SessionLease::release` itself is the exception and remains idempotently successful.

Operation correlation (`PROTO-API-06`, `PROTO-API-12`): `SessionController::create_session` now accepts the caller's `OperationContext` and returns `OperationResult<SessionMeta>`. The actual `session.created` payload carries that same `operation_id`; `EventEnvelope::id` remains the independent bus event ID and is never returned as a creation receipt. `create_session_with_receipt` is removed without an alias or compatibility shim. Publication does not itself prove that a particular observer received the event.
A relative explicit `directory` is relative to the creation process cwd; `None` captures that cwd. The Controller resolves the chosen path to an existing canonical absolute directory before storing or creating the live handle. A missing, invalid or unrepresentable path fails without creating a session. Implicit creation also captures the creation process cwd. Restoring or attaching never resamples it.

#### Listing and lease boundaries

`SessionStore::list_sessions` is the only passive lease-free metadata read. It takes no global lock and can race creates and deletes (see the store table for the exact disappearance exception). `SessionController::list_active_sessions` requires a live handle and worker in this process. Only explicit attach promotes a stored session to active. `EventBus` is process-local; cooperating processes discover shared state through store reads.

Leases coordinate trusted local writers; they are not a security boundary. A process-local backend may use process-local exclusion. The turn owner releases its lease on every exit, including cancellation and failure. Nested work must neither release nor reacquire it. See `PROTO-INV-04` for acquisition, propagation and writer lifetime.

#### Journal records and aggregation

Turn metrics (`PROTO-API-06`): an optional supported journal belongs to the bound session. Its `TurnMetricsRecord` carries `record_id`, optional `parent_record_id`, `agent_id`, the original `turn_id`, `TurnCompletionStatus`, `completed_at_ms` (Unix milliseconds), `duration_ms` (monotonic execution duration), and `TurnMetricsTotals`. The runtime generates a distinct record ID per execution, preserving caller IDs including repeated `TurnId`s. A child links to its directly owning execution even when the parent's own record is unavailable; totals store exclusive counts, not previously summed descendants. Records contain no dialogue, tool payload, prompt, raw error, or configuration.

A displayed turn is one accepted real provider response including its associated tool batch. An execution is the full lease lifetime: `turn_id` remains a caller correlation label; `record_id` identifies the exact execution. `TurnMetricsRecord` and its view carry ordered `intervals` and `response_ledger: bool` (missing means legacy; true for new executions, even empty). `TurnInterval` has exact `record_id`, contiguous zero-based `index`, optional `tool_execution_id` (last invocation in call order), `duration_ms`, `completed_at_ms` and exclusive `totals: TurnMetricsTotals`. Multiple tool-free responses are valid. Validate identity, order and uniqueness. Each new interval has exactly one accepted response. A completed response remains completed regardless of subsequent execution failure. Project only the selected response; no whole-execution fallback for missing new intervals. The journal retains independent execution totals, never aggregated again from intervals. Legacy anchors and intervals retain their original meaning.

`TurnMetricsTotals` contains `completed_responses`, `tool_successes`, `tool_failures`, input, output, cache-read input, cache-write input, `uncached_input_tokens: TurnMetricCount`, optional legacy raw `stream_output: Option<TurnStreamOutputMetrics>`, and additive `request_output: Option<TurnRequestOutputMetrics>`. A count carries a known sum, the number of responses reporting that dimension, and an overflow marker. Zero is measured only when at least one response reports it; missing dimensions remain unknown, partial coverage is distinguishable, and a saturated sum is not exact. `TurnMetricsSummary` folds each independent record exactly once into session-wide `root_turns`, `subagent_turns`, `totals`, and `last_root_turn` in append order. `totals` combines root and all non-root executions. `subagent_totals` folds only non-root records, each child's exclusive metrics exactly once even across nested children, preserving each token dimension's `known_sum`, `reported_responses`, and `overflowed`, both request-output and historical raw stream-output aggregates, and `uncached_input_tokens`. `subagent_totals: None` means an older serialized summary did not record child-only totals; a newly computed journal summary returns `Some(TurnMetricsTotals::default())` even when it contains no child records. The summary is not a billing total and does not count calls without an accepted provider completion.

`TurnStreamOutputMetrics` retains its historical shape: `output_tokens: u64`, `duration_ns: u64`, `reported_responses: u64`, and `overflowed: bool`. Stored `stream_output` values are decoded and merged as raw legacy data using the existing checked-sum and coverage behavior; new observations never populate this field, and it is never a source for `request_output` or status projection. `TurnRequestOutputMetrics` has the same four fields. Add a request-output pair only when the same accepted successful streamed HTTP provider completion, before `LLM_AFTER_RESPONSE`, has positive `usage.output_tokens` and positive `LlmResponse.request_output_duration_ns`; both sums come from that same response. The token numerator is normalized provider-reported `usage.output_tokens`, never visible text or generated-fragment counts. `reported_responses` counts pair-bearing accepted provider completions, while `completed_responses` is the coverage denominator across accepted provider completions; synthetic completions are excluded. Complete-only/non-streaming responses, missing timing, zero output, and failed or cancelled responses contribute no pair, without changing response acceptance or any other metric dimension. No pair yields `request_output: None`; otherwise full coverage requires `reported_responses == completed_responses`, `0 < completed_responses < u64::MAX`, and `overflowed == false`. Merge sums with checked addition, saturate only an overflowing field at `u64::MAX`, and set `overflowed` on any such overflow while preserving an existing true value. `None` contributes no pair and never fills coverage. Record, summary, page, exact-record, and flattened-view reads preserve both optional aggregates; `duration_ms` remains the independent whole-execution duration.

For each accepted measured provider response, `uncached_input_tokens` reports the checked difference between normalized `input_tokens` and `cache_read_input_tokens` only when both are present and subtraction succeeds. Cache-write input remains included in `input_tokens` and is not subtracted. A missing operand or cache-read count greater than input leaves this dimension unreported for that response and MUST NOT change response acceptance or any existing metric dimension. The field uses the existing `TurnMetricCount` coverage and overflow semantics. In serialized `TurnMetricsTotals`, an absent field defaults to the empty unknown count and default-empty values are omitted; measured zero with `reported_responses > 0` remains serialized. Legacy records and summaries are never backfilled by subtracting aggregate input and cache-read totals. The checkpoint format and version envelope do not change.

`TurnMetricsTotals.cache_usage: Option<TurnCacheUsage>` is additive on all totals projections. Omit `None` and decode absence as `None`. Its `input_tokens`, `cache_read_input_tokens` and `reported_responses` are `u64` sums with a common `overflowed: bool`. Count one pair only when the same accepted response reports both dimensions and cache reads do not exceed normalized input. Include measured zeroes. Merge the paired sums and coverage together, saturating and propagating overflow. Never add interval totals to execution totals.

When a legacy record or interval has no pair, use its exact, fully covered input and cache-read aggregates only if individual validity is provable: one response, zero aggregate reads, or exact full `uncached_input_tokens` coverage with a consistent difference. Require a positive nonsaturated response count and reads no greater than input. Apply this before folding individual records, never to guess pairs from mixed summaries. Skip unverifiable records without rewriting history.

Backward-compatible summary decoding (`PROTO-API-06`): adding `subagent_totals` is additive. Legacy serialized `TurnMetricsSummary` values that omit the field deserialize with `subagent_totals = None`; they MUST NOT be interpreted as a zero child aggregate. Serialization omits the field when `None`, and serializes the aggregate when `Some`, including a measured zero.

`TurnMetricsTotals.stream_output` remains the legacy optional field with its exact serialized name and `TurnStreamOutputMetrics` shape. Legacy records and summaries decode an absent field as `None` and preserve/merge present values as raw historical data; new observations never populate it. The additive `request_output` field defaults to `None` when absent and is omitted when `None`. Legacy data is never converted or backfilled into `request_output` using output-token counts, `stream_output_duration_ns`, `duration_ms`, or a former status value. The JSONL journal, checkpoint format, and version envelope are not rewritten or changed.

#### Metric views and pagination

`TurnMetricsView` serializes the fields of `record` at the top level and adds optional `total_tokens`. The combined value is `Some(u64)` equal to the checked sum of the normalized input and output known sums only when `completed_responses > 0` and `< u64::MAX`, both counts have `reported_responses == completed_responses` with `overflowed == false`, and the checked sum succeeds; otherwise it is `None`. Cache-read and cache-write input counts are subsets of input and MUST NOT be added again. `TurnCompletedEvent.turn_metrics` and `SubagentCompletedEvent.turn_metrics` are optional, default to absent when decoding legacy event JSON, and do not replace or change `total_usage` or the existing event topics.

`TurnMetricsPage` contains `records` in the journal's append order, including independent root and child executions, plus `next_cursor`. A supported empty journal returns `Some` with an empty `records` vector and no cursor; unsupported implementations return `None`. Each page has a limit in `1..=64`; `after_record_id`, when supplied, MUST exactly identify a prior unique `record_id` in that same session, and an unknown cursor fails rather than restarting or returning an empty page. `next_cursor` is the last returned record ID only when more records exist. Lease and controller page reads use one non-frozen snapshot per call: later appends may appear on a subsequent page, and no multi-page snapshot token is implied. The controller method uses the exact supplied `SessionId` and its standalone lease read; neither method changes the existing summary semantics or journal/checkpoint format.

Exact-record metric reads (`PROTO-API-06`): `SessionLease::load_turn_metrics_by_record_ids` accepts at most 2,000 supplied IDs; a larger slice returns a limit error without a partial result. The empty slice is supported as `Some(Vec::new())` by supporting stores. Duplicate supplied IDs are deduplicated, unknown IDs are omitted, and returned views are in the journal's append order, with no unrequested records. `SessionController::load_turn_metrics_by_record_ids(session_id, record_ids)` is an optional standalone read of that exact session: it acquires one lease, uses the same cap and result semantics, releases on every completed path, and neither attaches the session nor changes page/summary behavior. Legacy defaults return `None`.

#### Anchored replay

Anchored replay (`PROTO-API-01`, `PROTO-API-06`): `TURN_DISPLAY_ANCHOR_KEY` is reserved for a strict object matching `TurnDisplayAnchor`; anchors are Runtime-authored only. `ExecutionInput` marks the persisted root user message or that execution's child task. `FinalReply` marks only a nonempty accepted `Role::Assistant` message with no tool calls. Root anchors have `record_id == root_record_id`, no direct parent IDs, and no reply ordinal. Child input/final anchors carry both direct parent IDs and the root execution ID; only child final anchors carry a nonzero root-local reply ordinal. Partial parent IDs, wrong-role/shape placement, inconsistent origin, malformed objects, or duplicate/ambiguous matches are ineligible. The ordinal is assigned at the child final append boundary, is distinct and checked without wrapping for each root execution, and orders display only; identity is never inferred from message position, timestamps, or ordinal.

`SessionReplay` leaves the root `DialogMessage` history unchanged and returns child content only as `SessionReplayChildReply { content, anchor }`; it contains no arbitrary child history, tasks, tools, or thinking. The controller uses one standalone lease to load root messages, enumerate existing child registrations once, and load each distinct registered candidate's history at most once. A child final is eligible only when its own input is authenticated by a matching anchor directly or through a trusted recovery retry link and its session/agent/turn/record/root/direct-parent provenance validates through the authoritative registration lineage back to the exact root input. Fork-copied anchors whose `agent_id` differs from the owning history, foreign/unregistered children, copied/forked provenance, and duplicate or ambiguous matches are rejected. Lineage is established from persisted anchors and registrations, not metrics-row presence, so missing intermediate/child metric rows do not erase captured root provenance. No child body is copied into root history or model context.

`max_child_replies` MUST be in `0..=2000`; a larger value returns an error without a partial replay. The controller selects only the latest eligible replies by original root-input order, authenticated attempt order, then distinct ordinal within each actual root execution, then returns them in display order. For consumers displaying child replies inline, child replies belong immediately before their matching root final answer; when no root final exists, they belong before the next root user input or at the end of the transcript. Missing/unsupported child enumeration or an unavailable individual child history omits only affected child replies and preserves ordinary root display. `None` from the controller method means the replay operation itself is unsupported. `load_session_messages` remains root-only with its existing semantics.
`SessionReplay.root_retries: Vec<SessionReplayRootRetry>` carries validated root links in attempt order even when no child replies are requested. Each entry has `original_record_id: String`, `attempt_record_id: String`, `attempt_turn_id: TurnId`. Preserve actual attempt anchors and metric identities.

#### Private child inspection

Under `PROTO-API-02/06/13`, child tool messages and live tool activities may carry `presentation: Option<ToolPresentation>` (absent by default, omit `None`). Project before discarding private metadata. Reference projections retain typed child links but no bridge content in any field or chunk. No additional arguments, raw extras or provider state. Opening the linked child requires its own authorized inspection. Legacy messages use the generic fallback.

Refresh retained live tool presentations from the exact authoritative invocation before returning `SubagentView`. Include `PROTO-API-13` display fields on the corresponding presentation, not a separate child-preview collection. At any depth only a uniquely bound, running direct child may supply current activity. Never traverse nested history, copy inherited context into previews or confuse a resumed generation with its predecessor.

**Private child inspection (`PROTO-API-06`, `DIR-INV-07`)**: Both optional controller queries default to `Ok(None)` for unsupported inspection. A supported list returns `Some` even when empty. Reject missing or retired live sessions, unknown children and invalid lineage, without implicit creation, attachment, subscription, operation identity or publication. Require a registered descendant of this exact session's root (including nested children); guard against cycles and stale incarnations. Return deterministic summaries with child and parent IDs, role, context mode, observed status and optional task summary. Distinguish process-local activity from historical registration; do not invent past outcomes. The view carries that summary, ordered display messages, current live display activity, applicable execution metrics and explicit truncation information.
`ChildConversation.title` and `SubagentSummary.title` are optional immutable display metadata from the original spawn name. List and view expose the same registered title independently of running state or task summary. Omit absent titles on serialization and accept missing fields in older registrations, checkpoints and summaries. Never infer a title from history or a task prompt.
`SubagentSummary` adds optional `failed: bool` and `retryable: bool` fields (omit unknown; accept absent). List and view agree: active execution takes precedence over historical evidence. For inactive children, report failure from the latest authoritative terminal recovery outcome and input-free retry eligibility independently from current recovery evidence. Unknown evidence cannot imply either fact; retry admission always rechecks.

`SessionLease` must explicitly support atomic named child registration or reject fresh named spawns as unsupported. Under the bound session, compare nonblank titles after trimming, case-sensitively, across all registered descendants including stopped and restored children. Commit the immutable original title and identity together or reject without replacing an existing record. Preserve idempotent registration, legacy unnamed registrations, resume and readable legacy duplicates. Names confer no authority.

Under `PROTO-API-06`, `ChildConversation` and `SubagentSummary` expose optional `created_at` and `resumed_at` in Unix milliseconds. Default missing fields to unknown and omit absent values. First registration fixes creation time; only admitted explicit resume updates the latest resume time, never ownership or creation. Preserve unknown legacy creation times. List and detail agree. Storage order remains independent of display order.

Display the selected conversation as the main conversation would appear, including inherited fork context. Include user tasks, visible thinking, answers, tool names, displayed output and results, system notices, errors and authenticated footer data. Preserve call boundaries and visibility controls. Do not expose raw provider continuations, arbitrary metadata, private hook or credential data, or deeply internal state. Use serializable display projections, never raw history dumps. Display bounds and transport limits apply. No legacy reconstruction or invented transient history. Inspection MUST NOT submit input or alter execution, history, focus or parent replay.

`ChildDisplayEvent` (`PROTO-API-02`) carries synchronous borrowed display inputs: execution content and errors, thinking and answer fragments and completed calls, genuine tool starts, chunks and completions including feedback. The optional `CHILD_DISPLAY_SINK` captures them directly at existing output sites. No I/O, asynchronous fan-out, changes to Broadcast delivery or duplicate publications. Each execution shadows any inherited sink. Bound display retention with visible truncation, reconcile fragments and completion without duplicates, and preserve delegated feedback behavior.
Tool activity preserves the actual producer name, call identity, ordered stream chunks, truncation, elapsed time, error and delegated-feedback semantics. A rejection before start still carries its tool name without a fabricated start. Retain visible chunks beside terminal notices; never expose suppressed private error bodies or duplicate streamed output.

Child conversations (`PROTO-API-06`): registration identifies the original owning parent and role/mode in the session already bound to the lease. It never stores a prompt, raw configuration, historical permissions or live state. Identical registration is idempotent; conflicting identity cannot replace an existing registration. Default lease methods report unsupported or missing and cannot admit fresh children without atomic named registration. A history file alone neither proves ownership nor makes a legacy child resumable. Only `SubagentResume` requests explicit continuation under the same parent session; the runtime verifies direct ownership and current authorization (`AGT-API-05`). The child retains its `AgentId`, creates a fresh `TurnId` and scope, and does not fork or replace prior history on resume.

`SubagentSpawner::resume_subagent` and `resume_subagent_presented` parallel the corresponding run methods with `SubagentResume` replacing `SubagentSpec`; default unsupported and presented delegation respectively. Require direct ownership and the original kind’s enabled limit. A supplied task continues the existing conversation; omission uses the same explicit interrupted-request retry contract as root `retry_turn` (`AGT-API-04/05`). No automatic retry on restore. Persist a trusted launch kind before hooks (builtin or custom for their respective bridges, direct for other callers). Direct launches require direct service admission, never a tool bridge. Reject missing original kind or ceilings. A runtime-authored durable link (`AgentRecovery.retry_links: Vec<AgentRetryProvenance>`, omitted when empty; older records also honor a validated current provenance) from each input-free attempt to the original input anchor and its new exact parent lineage supplies replay provenance for the attempt and its descendants, as an alternative to a same-execution input at each lineage step. Retain links as long as dependent replies can be replayed; reject missing, ambiguous or untrusted links and never rewrite or duplicate user input. Require a newly acquired compatible provider pin for active native history or reject without downgrade.

#### Restore, attach and live status

Shared-backend checkpoint preflight follows `PROTO-INV-04`. The participant contract belongs to `rcode-session-store` and the checkpoint subsystem.

Attach (`PROTO-API-06`): `SessionController::attach_session` is a standalone operation whose committed-metadata read is `SessionStore::load_session` — the lease-bound standalone read that waits cancellation-safely like any other acquirer — so attach never performs a passive metadata read and never re-enters the lease. For a session not already live in this process it reads the committed metadata via `load_session`, builds the live handle without calling `create_session`, and registers it atomically; it does not hold or acquire a `SessionLease` across handle construction, preserves history and all present metadata; only missing session settings and model fields may be initialized, and emits no `session.created`. An already-live session is a no-op returning its metadata without calling the store. Two simultaneous attach calls for one ID MUST yield one live handle and both return the stored metadata; a missing stored session surfaces the store's identity error. Attach is explicit: submitting a turn for a stored-but-unattached session keeps the existing unknown-session/auto-create behavior, and this contract prescribes no frontend command.

Stored-session discovery and live status (`PROTO-API-06`): `SessionController::list_stored_sessions` is passive discovery backed by the configured `SessionStore` or `agent_runtime`'s internal fallback when no store is configured. It follows `SessionStore::list_sessions` semantics: ascending `SessionId` order, no session lease, and a deliberately non-atomic listing that skips an entry deleted before its metadata is read while propagating other errors. It reports storage presence, not local liveness, and MUST NOT attach sessions. Its default returns the existing `CoreError::External` unsupported error; an unsupported implementation MUST NOT return an empty vector as a substitute.

`SessionController::read_live_session_status` is a live-only, immediate in-memory read. It does not read `SessionStore`, acquire or wait for a `SessionLease`, attach, or activate a stored-only session. `Ok(None)` means the requested session is actually not live in this process; unsupported implementations return `Err(CoreError::External)` and MUST NOT substitute `None`, `busy: false`, or another pretend idle value. The snapshot is not atomic with a stored-session listing, a journal summary read, or any other source read. `busy` is the authoritative queued-or-running worker state; `turn_active` independently reports an active root execution, so queued-only work is busy but not turn-active. `primary_model` is the currently effective primary `ModelSpec` only when valid and available; it has no invented provider/model default and exposes no raw configuration. `background_busy_count` is populated only when requested, excludes the target session, and uses `Some(0)` for a measured zero and `None` when not requested. None of these additions changes legacy status providers or their values.
`LiveSessionStatus.scope_id` comes from the same authoritative registered live handle as the status fields and is used for the live-incarnation status GET/watch fence and the private `frontend.presentation` routing fence. Correlate an envelope with that current scope (or use its `scope_lineage` to verify the current scope as the publisher's session ancestor); do not accept SessionId-only or arbitrary descendant-scope matches. A presentation requires the exact live session scope and lineage, not its descendants. This does not alter legacy `status.updated` forwarding or routing. `ScopeId` is not serde, wire, RPC, or display data: no new RPC returns it, and the pure status projector does not receive or project it.

### `PROTO-API-07` — Read-only metrics

Enables frontends and user extensions to read live observability snapshots via root `Services` without depending on `rcode-observability` (`CTR-API-02`, `ARCH-INV-02`).

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `AgentMetrics` · Wire | `total_turns: u64`; `total_input_tokens: u64`; `total_output_tokens: u64`; `total_tool_calls: u64`; `failed_tool_calls: u64`; `total_subagents_spawned: u64`; `config_reloads_succeeded: u64`; `config_reloads_failed: u64` | Supports `Default`. |

**`MetricsReader`** (trait, `Send + Sync`)

- `global_snapshot(&self) -> AgentMetrics`
- `session_snapshot(&self, session_id: &SessionId) -> Option<AgentMetrics>`

### `PROTO-API-08` — Command grammar, execution and completion

Enables extensions and frontends to describe slash-command arguments once and share strict execution parsing, pre-admission query/action classification, and tolerant completion without coupling to frontends (`DIR-INV-02`, `ARCH-INV-02`). `CommandRegistry` remains the existing root `Services` service; no command-name whitelist or Core/bus dependency is added.

Caller-bound completion sources may specialize their candidates using the decoded preceding arguments of the current invocation. Both immediate and asynchronous completion must use the same target, grammar and caller isolation. The default delegates to the original input-independent source. Do not expose unrelated command inputs. Global action owners must use root provenance for publication, including when execution receives a forked request scope; this does not relax the daemon subscriber filter.

#### Command descriptors and grammar

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `CommandHistory` (enum) · Wire | `None`; `Process`; `Persistent` | `snake_case` variants. Default: `Persistent`. |
| `CommandInputPolicy` · Wire | `history: CommandHistory`; `echo: bool` |  |
| `CommandSpec` · Wire | `name: String`; `aliases: Vec<String>` (omit); `summary: String`; `grammar: CommandGrammar`; `input_policy: CommandInputPolicy` | `input_policy`: Defaults to persistent history and echo; omitted on the wire when default. |
| `CommandGrammar` · Wire | `alternatives: Vec<CommandAlternative>` | `alternatives`: Complete argument sequences accepted by this command. An empty `arguments` sequence is the explicit no-argument form. |
| `CommandAlternative` · Wire | `arguments: Vec<CommandArgSpec>`; `options: Vec<CommandOptionSpec>` (omit); `input_policy: Option<CommandInputPolicy>` (omit) |  |
| `CommandOptionSpec` · Wire | `name: String`; `long: String`; `short: Option<char>`; `description: String`; `arity: CommandOptionArity`; `repeatable: bool` (default) |  |
| `CommandOptionArity` (enum) · Wire | `Flag`; `Value { kind: CommandArgKind, candidate_source: Option<CommandCandidateSource> }` |  |
| `CommandArgSpec` · Wire | `name: String`; `syntax_label: Option<String>` (omit); `kind: CommandArgKind`; `cardinality: CommandArgCardinality`; `candidate_source: Option<CommandCandidateSource>` (omit) |  |
| `CommandChoice` · Wire | `value: String`; `description: String` |  |
| `CommandArgKind` (enum) · Wire | `Token`; `SessionId`; `Literal { value: String, description: String }`; `Choice { values: Vec<CommandChoice> }`; `FreeTextRemainder`; `RawRemainder` | Tag: `kind`, `snake_case`. Decode one token for `Token` and owner-interpreted `SessionId`; match literals and choices case-sensitively. Free text decodes remaining words preserving intervening whitespace; raw remainder is verbatim. |
| `CommandArgCardinality` (enum) · Wire | `Required`; `Optional`; `ZeroOrMore`; `OneOrMore` | `snake_case` variants. |
| `CommandCandidateSource` (enum) · Wire | `Sessions`; `Context { key: String }` | Tag: `kind`. `snake_case` variants. `Sessions`: Values and safe display metadata come from `CommandCompletionContext::sessions`. `Context`: Values and safe display metadata come from the matching context key. |

- `fn command_input_policy(input: &str, commands: &[CommandSpec]) -> CommandInputPolicy` 

`CommandSpec::usage(&self) -> String` derives complete usage from the visible command name and ordered grammar alternatives, including empty forms, cardinalities, options and their short spellings. Neither the Rust descriptor nor its wire form contains `usage`. Only non-fixed arguments may supply an optional nonempty single-line `syntax_label` for a single value (e.g. `provider/model:level`), falling back to argument name. Render free values as `<label>`, literal spellings as declared, choices as `{a|b}`, optional parts as `[part]`, zero-or-more as `[part...]` and one-or-more as `part...`. Preserve option value kinds, repeatability and descriptions. No command-specific syntax strings or name-based rendering.

Protocol completion derives compact labels and hints from the same grammar: group distinct first branches in declaration order without expanding every suffix; for a selected or suggested subcommand include the matching remaining argument syntax. Use the matched visible spelling, keep insertion text, ordering and descriptions independent of syntax. `/help` and generic usage diagnostics expand the full alternatives. Concrete examples, confirmation instructions and semantic validation remain separate.  Local consumers may request semantic byte ranges over generated syntax (command, fixed term, option, parameter and punctuation) alongside plain text. These ranges are not part of the wire format and are never inferred from user input, arbitrary labels or dynamic descriptions. For multi-alternative `/help` entries put the visible name, aliases when applicable and summary on one group heading, followed by indented full usage alternatives. Single-form commands retain one line.

#### Parsed input and results

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `CommandContext` · Wire | `session_id: Option<SessionId>` (omit); `extra: serde_json::Map<String, Value>` (omit) | Supports `Default`. |
| `CommandByteSpan` · Wire | `start: usize`; `end: usize` | `start`: Inclusive UTF-8 byte offset in the original command line. `end`: Exclusive UTF-8 byte offset in the original command line. |
| `CommandArgument` · Wire | `name: String`; `value: String`; `raw_span: CommandByteSpan` | `name`: The descriptor's name; repeated values produce repeated entries with this name. `value`: Decoded logical value, except `RawRemainder`, which is the exact source text. `raw_span`: Source byte bounds including quotes and escapes; a free-text bound can enclose removed options. |
| `CommandInvocation` · Wire | `command_name: String`; `arguments: Vec<CommandArgument>`; `options: Vec<CommandOptionOccurrence>` (omit) | `command_name`: Always the canonical command name, even when the input used an alias. |
| `CommandOptionOccurrence` · Wire | `name: String`; `value: Option<String>`; `option_span: CommandByteSpan`; `value_span: Option<CommandByteSpan>`; `preceding_positional_count: usize` |  |
| `CommandOutput` · Wire | `content: String`; `is_error: bool` (default); `extra: serde_json::Map<String, Value>` (omit); `presentation: Option<Presentation>` (omit) |  |
| `CommandKind` (enum) | `Query`; `Action`; `Caller` |  |
| `CommandFeedback` (enum) | `Direct, OperationMessage` |  |
| `CommandTerminal` (enum) | `None, Reload` |  |
| `ToolFeedback` (enum) | `Standard, Delegated` |  |
| `PreparedCommand` | Opaque | Non-cloneable, non-serializable result of parsing and classification before admission. |

**`PreparedCommand`**

- `kind(&self) -> CommandKind`
- `feedback(&self) -> CommandFeedback`
- `terminal(&self) -> CommandTerminal`

**`SharedCommand`** (trait, `Send + Sync`)

| Signature | Contract |
| :--- | :--- |
| `spec(&self) -> &CommandSpec` |  |
| `kind(&self, invocation: &CommandInvocation) -> CommandKind` | Pure classification of this complete parsed form; required for every registered command. |
| `feedback(&self) -> CommandFeedback` | Default: `CommandFeedback::Direct`. |
| `terminal(&self, invocation: &CommandInvocation) -> CommandTerminal` | Default: `CommandTerminal::None`. |
| `async execute(&self, scope: &Scope, operation: Option<OperationContext>, ctx: &CommandContext, invocation: &CommandInvocation) -> CoreResult<CommandOutput>` |  |

#### Presentation and caller input

Resolve asynchronous inputs only for the selected caller. Startup and restore use synchronous checkpoint metadata; missing required metadata cannot authorize persistence. A preview invalidates its slot before execution. Only its handler may supply a replacement. Failure never arms it, and only the owning confirm may consume it, once.

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `PresentationTarget` (enum) · Wire | `Message, Popup` | `snake_case` variants. |
| `Presentation` · Wire | `target: PresentationTarget`; `template: String` |  |
| `CommandConfirmation` (enum) | `None`, `Preview`, `Confirm` | Default: `None`. |
| `CommandInputSource` | `key: &'static str`; `candidates: Vec<SegmentedCandidate>`; `list_separator: Option<char>` |  |
| `CommandInputs` | Opaque | Immutable per-command input sources and history refinements (`Clone`, `Default`). |
| `CommandCaller` | Opaque | Non-serializable per-origin continuation state (`Default`). |
| `CallerCommandResult` | `operation_id: Option<OperationId>`; `output: CommandOutput` |  |
| `RegisteredCommand` (enum) | `Shared(Arc<dyn SharedCommand>)`; `Caller(Arc<dyn CallerCommand>)` |  |
| `CommandRegistry` | Opaque | Thread-safe; see registration rules below. |

**`Presentation`**

- `message(template: impl Into<String>) -> Self`
- `popup(template: impl Into<String>) -> Self`
- `push_literal(&mut self, text: &str)`
- `push_timestamp(&mut self, unix_ms: u64, pattern: Option<&str>)`
- `plain_text(&self) -> String`

**`CommandOutput`**

- `presented(presentation: Presentation, is_error: bool) -> Self`

**`CommandInputs`**

- `sources(&self) -> impl Iterator<Item = &CommandInputSource>`
- `completion_sources(&self, input: &str) -> Vec<SegmentedSource<'_>>`
- `history(&self, input: &str, eligibility: CommandHistory) -> CommandHistory`

**`CommandCaller`**

- `insert<T: Send + Sync + 'static>(&mut self, value: T)`
- `take<T: Send + Sync + 'static>(&mut self) -> Option<T>`
- `set_confirmation<T: Send + Sync + 'static>(&mut self, value: T)`
- `take_confirmation<T: Send + Sync + 'static>(&mut self) -> Option<T>`
- `has_confirmation(&self) -> bool`
- `discard_confirmation(&mut self)`

**`CallerCommand`** (trait, `Send + Sync`)

| Signature | Contract |
| :--- | :--- |
| `spec(&self) -> &CommandSpec` |  |
| `checkpoint_sources(&self, scope: &Scope) -> Vec<CommandInputSource>` | Default: empty. |
| `async input_sources(&self, scope: &Scope) -> Vec<CommandInputSource>` | Default: delegate to `checkpoint_sources`. |
| `refine_history(&self, input: &str, sources: &[CommandInputSource], eligibility: CommandHistory) -> CommandHistory` | Default: unchanged eligibility. |
| `confirmation(&self, invocation: &CommandInvocation) -> CommandConfirmation` | Default: `CommandConfirmation::None`. |
| `terminal(&self, invocation: &CommandInvocation) -> CommandTerminal` | Default: `CommandTerminal::None`. |
| `async execute(&self, scope: &Scope, caller: &mut CommandCaller, operation: Option<OperationContext>, ctx: &CommandContext, invocation: &CommandInvocation) -> CoreResult<CallerCommandResult>` |  |

`RegisteredCommand`: `spec(&self) -> &CommandSpec`

**`CommandRegistry`**

- `new() -> Self`
- `register(&self, command: Arc<dyn SharedCommand>) -> CoreResult<()>`
- `register_caller(&self, command: Arc<dyn CallerCommand>) -> CoreResult<()>`
- `get(&self, name_or_alias: &str) -> Option<RegisteredCommand>`
- `snapshot(&self) -> Self`
- `checkpoint_inputs(&self, scope: &Scope) -> CommandInputs`
- `async command_inputs(&self, scope: &Scope, input: &str) -> CommandInputs`
- `confirmation(&self, input: &str) -> CommandConfirmation`
- `async execute_caller(&self, scope: &Scope, caller: &mut CommandCaller, operation: Option<OperationContext>, ctx: &CommandContext, prepared: PreparedCommand) -> CoreResult<CallerCommandResult>`
- `specs(&self) -> Vec<CommandSpec>`
- `parse(&self, input: &str) -> CoreResult<CommandInvocation>`
- `prepare(&self, input: &str) -> CoreResult<PreparedCommand>`
- `async execute(&self, scope: &Scope, operation: Option<OperationContext>, ctx: &CommandContext, prepared: PreparedCommand) -> CoreResult<CommandOutput>`

- `fn parse_command(input: &str, commands: &[CommandSpec]) -> CoreResult<CommandInvocation>`

#### Completion data and helpers

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `CompletionSession` · Wire | `id: SessionId`; `title: Option<String>` (omit); `directory: Option<PathBuf>` (omit); `focused: bool` (default); `busy: bool` (default) |  |
| `CommandCandidateValue` · Wire | `value: String`; `label: String`; `description: String` (default) | `value`: Logical decoded value; completion encodes it for the active lexical context. |
| `CommandCompletionContext` · Wire | `session_id: Option<SessionId>` (omit); `sessions: Vec<CompletionSession>` (omit); `contextual_candidates: BTreeMap<String, Vec<CommandCandidateValue>>` (omit) | Supports `Default`. |
| `CompletionCandidate` · Wire | `insert_text: String`; `label: String`; `description: String`; `trailing_space: bool`; optional `cursor_offset: usize` | `insert_text`: Full lexical insertion for the returned replacement range, not an unescaped value. |
| `CompletionResult` · Wire | `candidates: Vec<CompletionCandidate>`; `hint: String`; `replace_range: Option<(usize, usize)>` (omit) | `replace_range`: UTF-8 byte offsets, start-inclusive and end-exclusive, into the input. |
| `SegmentBoundary` | `end: usize`; `description: &'static str` | Local navigation metadata, not a serialized command descriptor. |
| `SegmentedCandidate` | `value: String`; `boundaries: Vec<SegmentBoundary>`; `label: String`; `description: String` | A display-safe logical leaf with optional intermediate completion stops. `boundaries`: Strictly increasing UTF-8 byte offsets after caller-defined separators. `label`: Display-only metadata for this supplied safe candidate. |
| `ModelCatalogCompletionCandidates` | `providers: Vec<CommandCandidateValue>`; `specs: Vec<SegmentedCandidate>`; `specs_csv: Vec<SegmentedCandidate>` | Safe, precomputed sets matching the distinct catalog candidate sources declared by command grammar. |

- `fn short_session_id(id: &SessionId) -> String`
- `fn completion_id_label(id: &str, title: Option<&str>) -> String`
- `fn session_directory_label(directory: Option<&Path>) -> String`
- `fn complete_input(input: &str, cursor: usize, commands: &[CommandSpec], context: &CommandCompletionContext) -> Option<CompletionResult>`
- `fn model_catalog_completion_candidates(snapshot: &ModelCatalogSnapshot) -> ModelCatalogCompletionCandidates` — Purely projects a preloaded catalog snapshot; it performs no lookup or provider I/O.
- `fn complete_input_with_segments(input: &str, cursor: usize, commands: &[CommandSpec], context: &CommandCompletionContext, source: &str, candidates: &[SegmentedCandidate], list_separator: Option<char>) -> Option<CompletionResult>` — `list_separator` is the active grammar’s optional delimiter for a repeated embedded list.

#### Input and history policy

Input policy (`PROTO-API-08`): command descriptors declare submission echo and history eligibility independently. `None` omits the submission from both histories, `Process` permits only volatile recall, and `Persistent` permits both recall and durable history when available. `CommandInputPolicy::default()` is `Persistent` with `echo = true`; absent command metadata decodes to that default. An alternative inherits its command policy unless it supplies an override. Unannotated descriptors retain their existing JSON shape.

`command_input_policy` is pure and nonexecuting. Use the same raw slash recognition, verb decoding and aliases as `PROTO-API-10`, and the same first successful alternative as strict parsing. Apply its effective policy even if subsequent domain validation or execution fails. For a recognized command with invalid arguments, use the most restrictive history and echo settings across the command and its alternatives; for an ambiguous verb include every matching canonical name or alias. `None` is more restrictive than `Process`, which is more restrictive than `Persistent`; any suppressed echo wins. Ordinary prompts and inputs without a matching descriptor use the default. Resolving policy neither admits an action nor invokes a handler, authorizes input, changes parser diagnostics or returns user text. It does not change the policy-free lexical classifier.

#### Registration and descriptions

Command descriptor and registration semantics (`PROTO-API-08`): `CommandSpec` is a required, serializable grammar-bearing descriptor; there is no coarse `takes_argument`/`arg_kind` mode and no legacy unparsed-argument execution path. A grammar contains one or more complete alternatives; an empty argument list explicitly describes a no-argument form. Strict parsing selects the first complete match in declaration order subject to the reserved-keyword rule below. Tolerant completion merges compatible candidates from viable alternatives in declaration order, retaining the first candidate for an equivalent insertion in the active range. Within an alternative, optional and repeated arguments consume the longest match that still permits the remaining arguments to match. At a grammar position, an exact `Literal` or `Choice` value is reserved against a generic `Token` in sibling alternatives; selecting that keyword branch and then finding an invalid suffix does not fall back to the generic `Token` branch. `SessionId` is a distinct typed branch and may accept the same text when its complete alternative matches. Each argument has a stable non-empty name, kind, cardinality, and optional completion source. Repeated values appear as repeated `CommandArgument` entries. A free-text remainder decodes shell-like segments into one value while retaining whitespace between words; a raw remainder is the exact embedded-syntax source slice. Either remainder is final in its alternative and appears at most once. Literal and choice values are non-empty and unique by value, independently of descriptions; argument names within an alternative are unique. Only token-valued arguments accept ordinary sources; a raw remainder may opt into an explicitly keyed syntax source as specified below. Registration rejects malformed command/alias names, malformed descriptors, duplicate names/aliases, and any alias colliding with a canonical name. Command and literal matching is case-sensitive. Names and aliases are one ASCII command token: `/` followed by one or more ASCII letters, digits, `_`, or `-`. `specs()` returns canonical descriptors in deterministic name order.

All suggested command parts must explain their purpose. Command names and aliases use `summary`; every literal (including subcommands and confirmation tokens), individual choice and named option requires its own description, including fixed option values. Short and long spellings share one description. Both registration paths reject missing, blank or control-bearing static descriptions and summaries before installing the command. No default or legacy string-only choice decoding is provided. Descriptions are display-only and never affect recognition, ordering, policy, or insertion.

Contextual and segmented sources supply nonblank, safe descriptions for the candidates they expose. Each intermediate stop uses its own navigation description, never an arbitrary descendant's description. Ignore undescribed dynamic suggestions before deduplication. Session titles that are absent or blank use a safe session description. Do not infer descriptions from the input or invent candidates for free text or private values.

Registered caller commands may supply safe segmented sources and narrow history through `CommandInputs`. Keyed sources are scoped to the owning descriptor, not global overrides of unrelated commands. Obtain immutable resources outside the pure completion path, without holding registry locks while invoking callbacks. The checkpoint path uses synchronous verified metadata only, never loads dynamic services or writes. Empty or failed source lookup can only narrow eligibility, never make unverified fields durable. Resolve history through the matching command including malformed invocations, enforcing the most restrictive policy; never widen eligibility. Generic interaction callbacks cannot be a prerequisite for unrelated commands.

Confirmation classification is pure and invocation-specific. Only valid registered caller invocations can be previews or confirmations. The current `CommandCaller` holds one private, typed pending confirmation, distinct from its general typed state. The trusted frontend must associate the pending capability with the originating command, caller and exact armed preview generation. Arm only after successful rendering or delivery, bind at input ingress, and consume at most once. Never allow another command to claim a preview, restore an older preview, serialize the private state or accept a client-supplied generation. Failed delivery, cancellation, supersession and disconnect cannot leave a usable confirmation. No command-specific parser, fallback registry or command-name test belongs in Protocol or frontend interaction plumbing.

#### Named options and strict parsing

**Named options**: An alternative may declare optional long `--name` and one-character short `-n` spellings for a flag or a single required separate token value. Canonical names, long spellings, and short aliases are unique within the alternative and do not collide with its positional names. Reject remainder kinds for option values. Only raw, unquoted and unescaped option prefixes are recognized. A standalone `--` ends option recognition and is not a positional word. Numeric negative tokens remain positional unless consumed as values. Unknown options, grouped/attached spellings, missing values and duplicate non-repeatable names (including mixed aliases) reject the alternative. A quoted or escaped option-like word is ordinary data. An explicit terminator allows leading-hyphen text. Alternatives with no options retain their previous behavior.

Parse option occurrences in source order into `CommandInvocation.options`; do not consume any positional slots. Each occurrence uses the canonical name, original byte spans and the count of preceding positional lexical words, excluding the command, options, values and terminator. A free-text argument decodes only remaining positional words, preserves the original gap for source-adjacent words, and joins over removed options with one space. Its span is a bounding span. Once a `RawRemainder` payload starts, no further option or lexer processing applies; preserve the exact raw bytes including apparent options and incomplete quotes. Input policy, strict parsing and completion agree on these rules.

`CommandRegistry::default()` (and `new()`) pre-registers only `/help`, whose grammar explicitly accepts no arguments and whose output is based only on the registry's own `specs()`. `parse_command` and `CommandRegistry::parse` perform strict parsing; `CommandRegistry::prepare` resolves the canonical handler, stores the parsed invocation, and calls the ordinary handler’s required pure `kind(&invocation)` or records `Caller` before any operation admission or ID allocation. Each handler classifies from the full parsed form, never a command-name whitelist. `CommandRegistry::execute` consumes only ordinary prepared values: an independent `Query` receives `None`, a nested `Query` receives `Some(nested())`, and an `Action` receives `Some(root or nested OperationContext)`. It rejects a `Query` with a root completion permit and an `Action` without an operation; it does not create or consume permits. Unknown names, unmatched forms, excess arguments, incomplete quotes/escapes, malformed one-line commands, and parse/kind errors fail before admission. Diagnostics are value-free and exclude original input, argument values, offending tokens, and candidates.
Slash-command recognition (`PROTO-API-08`): `parse_command`, `CommandRegistry::parse`, and `CommandRegistry::prepare` apply the unchanged strict raw-source rule: after leading Unicode whitespace, input must begin with an unquoted and unescaped literal `/`. A slash decoded from quoted or escaped text does not start a command. Strict preparation rejects input without the marker, and tolerant `complete_input` returns `None`; ordinary prompt text is never resolved as a command. Once the marker is present, existing shell-like tokenization and argument grammar apply unchanged. `CommandRegistry::execute` consumes only the already-prepared invocation and does not parse raw text.

The shared lexer treats Unicode whitespace outside quotes as separators; concatenated unquoted, single-quoted, and double-quoted segments form one token. Single-quoted contents are literal. An unquoted backslash escapes the next character. Within double quotes, `\"` and `\\` decode to the escaped character; a backslash before any other character is retained literally with that character. Empty quoted segments form an empty token. Strict parsing rejects an unfinished quote or trailing escape. The parser accepts one command line only. It does not perform shell execution, interpolation, expansion, operators, comments, or wildcard matching. `RawRemainder` is opaque to this lexer after its separator; its owning command validates its embedded syntax. Domain validation and authorization remain with the command owner: completion candidates are suggestions, not an allowlist or permission to execute.

#### Tolerant completion and ID labels

`complete_input` is pure and zero-I/O. It uses the same command resolution, lexer, grammar alternatives, cardinalities, and literal matching as strict parsing, but tolerates an unfinished token/quote/escape solely to identify the argument slot and offer candidates. Tolerant completion never makes an input executable that strict parsing rejects. It matches `Literal`/`Choice` values and explicit `candidate_source` values; `Sessions` reads `CommandCompletionContext::sessions`, while `Context { key }` reads only the corresponding `contextual_candidates` entry. It does not infer candidates from `CommandContext::extra` or hidden application state. Candidate providers supply only display-safe values, labels, and descriptions.

Named-option completion recognizes the same tolerant positions and limits: unused declared name spellings, or value candidates only from the declared value kind/source. It is pure and zero-I/O. Replacement covers the correct complete token, including its suffix, respects byte and UTF-8 boundaries, and validates that an insertion occupies the intended option rather than a positional slot. Do not offer candidates in an opaque raw tail or options after the terminator. A descriptor may opt into syntax-only raw remainder completion from a caller-scoped static source keyed by a preceding decoded token. Preserve raw bytes outside the current atom; never shell-encode inserted embedded syntax. Complete only unambiguous positions (including incomplete arrays and quoted elements), respecting quoted commas, escapes and UTF-8 boundaries. No input echo or actual configuration values. A candidate may place the cursor inside its insertion using a relative UTF-8 byte `cursor_offset` on a valid boundary with no trailing space. Omit it for ordinary end placement.

Session candidates preserve input ordering, match full ID prefixes and title prefixes case-insensitively, and insert the complete escaped ID. Display can show a shortened ID and the recorded directory (middle elision for long names). Pure shared session label helpers are used for popup rows and completion text; display names are inert and never used for path or session lookup.

Completion ID display standard (`PROTO-API-08`): session and child candidates share `completion_id_label`. Start with the terminal-safe ID, middle-elided to at most 16 characters using the same rule as `short_session_id`. Append a nonblank display title as ` (title)` when available. Separate further context from this label with ` — `. Never append collision ordinals or collapse distinct candidates with identical display text. Matching, identity and insertion use the original data; insert the full escaped ID. Plain discovery lists retain full IDs for copying.

`complete_input_with_segments` is a pure, opt-in variant of `complete_input`. It uses supplied safe leaves only when the active grammar selects the matching `Context { key }` source; all segment boundaries are caller-defined UTF-8 byte offsets within decoded leaves. The generic engine does not know model syntax, commands, argument names, or domain separators. When `list_separator` is set by the caller from the active grammar, completion replaces only the list item containing the cursor and preserves every neighboring item and separator. Invalid leaves are ignored rather than cutting a character or guessing boundaries; the ordinary grammar-derived spacing rule still applies only to complete argument slots.

Cursor and `replace_range` values are UTF-8 byte offsets. An out-of-range cursor clamps to input length; an offset within a code point moves backward to its start. Ordinary completion replaces the complete current command/argument token, including quote and escape syntax and any suffix after the cursor; list-aware segmented completion replaces only the current embedded item while preserving all other source bytes. `CompletionCandidate::insert_text` is a full lexical encoding of the candidate's logical value for that slot, not raw candidate text. Replacing the selected range and strictly reparsing must yield the same decoded logical value and argument slot, including the enclosing CSV list; `trailing_space` is appended outside the encoded token only for a complete grammar slot. Completion labels, descriptions, hints, and parser errors MUST NOT echo input text. The embedded syntax exception uses the current atom range and unencoded insertion under the same byte-boundary rules.

The schema supports fixed literals/choices, optional and repeated positions, session-ID suggestions, caller-supplied contextual candidates, decoded free-text remainder, and opaque raw remainder without a command-specific completer or a new service. Existing root `Services` ownership of `CommandRegistry`, daemon `command.list`/`command.complete`/`command.execute`, and their existing request/output DTOs remain the integration path; no Core/bus API or command RPC is added. This API handles registered slash-command input only; ordinary prompts and daemon non-command RPCs are unchanged. Protocol specifies these reusable forms, not built-in command syntax: runtime forms and safety semantics are owned by `AGT-API-09`, `AGT-ACC-17`, and `AGT-ACC-26`; `/config reload` by `CCM-API-01` and `CFG-ACC-17`; and frontend-local forms by `CLI-API-03`, `CLI-API-06`, `CLI-API-08`, and `CLI-ACC-13`.

Protocol owns the pure `model_catalog_completion_candidates` projection over a preloaded root `ProviderRegistry` snapshot. The command grammar declares three distinct `Context` keys: `model.providers` returns enabled-provider candidates; `model.specs` and `model.specs.csv` provide segmented complete `provider/model:level` targets, with a comma separator only for the latter. Offer `auto`, `default` and all distinct explicitly advertised `thinking_levels`, including custom tokens. When no usable levels remain (including an empty array), instead offer both aliases and all seven built-in levels, marking the latter as support unknown in candidate descriptions. Never invent corresponding catalog capabilities; derive labels and descriptions only from safe catalog fields. The shared engine selects by descriptor source. TUI and daemon use this projection directly, without per-key provider requests, changed daemon completion schemas, command-name branches, or model-ID inference. Catalog entries remain suggestions, never a parsing or inference allowlist. Existing `/config` completion behavior and grammar are unchanged.

A shared, pure `complete_input_with_sources` entry point accepts flat contextual candidates and multiple borrowed segmented sources (source key, leaves, optional list separator) in the same grammar traversal. It chooses by the active descriptor argument, not the command spelling. Existing single-source completion delegates to the same logic. `ProviderModelCatalog` exposes a common safe status projection, and `ModelCatalogSnapshot` supplies the aggregate refresh status and count-only summary for action owners; neither publishes events.

#### Caller isolation and presentation

Caller-bound commands (`PROTO-API-08`): both registration paths share validation, deterministic listing and collision rules. A `CallerCommand` prepares as `CommandKind::Caller`. Only `execute_caller` accepts that route; it consumes the prepared invocation exactly once and borrows an exclusive per-origin `CommandCaller`, never serialized, supplied by a trusted ingress rather than request parameters. Ordinary `execute` and caller-bound execution reject the wrong route without invocation. Caller-bound handlers classify their specific parsed form and let the actual owner admit any mutation. Their optional returned ID is the owner-issued correlation, never new completion authority. A handler uses its own private typed continuation, replacing or taking it once; dropping a caller discards all continuations.

An ingress may take an independent registry `snapshot()`, preserving every registered command and alias and binding `/help` to that snapshot. Listing, completion, help and preparation use the same effective registry. A privately composed fallback uses ordinary registration and preparation and may claim only a vacant name. Daemon registry selection never depends on connection type or origin (`DMN-API-03`).

Presentation (`PROTO-API-08/09`): commands can explicitly return a formatted `message` in the main stream or a `popup` for a long result. `CommandOutput::presented` generates the corresponding plain `content` for unstyled clients. Ordinary output omits `presentation` and retains its previous JSON. Explicitly presented replies are private direct responses, never published to a topic, passed to generic display hooks, inferred from `extra` or reinterpreted as business effects. Independently, extensions may publish `FrontendPresentationEvent` on `frontend.presentation` from the exact live session scope matching the payload. No global audience, replay or automatic subscription; this is lossy UI delivery, not operation evidence. `operation.message` is a separate owner-published safe summary and is never derived from, or duplicated by, command output or presentation. `Presentation.quote_blocks: bool` defaults to false and is omitted when false. For an opted-in popup, a sequence of leading Markdown `> ` markers denotes nested quotes. Keep the markers in plain content and RPC; styled clients may render bars. No other Markdown interpretation is implied.

Every producer of a structured popup MUST supply a formatted presentation following the structured popup style in `PROTO-API-09`. This applies equally to command replies and event-driven popups, including future extension commands. Plain `content` alone is not a substitute for that presentation.

#### Operation routing

Command operation classification and propagation (`PROTO-API-08`, `PROTO-API-12`): A trusted frontend calls `CommandRegistry::prepare` after the unchanged raw slash scanner; `prepare` performs strict parsing and, for ordinary shared handlers, calls the parsed handler's required `kind` before admission. The following ordinary ingress rules exclude the separate `Caller` route. Only then does ingress issue one ID and root context for a top-level `Action`, before action admission; a standalone `Query` receives neither an ID nor an operation context. Preview-only and confirmation-prompt forms are `Query`; only the invocation that performs the mutation is `Action`. Nested commands receive `Some(nested())` with the existing ID, source identity, and no new permit, including nested queries. Every direct `SharedCommand::execute` caller likewise classifies the parsed invocation before admission. Outer action handlers retain their root permit and pass only nested contexts to delegated services; only the outer owner publishes the one required `operation.message`. Pre-ingress parse/classification rejection, direct Query, and preview feedback use direct results only and have no operation message. An action rejected at admission returns a correlated error but has no completion or message. A worker rejection after an action has been admitted is a terminal failure owned by that operation and does produce its single failed activity completion and, where the action is message-worthy, its one safe message attempt.

`SharedCommand::feedback()` and `PreparedCommand::feedback()` declare the action presentation route (`CommandFeedback::Direct` by default, `OperationMessage` for owner-published feedback). This declaration never suppresses queries. Caller-bound admitted mutations are owner-published; direct presentation remains for pre-admission results, queries and previews.

The independent `CommandTerminal` capability requests private control delivery for the prepared action, never a second display path. Prepared caller commands may also declare `Reload` by parsed invocation. For this route only, preflight service availability before admission, then pass the trusted source-bound root into `execute_caller`. Reject missing or extraneous contexts. Queries and other caller forms have no such terminal. No command spelling, receipt, or display route implies the capability.

CLI message draining (`PROTO-API-08`, `PROTO-API-12`): Plain/TUI clients establish their global `operation.message` consumer before admitting an action and drain it while awaiting the direct result. They perform a final drain across the operation's terminal boundary before returning to the next prompt, so an already-enqueued best-effort summary is not stranded until later input. This does not wait for observer delivery or change the independent direct result.

### `PROTO-API-10` — Tolerant command-verb classification

Provides pure, zero-I/O lexical classification of the first slash-command verb for callers that need to classify input before strict command parsing. It is generic lexical machinery and defines no command names, descriptor grammar, handler, or privacy policy.

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `CommandNameClassification` | `decoded_name: String`; `raw_span: CommandByteSpan`; `ambiguous: bool` | Include literal `/` in the decoded name. Unfinished quoting or a trailing escape marks ambiguity; return only the unambiguous prefix. UTF-8 byte span excludes uncertain suffix and arguments. |

- `fn classify_command_name(input: &str) -> Option<CommandNameClassification>`

`classify_command_name` skips leading Unicode whitespace and returns `None` unless the first non-whitespace source character is an unquoted, unescaped literal `/`, matching `PROTO-API-08` slash recognition. It uses the tolerant Protocol lexer but reads only the first token. When that token ends at unquoted Unicode whitespace or at input end with balanced quotes and escapes, it returns the fully decoded token and its exact raw span with `ambiguous = false`. When an unfinished quote or trailing escape occurs before the first token boundary, it returns only the decoded prefix before the first unfinished construct, with a raw span covering only that prefix and `ambiguous = true`; it does not return the obscured suffix or any following argument text. Malformed or incomplete quote/escape text after an unquoted separator does not affect the first-token result. Callers may compare a complete name exactly and may conservatively protect an owner-provided name that an ambiguous prefix could still become, but an ambiguous classification is never an executable parse result. The helper neither validates command-name syntax nor resolves a descriptor, parses arguments, relaxes strict parsing/completion, invokes a handler, nor decides whether input is private.

The lexical examples `/con"fig"` and Rust input literal `"/con\\fig"` decode to `/config` when the first token is complete; `/config" hidden ...` instead returns an ambiguous `/config` prefix whose span ends before the unmatched quote. These examples describe lexical behavior only and do not register or define a command. Quoted or escaped leading slashes still return `None`. The result contains no original input or argument text. Command descriptor semantics remain owned by `CMD-API-01` in `contracts/command/spec.md`; Protocol neither duplicates those descriptors nor depends on `rcode-command-contract`.

### `PROTO-API-09` — Status providers and templates

Provides an extension-neutral, synchronous status-item registry for CLI/TUI and daemon frontends (`DIR-INV-02`, `ARCH-INV-02`).

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `StatusBarRegistry` | Opaque | Thread-safe synchronous provider registry. |

**`StatusBarItemProvider`** (trait, `Send + Sync`)

- `key(&self) -> &'static str`
- `value(&self, scope: &Scope, session_id: Option<&SessionId>) -> Option<String>`

**`StatusBarRegistry`**

- `new() -> Self`
- `register(&self, provider: Arc<dyn StatusBarItemProvider>) -> CoreResult<()>`
- `items(&self, scope: &Scope, session_id: Option<&SessionId>) -> BTreeMap<String, String>`

- `const DEFAULT_TOP_STATUS_TEMPLATE: &[&str] = &["{session}"]`
- `const DEFAULT_BOTTOM_STATUS_TEMPLATE: &[&str] = &["{turn_status}", "{background_busy}", "{model}", "config v{config_version}", "cache rate {cache_rate|percent}"]`

#### Template parsing

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `StatusTemplateError` (enum) | `ExpectedStringArray` |  |
| `StatusTemplateStyle` (enum) | `Bold`; `Italic`; `Dim`; `Underline`; `Rust`; `ForegroundRgb(u8, u8, u8)`; `BackgroundRgb(u8, u8, u8)`; `Reset` |  |
| `StatusTemplateToken<'a>` (enum) | `Literal(&'a str)`; `EscapedBrace(char)`; `Placeholder(&'a str)`; `Style(StatusTemplateStyle)` | One borrowed token from a status template; escaped braces are emitted as single braces. |
| `StatusTemplateScanner<'a>` | Opaque | Borrowed single-pass scanner. |
| `PresentationTimestamp<'a>` | `unix_ms: u64`; `pattern: Option<&'a str>`; `zone: Option<&'a str>` | Parsed inline `{ts:<unix_ms>[|<pattern>[|<zone>]]}` presentation timestamp directive. |

- `fn parse_presentation_timestamp(expression: &str) -> Option<PresentationTimestamp<'_>>` — Pure parser for an inline presentation timestamp placeholder body.
- `fn status_template_from_raw(raw: Option<&serde_json::Value>, default: &[&str]) -> Result<Vec<String>, StatusTemplateError>` — Uses `default` only when the raw field is absent; an empty string array is valid. Returns a value-free error for every present non-array or array containing non-strings.

`StatusTemplateScanner<'a>` implements `Iterator<Item = StatusTemplateToken<'a>>`.

- `fn scan_status_template(template: &str) -> StatusTemplateScanner<'_>`
- `fn status_value_needs_summary(key: &str) -> bool` — Pure exact classification of built-in status keys backed by a durable summary.

#### `PROTO-API-11` — Variable declarations and input demand

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `StatusValueDemand` | `session_metadata: bool`; `session_activity: bool`; `background_busy_count: bool`; `primary_model: bool`; `config_version: bool`; `live_session_count: bool`; `turn_metrics_summary: bool` | Supports `Default`. |
| `StatusVariableDeclaration` | `key: &'static str`; `demand: StatusValueDemand` |  |

**`StatusValueDemand`**

| Signature | Contract |
| :--- | :--- |
| `const union(self, other: Self) -> Self` | Combines requirements by logical OR in every field. |

- `fn status_variable_declarations() -> &'static [StatusVariableDeclaration]` — Finite built-in status-display declarations in ascending case-sensitive key order.
- `fn status_value_demand(key: &str) -> Option<StatusValueDemand>` — Returns `None` for an unknown key; otherwise returns its declared input demand.

#### Status projection

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `StatusDisplayInput<'a>` | `session_id: Option<&'a SessionId>`; `title: Option<&'a str>`; `role: Option<&'a str>`; `created_at_ms: Option<u64>`; `busy: Option<bool>`; `turn_active: Option<bool>`; `primary_model: Option<&'a ModelSpec>`; `config_version: Option<u64>`; `background_busy_count: Option<usize>`; `summary: Option<&'a TurnMetricsSummary>`; `live_session_count: Option<usize>` | Supports `Default`. Borrowed facts; absent session means no focus. `background_busy_count` excludes the target and is absent when not requested. |

- `fn safe_status_title<'a>(title: &'a str, known_session_ids: impl IntoIterator<Item = &'a SessionId>) -> Option<std::borrow::Cow<'a, str>>` — Returns a safe single-line title, or `None` for a blank title or one exposing a known ID. The caller supplies every known ID, including the target; this helper never adds a fallback.
- `fn project_status_value<'a>(input: &StatusDisplayInput<'a>, key: &str, known_session_ids: impl IntoIterator<Item = &'a SessionId>) -> Option<std::borrow::Cow<'a, str>>` — Resolves only `key`, borrowing unchanged text and owning only formatted/sanitized output.

#### Variable resolution

Generic built-in status variables (`PROTO-API-11`): `status_variable_declarations()` is the finite, deterministic, static declaration table for every built-in key accepted by `project_status_value`, including `busy`; `status_value_demand` is its exact case-sensitive lookup, returning `None` for unknown keys. `StatusValueDemand::union` combines requirements without allocation. The table is the single source for declared key membership and demand, and `project_status_value` returns `None` for every key without a declaration: `session`, `role` and `session_created_at_ms` require `session_metadata`; `turn_status` and `session_state` require `session_metadata` and `session_activity`; `busy` requires `session_activity`; `background_busy` requires `background_busy_count`; `model` requires `primary_model`; `config_version` requires `config_version`; `live_session_count` requires `live_session_count`; and every summary-backed display key named below requires `turn_metrics_summary`.

`project_status_value` remains the one typed per-key projection for these declarations. `busy` projects `Some(false)` and `Some(true)` as the inert strings `"false"` and `"true"` respectively, and returns `None` when unavailable. `live_session_count` projects a supplied count as a base-10 string, including `"0"`, and returns `None` when unavailable or without an injected value; it is global and does not require focus. `status_value_needs_summary` is true exactly when the declared demand includes `turn_metrics_summary`; it is false for `busy`, `live_session_count`, and all other demands.

Demand names only typed fact categories, not their source, freshness policy, fetch schedule, disclosure policy, or frontend rendering. Protocol does not hydrate values, call `SessionController`/`MetricsReader`, inspect provider registries, or choose which template a caller selects. Provider-owned `StatusBarItemProvider` items remain separate from this built-in declaration table. The existing per-turn `TurnMetricsView` footer projection and `turn_status_value_needs_metrics` retain their distinct contract.

Template scanning and safe projection (`PROTO-API-09`): `scan_status_template` is the single status-template grammar implementation shared by frontends and yields borrowed literal/placeholder slices without allocating a token vector. It recognizes exactly the existing status style tags `{bold}`, `{italic}`, `{dim}`, `{underline}`, `{rust}`, `{reset}`, `{#RRGGBB}`, and `{bg:#RRGGBB}` (six ASCII hex digits); `{{` and `}}` yield one literal brace each. A complete nonempty braced name that is not a recognized style tag is a placeholder; an unmatched brace or empty `{}` remains literal. The scanner does not apply terminal styling and has no UI dependency.

Status expressions use `{key}`, `{key|format}` or `{key|format|zone}`. The scanner keeps the complete borrowed placeholder. `status_placeholder_key(expression: &str) -> &str` returns the base name for declared bar or turn keys with a pipe suffix, otherwise the exact expression, preserving extension names. All placeholder demand, eligibility, lookup and raw projection use that name. Repeated formats share a single raw value. Only rendering clients apply formats, never to template literals or provider-supplied markup. Protocol performs no timezone resolution.

For each top bar, bottom bar or turn footer item containing placeholders, hide the entire item if none resolves to nonempty text. This applies equally to built-ins, extension keys and unknown names. Literal labels and style tokens do not count as values. Zero is a value. Keep literal-only items and items with at least one value, subject to existing whole-surface visibility rules. Filter empty results before joining items. Rendering clients apply this rule without altering raw projections or templates.

Within a retained item, when the template directly encloses a single unavailable built-in placeholder in `(...)`, omit those parentheses and at most one immediately preceding ASCII space. Match only the original template, including formatted placeholders, not substituted data. Preserve measured zero, unknown names' surrounding literals, and parentheses containing other text.

Integer counts default to raw decimal; support `raw`, `grouped` (comma groups of three) and `compact`. Compact leaves values below 1000 intact, otherwise uses decimal K/M/B/T/P/E with one fractional digit, nearest rounding with ties up and carry to the next suffix. Preserve `≥` and truncate lower bounds rather than overstating them. Durations default to seconds with three decimals; support `seconds`, `seconds.0` through `seconds.3`, `ms` and `HH:mm:ss.SSS` or `HH:mm:ss` with total hours. `raw` preserves the projected value. Keep units outside numbers.

Floating-point ratios default to the raw decimal fraction. `fixed.N` displays N fractional digits; `percent` and `percent.N` multiply by 100 and append `%`, defaulting to one fractional digit. N is one digit from 0 through 6. Round the projected decimal half up and retain trailing zeroes. Apply the existing raw fallback to invalid directives.

Unix millisecond timestamps display as `yyyy-MM-dd HH:mm:ss` in the rendering client's local zone by default. Support `raw`, or a pattern composed of `yyyy`, `MM`, `dd`, `HH`, `mm`, `ss`, `SSS` and literal separators, optionally followed by `|local`, `|UTC`, `|±HH:mm` or an IANA zone name. Use the offset at the instant shown. Invalid or unsupported formats, dates or zones fall back to inert raw values. Unknown and unavailable values stay unavailable.

Formatted frontend presentation uses the same `scan_status_template` style, RGB color, reset and brace-escape grammar as status bars. It has no variable environment: ordinary unknown or placeholder expressions remain literal including braces, except explicit inline timestamp directives `{ts:<unix_ms>}`, `{ts:<unix_ms>|<pattern>}`, and `{ts:<unix_ms>|<pattern>|<zone>}` parsed by `parse_presentation_timestamp` (never evaluated as status-bar variables). `<unix_ms>` is an ASCII unsigned decimal Unix millisecond timestamp; `<pattern>` is `raw`, `short`, or a valid timestamp pattern (`yyyy`, `MM`, `dd`, `HH`, `mm`, `ss`, `SSS`, `T`, and non-ASCII-alphabetic separators with at least one field); `<zone>` is `local`, `UTC`, `±HH:mm`, or an IANA zone name. Timezone-aware rendering clients format inline timestamps in the target zone (default client local zone): `short` renders `HH:mm` on the same calendar date in that zone as the client's current time, `MM-dd HH:mm` when within 180 days, and `yyyy-MM-dd HH:mm` otherwise; invalid/unsupported formats, dates, or zones fall back to the inert raw millisecond value. Keep logical newlines, wrap by display width in the rendering frontend and do not execute terminal controls. `push_literal` first closes any lexical ambiguity by escaping an unmatched opening brace in the preceding template, then escapes both brace characters and encodes unsafe controls as visible text so inserted data cannot become markup, timestamp directives, newlines or terminal commands. `push_timestamp` closes any unmatched opening brace before appending `{ts:<unix_ms>[|<pattern>]}`. `plain_text` removes recognized styling only, unescapes braces once, preserves line breaks, neutralizes unsafe controls, and renders recognized inline timestamps purely without system timezone lookup or clock I/O: `raw` emits the raw millisecond digits, `UTC` and valid fixed `±HH:mm` offsets render directly (`yyyy-MM-dd HH:mm` for `short`, `yyyy-MM-dd HH:mm:ss` by default), omitted/`local` falls back to UTC with a trailing `Z`, and invalid patterns, out-of-range dates (`0000..=9999`), or named zones unsupported without a timezone database fall back to the inert raw millisecond value. No automatic status evaluation or rescanning of data.

**Structured popup style (`PROTO-API-09`)**. For sections, records, key/value lists, tables and status summaries, producers MUST use semantic foreground colors and style tags, not an undifferentiated text dump or a single color for the whole body. Apply the following shared roles wherever present, including partial results, warnings and failures. Frontends render the supplied presentation without command-specific parsing.

| Role | Foreground and emphasis |
|---|---|
| Section or group heading | `{#58A6FF}{bold}` |
| Primary identifier or field key | `{#C4A7FF}{bold}` |
| String or successful/active state | `{#6FCF97}` |
| Numeric value, count or quantity | `{#FFB86C}` |
| Boolean literal | `{#B77CFF}` |
| Instructions, time windows, reset times or application timing | `{#7DC4FF}` |
| Source or provenance | `{#4F8FE6}` |
| Secondary label or neutral value | `{#8A9BA8}` or `{#A0A9B2}` respectively |
| Delimiter, annotation, absent or unavailable value | `{#808080}` |
| Warning or degraded state | `{#C8A96A}` |
| Error or failed state | `{#CF8E8E}`, with `{bold}` for the error heading |

Group related fields together, separate peer sections with a blank line and keep descriptions in the normal foreground. Scope each style to its semantic span with `{reset}` so neighboring text does not inherit it. More specific component rules govern specialized visualizations such as quota thresholds. Free-form prose, transcripts and code retain their own formatting; structured headers and metadata around them still follow this rule.

Use `push_literal` for dynamic values. Every state MUST remain distinguishable by text or a labeled symbol without color. The plain projection MUST preserve the same information, ordering and logical line breaks without exposing style tokens. Verify both representations when adding or changing a structured popup.

`status_value_needs_summary(key)` is true exactly for `last_root_turn_status`, `last_root_turn_completed_at_ms`, `last_root_turn_duration_ms`, `recorded_root_turns`, `recorded_subagent_turns`, `provider_completed_responses`, `tool_successes`, `tool_failures`, `input_tokens`, `output_tokens`, `cache_rate`, `cache_read_input_tokens`, `cache_write_input_tokens`, `subagent_provider_completed_responses`, `subagent_tool_successes`, `subagent_tool_failures`, `subagent_input_tokens`, `subagent_output_tokens`, `subagent_cache_read_input_tokens`, and `subagent_cache_write_input_tokens`. Frontends apply the classifier to selected top/bottom placeholder base keys only, ignoring literals, escapes and styles; request a durable summary only on a match.

`project_status_value` accepts only typed facts in `StatusDisplayInput`; it never accepts `ScopeId`, `StatusBarRegistry::items()`, arbitrary provider strings, raw config, or raw JSON, and computes only the requested key. For `session`, `session_id: None` is valid no-focus input and returns no label. With a target, it calls `safe_status_title` with the target and other known session IDs; the helper rejects blank titles and titles containing any complete nonempty known ID, and otherwise replaces Unicode control characters with spaces, borrowing unchanged text when possible. The helper has no fallback; only the `session` display key maps its `None` result to the CLI's exact generic label `"session"`. `turn_status` preserves the CLI's ID-free `"turn running"` value when either supplied activity fact is true, is empty when both are known false, and is absent when activity is unknown or there is no focus. `session_state` is `"busy"` when either `busy` or `turn_active` is true, `"idle"` only when target metadata exists and both are known false, and `"unknown"` otherwise, including no focus. Missing values are never fabricated as idle. Values are inserted as inert text and never reparsed as placeholders, braces, or style tags. Existing provider and registry behavior remains unchanged.

The projector recognizes the summary-backed keys above plus `session`, `role`, `turn_status`, `background_busy`, `busy`, `model`, `config_version`, `session_state`, `session_created_at_ms` and `live_session_count`; unknown keys return `None`. `background_busy_count: None` returns `None`, `Some(0)` preserves the existing empty display, and a positive count uses the existing background-busy label. `role` renders the selected main role name or an empty string. `model` is rendered only from `primary_model`; `session_created_at_ms` comes from `created_at_ms`; global `config_version` and `live_session_count` remain projectable without focus.

`cache_rate` uses the focused session's committed `totals` including nested children. `turn_cache_rate` uses only the selected turn interval or legacy execution. Both divide paired cache-read tokens by paired input tokens (`PROTO-API-06`), projecting the `f64` fraction as a raw decimal string. Exclude unpaired responses from both sums. Missing pairs, zero total paired input, invalid counts or paired overflow yield no value; measured zero hits with positive input yield zero.

Summary-backed keys map lazily from the supplied `TurnMetricsSummary`: absent target or summary, absent last-root records, legacy `subagent_totals: None`, and token dimensions with no reporting responses return `None`, not zero. Root/session totals come from `totals`; child-only values come from `subagent_totals`, never subtraction. Token dimensions are exact only when every completed response reported them and they did not overflow; partial coverage, overflow, and saturated counters remain lower bounds (`≥<known_sum>` / `≥<value>`). A measured zero remains distinguishable from unknown. Callers obtain durable summaries only when a selected top or bottom template contains a summary-backed placeholder; the default title-only top template creates no journal demand. Each call formats only the requested key.

Status invalidations and derived bar refreshes continue to follow `CTR-EVT-02`: scoped attach and worker-activity invalidations are the canonical session-domain source, while the root/global `live_session_count` event remains a single value-free invalidation, not a provider value. The `ScopeId` lineage fence applies only to new live-incarnation status GET/watch correlation; it does not change legacy `status.updated` routing. A bar refresh may derive from canonical sources but cannot replace the session invalidation. Per-connection watch routing and coalescing remain frontend-owned and add no topic or change to `StatusBarUpdatedEvent`.

`StatusBarRegistry::default()` creates an empty registry, and provider-owning extensions share it through root `Services` using `scope.get_or_init_service(StatusBarRegistry::default)`. `register` rejects duplicate keys with `CoreError::External`. `items` evaluates providers synchronously and returns every `Some(value)` in deterministic key order (including empty strings), omitting `None`; registry access and provider callbacks perform no I/O or asynchronous work. `StatusBarUpdatedEvent` is declared in `PROTO-API-03`; `topics::STATUS_BAR_UPDATED` is the `Broadcast` topic `"status_bar.updated"`. Its existing provider-update semantics are unchanged (`session_id: None` means global, `key: None` means all provider items). The runtime-owned `key: Some("live_session_count")` event is the root-scoped global invalidation defined by `CTR-EVT-02`, not a provider key/value: it carries no count or session IDs and does not appear in `StatusBarRegistry::items()` or provider-value status results. A frontend that requests this derived value reads it separately from process-local live membership through `SessionController`, not from the synchronous registry.
Shared template defaults and raw-field parsing (`PROTO-API-09`): The three shared string arrays are configured only at the top-level `[frontend]` paths `frontend.top_status_bar`, `frontend.status_bar`, and `frontend.turn_footer`, respectively; frontends do not read the legacy CLI-specific paths or use them as fallbacks. `top_status_bar`, `status_bar`, and `turn_footer` use `DEFAULT_TOP_STATUS_TEMPLATE`, `DEFAULT_BOTTOM_STATUS_TEMPLATE`, and `DEFAULT_TURN_FOOTER_TEMPLATE`, respectively. `status_template_from_raw` returns the supplied default only for an absent field; a present JSON array of strings, including an empty array, is returned as-is, while every other present shape returns `StatusTemplateError::ExpectedStringArray` without including the raw value in diagnostics. This pure helper lets a config owner interpret an effective raw field without depending on the CLI extension or its validator; the template grammar and rendering behavior remain unchanged.

#### Per-turn footer projection

- `const DEFAULT_TURN_FOOTER_TEMPLATE: &[&str] = &["in {turn_uncached_input_tokens|compact}", "out {turn_output_tokens|compact}", "cached {turn_cache_read_input_tokens|compact} ({turn_cache_rate|percent})", "{turn_duration_seconds} s", "~{turn_estimated_output_tokens_per_second} tps"]`
- `fn turn_status_value_needs_metrics(key: &str) -> bool` — True exactly for built-in per-turn metric placeholders.
- `fn project_turn_status_value(view: &TurnMetricsView, key: &str) -> Option<String>` — Projects one known key from one exact execution record; unknown/unreported values are absent.

The recognized per-turn keys are exactly `turn_input_tokens`, `turn_uncached_input_tokens`, `turn_output_tokens`, `turn_cache_rate`, `turn_cache_read_input_tokens`, `turn_cache_write_input_tokens`, `turn_total_tokens`, `turn_completed_at_ms`, `turn_duration_ms`, `turn_duration_seconds`, and `turn_estimated_output_tokens_per_second`. `turn_status_value_needs_metrics` is true only for those keys. `project_turn_status_value` computes only the requested key and returns `None` for unknown keys or unavailable values. The retired `turn_output_tokens_per_second` name is not an alias: it is unknown, returns `None`, and does not make `turn_status_value_needs_metrics` true. Every present value is a base-10 numeric string with no embedded description or unit; the only nonnumeric prefix is `≥` for a truthful lower bound. Input, output, cache, and uncached-input token dimensions are unknown without reported responses, exact only with a positive nonsaturated completed-response count, complete response coverage, and no overflow, and otherwise use `≥<known_sum>` for partial coverage, overflow, or saturation; measured zero is `0`. Cache-read and cache-write values remain distinct and are not double-counted. `turn_total_tokens` is available only when the existing exact `TurnMetricsView.total_tokens` is `Some`; `turn_input_tokens`, `turn_cache_write_input_tokens`, `turn_total_tokens`, and `turn_completed_at_ms` are available recognized keys but are intentionally absent from the shared default.

`turn_completed_at_ms` preserves raw Unix milliseconds; it never fabricates a start time. Both `turn_duration_ms` and `turn_duration_seconds` project raw elapsed milliseconds as base-10 strings with `≥` at `u64::MAX`. The rendering client converts to seconds with integer arithmetic.

`turn_estimated_output_tokens_per_second` is present only when `request_output` exists, `0 < completed_responses < u64::MAX`, `reported_responses == completed_responses`, both paired sums are positive, and `overflowed == false`; missing pairs, incomplete coverage, saturation, or overflow return `None`. Divide `output_tokens * 10^10` by the summed successful-request durations in nanoseconds using `u128`, rounding to the nearest integer tenth, ties upward. Return a numeric string such as `12.3`, without a unit. Never consult legacy `stream_output` or fall back to wall time. Runtime duration starts after lease admission, includes execution waits and tool work, and ends at record creation before journal I/O and completion hooks. Raw projector values are identical across frontends. Preserve inert substitution, empty-item filtering, and existing session-summary keys. The explicit five-item `DEFAULT_TURN_FOOTER_TEMPLATE` is the single absent-field default; an explicit empty array disables the footer.

### `PROTO-API-12` — Operation identity and feedback

Defines generic correlation, activity-completion, and safe operation-message primitives for trusted frontends and operation-owning services. It does not define command grammar or a CQC editor API, grant authorization, or add a Core capability.

#### Operation identity

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `OperationId` · Wire | Opaque string | Transparent wire form; not a credential. |
| `OperationIdIssuer` | Opaque | One process-wide issuer shared through root `Services`. |

**`OperationId`**

- `as_str(&self) -> &str`

**`OperationIdIssuer`**

| Signature | Contract |
| :--- | :--- |
| `new() -> Self` |  |
| `issue(&self) -> CoreResult<OperationId>` | Atomically issues a non-reused process-local ID; exhaustion fails before admission. |

#### Private reload completion

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `ReloadTerminalStatus` (enum) | `Applied`; `Partial`; `Unchanged`; `Failed(SafeReloadFailure)` | Non-serializable typed terminal result, delivered only on the initiating operation's private route. |
| `SafeReloadFailure` (enum) | `Source`; `Validation`; `Rejected`; `ObserverPanicked`; `Cancelled`; `Unavailable`; `Other` | Closed safe codes only; never contains error or warning text. |
| `ReloadTerminalEvent` | `operation_id: OperationId`; `status: ReloadTerminalStatus`; `version: Option<u64>` |  |

**`ReloadTerminalObserver`** (trait, `Send + Sync`)

Non-blocking delivery into the one slot reserved for an explicit CLI reload before admission.

| Signature | Contract |
| :--- | :--- |
| `deliver_reserved(&self, event: ReloadTerminalEvent)` | MUST deliver unless that frontend is gone or the route has been sealed. |

#### Completion ownership

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `OperationContext` | Opaque | Non-serializable. Nested contexts retain identity and the private reload route, but cannot complete the outer action. |
| `ActivityCompletionPermit` | Opaque | Single-owner, non-cloneable, must-use authority to construct the outer completion event. |

**`OperationContext`**

| Signature | Contract |
| :--- | :--- |
| `new(operation_id: OperationId) -> Self` | Constructed once by trusted direct ingress, or by the trusted consumer admitting an event-driven action with its already-issued ID. |
| `with_reload_terminal_observer(operation_id: OperationId, reserved_slot: Arc<dyn ReloadTerminalObserver>) -> Self` | Trusted explicit CLI-reload ingress creates a root completion context and captures one reserved private slot before admission. |
| `operation_id(&self) -> &OperationId` |  |
| `is_completion_owner(&self) -> bool` | True only when this context owns the root activity-completion permit. |
| `nested(&self) -> Self` | Same operation ID and shared private reload slot, with no completion permit. |
| `notify_reload_terminal(&self, status: ReloadTerminalStatus, version: Option<u64>) -> bool` | Claims the one-shot private reload slot and delivers non-blockingly when its route is live. Returns true iff this call claimed the slot, independent of frontend teardown. |
| `take_completion(self) -> Option<ActivityCompletionPermit>` | Consumes the context; returns a permit only when this was the root owner context. |

**`ActivityCompletionPermit`**

- `into_event(self, kind: String, status: ActivityStatus, session_id: Option<SessionId>) -> ActivityCompletedEvent`

#### Result envelopes

| Type | Fields or variants | Rules |
| :--- | :--- | :--- |
| `ActivityStatus` (enum) · Wire | `Succeeded`; `NoOp`; `Partial`; `Failed`; `Cancelled` | `snake_case` variants. |
| `OperationResult<T>` · Wire | `operation_id: OperationId`; `outcome: T` | Direct result envelope; wire shape is `{ "operation_id": ..., "outcome": ... }`. |
| `SessionCloseOutcome` · Wire | `closed: bool` | `closed`: False means the session was not live and no close transition occurred. |
| `TurnCancelOutcome` · Wire | `accepted: bool` | `accepted`: True means cancellation was accepted for a matching active turn; it is not terminality. |
| `SessionDeleteStatus` (enum) · Wire | `Deleted`; `NotFound`; `ClosedButNotDeleted` | `snake_case` variants. |
| `SessionDeleteOutcome` · Wire | `session_id: SessionId`; `status: SessionDeleteStatus`; `was_live: bool` |  |

**`OperationReloader`** (trait, `Send + Sync`)

- `async reload_operation(&self, operation: OperationContext) -> CoreResult<OperationResult<ConfigReloadOutcome>>`

Operation-message construction preserves the existing status and trusted `OperationSource` attribution. `OperationMessage::background` and `ActivityCompletionPermit::into_message_and_event` take the required `kind: &'static str` immediately before `content`; the latter retains the permit's operation identity and returns the corresponding activity event and one message.

#### Correlation and authority

`OperationId` is an opaque, non-credential correlation value issued by the one process-wide `OperationIdIssuer` in root `Services`, shared by every trusted frontend and concurrent connection. IDs are non-reused, not derived from JSON-RPC, session, turn, or event-envelope IDs, and are issued only for actions after command parsing/classification and before action admission/execution; rejected parse/classification has no action ID. A standalone query has no operation ID or context; a nested query inherits the outer ID through `nested()` without a completion permit. Each admitted outer action has exactly one issuer ID; nested actions never mint another. First-session-prompt creation and the ensuing turn submission are separate outer actions with distinct IDs.

`OperationContext::new` creates the one root context, including its non-clone completion permit. For direct actions, trusted ingress passes that root context and its trusted `source_id` to exactly one owner; event-driven submission consumers create the sole root from the already-issued frontend ID and source identity after admission. `CommandKind::Action` handlers retain the root permit and source identity and pass only `nested()` contexts to delegated services; the registry and Agent wrappers never consume or publish on their behalf. The `/config reload` handler transfers its root context to `OperationReloader`, which consumes the permit only when it is root. Standalone command queries receive no context; nested queries receive `nested()` and never a completion permit. Parse/classification rejection has no ID or completion; rejected action admission has a correlated error but no completion. The actual root owner consumes the permit and makes one `topics::ACTIVITY_COMPLETED` publication attempt for every admitted action terminal outcome, including no-op, failure, and cancellation. For the message-worthy actions specified below, that same outer owner makes one `topics::OPERATION_MESSAGE` publication attempt from the trusted source identity before returning the terminal direct result; neither nested delegates nor result/event consumers make another attempt. Both are independent best-effort `Broadcast` attempts and do not wait for listeners. The activity event uses the actual owner's scope; the operation message uses the root/global scope and contains no session-routing key. A failed message attempt does not rewrite the typed result; required `Reliable` lifecycle publications follow the ordered rules below.

`ActivityCompletedEvent` is the internal value-free terminal indication containing `operation_id`, a source-defined stable safe `kind` code, `ActivityStatus`, and an optional internal `session_id` routing key. `kind` MUST NOT contain a slash-command name/grammar, user input, or other user-controlled text. The `session_id` field is skipped by serialization and never appears in a wire payload. The event envelope uses the actual action owner's scope and lineage; it is not rebased merely to force global or session delivery. `session_id: Some(...)` marks a session-targeted action, and `None` is reserved for genuinely sessionless actions. A missing live session scope does not turn a session-targeted action into a global action. Activity supplements actual lifecycle/state events and never establishes or implies state by itself.

The typed `OperationSource` on contexts, caller state and submitted turns is trusted ingress metadata; nested operations and children preserve it. `OperationMessage.source` projects to exactly one neutral identifier (`source_id`). Actual watcher, signal and internal reloads without operation context use the same publisher with no operation ID. A failed, cancelled or exhausted child gets one summary from its execution owner; `ToolCallCompletedEvent` carries internal `ToolFeedback` (`Standard` or `Delegated`) so delegated diagnostics do not also present the model body. Neither this marker nor the internal turn source changes existing wire payloads.

#### Message kinds and ownership

Message-worthy operations (`PROTO-API-12`, `CTR-EVT-03`) are admitted session create, close, delete, or model-mutation actions and admitted configuration reloads; each has exactly one `operation.message` attempt by its actual outer action owner, independent of the separate activity completion and actual lifecycle/config events. A caller-bound ConfigEditor action emits one per admitted mutation, including no-ops and failures; reads, previews, confirmation prompts, `NoEntries`, and other non-actions use only their private direct result. The same rule applies to CLI fallback paths. Summaries report only safe target/result facts and relevant counts, versions, or status; admitted no-op/partial/failure outcomes use safe status rather than raw errors. Configuration rejections include the actionable public owner diagnostic (`CTR-API-05`). Direct queries, previews, pre-admission errors, and parse/classification rejection never publish a message. A message is not evidence of state; consumers rely on the authoritative state/event or direct result as before.
Provider management follows `CTR-EVT-03` and `PCM-API-01`: one correlated action summary, plus independent challenge and terminal notices for an admitted asynchronous attempt. Only the user-facing challenge is covered by the explicit authorization disclosure exception.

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
| `BALANCE_REBALANCE` | `balance.rebalance` | One outer admitted command or RPC action owner, including no-op and failure; never repeated on pending cutover. |
| `PROVIDER_AUTH_ACTION` | `provider.auth.action` | Management action owner (admission, cancellation, logout, registration removal or reconciliation) |
| `PROVIDER_AUTH_CHALLENGE` | `provider.auth.challenge` | Authorization reporter, once on challenge readiness |
| `PROVIDER_AUTH_RESULT` | `provider.auth.result` | Authorization reporter, once on termination |
| `VAULT_KEY_FILE_FALLBACK` | `vault.key_file_fallback` | Vault extension (`VEX-API-03`) |
| `VAULT_KEY_MIGRATED` | `vault.key_migrated` | Vault extension (`VEX-API-03`, `VEX-API-05`) |
| `CONFIG_EXTENSION_CONFLICT` | `config.extension.conflict` | Loader (`CFG-API-10`); one background warning listing only admitted public conflict paths, never values |
| `CONFIG_EXTENSION_RESTART_REJECTED` | `config.extension.restart_rejected` | Loader (`CFG-API-10`); aggregate background warning for rejected restart overrides. |

An autonomous catalog-load summary uses `kind = operation_message_kinds::MODEL_CATALOG_REFRESH`, `source_id = "internal"`, and no `operation_id`, once per provider load; an admitted explicit refresh uses the same kind, the caller's trusted source, and one aggregate summary for the action. A successful per-provider snapshot is committed and its `models.updated` attempt precedes that summary. Failed, cancelled, stale, or superseded discovery never emits `models.updated`; summary content MUST remain safe and must not echo untrusted provider/model text.

First use of automatic local key-file fallback is a best-effort global background warning (`VAULT_KEY_FILE_FALLBACK`, `source_id = "internal"`, no `operation_id`, `ActivityStatus::Partial`). Explicitly warn that obtaining both files defeats protection. Do not expose paths, credentials or backend errors. No user operation is implied.
Explicit file custody is silent. A completed explicit custody migration emits a separate `VAULT_KEY_MIGRATED` warning with the same routing and status, stating direction and backup implications without paths or secrets.

For all `operation.message` producers, a safe target is a generic target description unless its public label is known to be owner-generated or explicitly designated public by Protocol. A registered child name is a public display label for child diagnostics, including when supplied by a spawn tool. Render it as safe inert text; this exception does not authorize any other argument. Neither successful lookup nor sanitizing, truncating or recognizing the shape of a caller-assigned ID establishes that provenance. This restriction applies to summaries, not the structured identifiers of private results or lifecycle events.

#### Operation results and lifecycle events

Every actual public lifecycle event carries `operation_id: Option<OperationId>` when causally tied to an admitted operation; unrelated/background events use `None`. The producer runs all mutable payload hooks first, then stamps the trusted operation ID as the final payload mutation immediately before publication; hooks cannot forge, clear, or replace it. `session.created`, `session.closed`, `session.deleted`, `session.metadata_updated`, `session.turn.submitted`, `session.turn.started`, `session.turn.completed`, `agent.subagent.spawned`, and `agent.subagent.completed` otherwise retain existing payload fields, scopes, envelope IDs, and ownership. Nested events carry the same outer ID when causally part of that operation. Core-owned config events remain unchanged and report actual facts. Activity uses the actual action-owner scope; session-targeted completions are routed only to explicitly subscribed clients for that exact session, while safe global subscriptions receive only genuinely sessionless completions. `operation.message` is separately root/global and contains no session ID; it does not replace or duplicate any lifecycle fact. Explicit subscriptions, live-scope authorization, trusted provenance, no-replay cutoffs, and best-effort client forwarding remain independent. For lifecycle events, a root-lineage event is never routed to a session stream by payload `session_id` alone; activity's private session-routing key follows the distinct rules above.
Connection-level event delivery remains explicitly controlled: only an explicit `events.subscribe` or `events.unsubscribe` for an eligible live session or safe global scope changes that connection's event stream. Session creation, turn submission, an operation ID/issuer, source identity, and creator status never implicitly enroll or route a connection; status GET/watch is a separate control plane. The daemon requires an explicit global selector for `operation.message`; its subscription acknowledgement returns the subscribing connection's own trusted `source_id`, which clients may compare locally. Subscription-control queries return direct replies only and publish no activity or event-bus control notifications. Wire notifications go only to currently subscribed clients, best-effort without replay or a creator exception. This does not alter the in-process `Reliable`/`Broadcast` EventBus modes or define daemon wire DTOs/barriers.

Direct business-action results use `OperationResult<T>` with the same `operation_id` as producer events; they are independently awaitable without daemon observer/client delivery or event receipts. They are not independent of required in-process `Reliable` publication: the owner completes required event publications in their established order before returning the terminal result, and publication errors retain the publisher's actual outcome. The separate `activity.completed` and `operation.message` `Broadcast` attempts never substitute for the result and their delivery failure does not rewrite it. Correlated JSON-RPC errors carry the ID in `error.data`; Core error text is not activity or message content. `CommandOutput` remains inert; a TUI/Plain frontend may display direct command text or safely rendered error text, but MUST NOT derive, duplicate, or suppress operation messages, notifications, focus, refresh, history, or state from content, `is_error`, `extra` (including successful informational `deleted_session_id`), result success/error, or publication IDs.

`SessionController` direct action methods (`create_session`, `attach_session`, `close_session`, `update_session_metadata`, `patch_session_model`, `cancel_turn`, `delete_session_confirmed`, and `submit_turn_and_wait`) accept one `OperationContext` and return `CoreResult<OperationResult<...>>`. Root calls make the controller the activity and message owner for session create/close/delete/model-mutation actions; calls nested inside a shared command publish actual lifecycle facts with the same ID and leave both activity and message publication to the outer permit holder. Each message-worthy action produces at most one summary from its actual safe outcome; a consumer of `session.created`, `session.closed`, `session.deleted`, or `session.metadata_updated` never emits a second notice. Model edits from CLI and RPC use the same owner-serialized `patch_session_model` path and the store's one-lease atomic patch; Agent/runtime callers use the same per-live-incarnation serialization and MUST NOT hold an external same-ID `SessionLease`. `delete_session_confirmed` remains separate from live-only close, consumes the store's under-lease `StoreDeleteOutcome` without a prior listing, and emits `session.deleted` only for `Deleted`. It returns `Deleted` for actual deletion, `NotFound` for absence without a preceding live close, and `ClosedButNotDeleted` when a live close occurred but deletion was absent or failed; that latter case is `Partial` and preserves only the actual `session.closed` event. A deletion error with no preceding live close remains a direct error. Internal fallback storage follows the same contract.

`SessionController::submit_turn_and_wait` is the direct terminal-turn entry: direct ingress supplies a root `OperationContext`, while a nested caller supplies `nested()`. It submits one input through the same admission/work path as event-driven `SESSION_TURN_SUBMITTED` and returns `OperationResult<TurnCompletedEvent>` from the actual accepted job. It MUST NOT execute the same input both directly and through a submission event. The result does not wait for `SESSION_TURN_COMPLETED` observation, but is returned only after the owner's required in-process `Reliable` lifecycle publications complete in order. Every accepted job settles exactly once, including a queued job cancelled by session close; that job returns a typed `Cancelled` terminal event with its original turn operation ID and still publishes its ordered reliable completion. Rejection before admission is a correlated direct error without activity completion. If an admitted event-driven `turn.submit` is rejected by the worker, the correlated error is returned and its action owner emits exactly one failed activity completion, but no fabricated `session.turn.completed` event. A worker rejection does not count as an accepted job. A first-prompt flow uses one operation ID for session creation and a distinct issuer ID for the subsequent turn submission. `cancel_turn` returns admission-only `TurnCancelOutcome { accepted }`; acceptance does not assert that the original turn has ended or that side effects were rolled back.

#### Reload and configuration operations

`OperationReloader` is object-safe and uses `async_trait`. The ConfigLoader extension registers its implementation as `Arc<dyn OperationReloader>` in root `Services`, separately from Core's `Arc<dyn rcode_core::ConfigReloader>`; it adapts `ConfigReloader::reload_now` without changing that Core API or Core event fields. When passed a root permit, Loader owns activity completion and the single configuration-reload `operation.message` attempt; when passed a nested context, it leaves both to the outer owner. On every admitted explicit CLI reload terminal path Loader also attempts the private recovery signal as specified below. This covers `Applied`, `Partial`, `Unchanged`, rejection/source failure, and committed observer-panic failure; the safe public summary includes the public owner diagnostic for validation failures but excludes raw errors/warnings, submitted or filesystem paths, and values. `Unchanged` may still publish the actual `config.restart_required` fact when the final pending path is cleared. Direct results do not await observers. Core `config.*` topics retain their existing `Broadcast` mode and order; they are not upgraded to `Reliable` or treated as a delivery barrier. Neither event observation nor private status is a substitute for actual state. Protocol imports no `ConfigContract`, daemon, or frontend transport types; config-editor private events remain owned by CQC.

`OperationContext` is the trusted, non-serializable handoff for explicit CLI reload's private typed recovery route. Trusted CLI ingress reserves exactly one delivery slot for the initiating frontend and captures it with `with_reload_terminal_observer` before action admission; `nested()` shares the same `Arc`-backed slot while carrying no outer completion permit. `ReloadTerminalObserver::deliver_reserved` is synchronous and non-blocking: it MUST deliver to the reserved slot unless the frontend is gone or the route is sealed, and the slot cannot be dropped as full while that route remains present. `notify_reload_terminal` constructs the event using the context's operation ID and atomically claims the slot before one delivery; it returns false only when no slot exists or a nested caller already claimed it. The private, non-serializable `ReloadTerminalEvent { operation_id, status, version }` carries only `ReloadTerminalStatus::{Applied, Partial, Unchanged, Failed(SafeReloadFailure)}` and an optional version; `SafeReloadFailure` is a closed safe-code enum, never raw errors/warnings, config values/paths, generic UI data, or `CommandOutput`. The signal has no public `EventBus` topic, broadcast, or replay. Its sole purpose is CLI recovery after the terminal reload path; it is not rendered as a user-visible message, and its version is not proof of commit. Explicit CLI history recovery runs exactly once after its matching terminal signal for every admitted outcome, including `Unchanged`; no RPC return value or command output substitutes. No remote config editor or Protocol-owned editor event is introduced.
The public safe reload summary is the outer owner's single `operation.message` attempt, separate from the private recovery route, direct operation result, and actual Core `config.*` facts. No second status/notification is derived from the private signal, command output, direct result, or config events. The private signal remains value-free and carries no raw diagnostics.
The shared caller-bound `/config` handler (`CCM-API-01..03`) dispatches parsed invocations to `ConfigEditor` (`CQC-API-03`) on a private CLI or daemon connection. Loader takes its quiesce/serialization guard before planning; holding the guard or tracking overlay state is not itself action admission. Reads, warning-only `ConfirmationRequired` save previews, and `NoEntries` issue no operation ID and publish no activity or operation message; a preview may retain its exact one-shot plan but does no mutation, candidate submission, or write. For an admitted mutation (`set`, `unset`, warning-free immediate `save`, or confirmed `save`), Loader issues one ID from the shared root `OperationIdIssuer` after classification and before mutation admission and retains the root completion permit as sole owner. It emits exactly one value-free `activity.completed` for every admitted terminal outcome, including no-op, failure, panic, and cancellation; errors before admission emit none. It makes exactly one safe global `operation.message` attempt for each admitted action, regardless of result; nested/editor/result/event wrappers do not make another. Confirmation gets a fresh ID and consumes the prior one-shot exact plan without replanning; a conflict after admission is a failed action. The direct command response includes the same owner ID only for admitted actions and remains the direct private response. Neither its text nor the continuation is published or supplied to another connection. Activity and message contain no configuration values, submitted paths, warnings, or raw errors. Failed editor messages carry the public owner diagnostic per `CFG-API-09` in `content`; the frontend issues no ID and synthesizes no completion or notice.

### Invariants

- **`PROTO-INV-01` (Pure Contract Layer)**: `rcode-protocol` contains only DTOs, typed key/topic/hook constants, pure validation/narrowing helpers (`WorkspacePolicy::narrow`, `ToolDefinition::validate`, `ToolDefinition::normalize_arguments`), and thin thread-safe registries/traits with zero I/O, external schema retrieval, or async runtime spawning.
- **`PROTO-INV-02` (Monotonic Permission Narrowing)**: `WorkspacePolicy::narrow` MUST stay purely lexical with zero filesystem I/O, reject any child `workspace_root` outside parent `workspace_root`, take `min()` of `default_timeout_ms` and `max_output_bytes`, and retain the parent shell and file policies unchanged. The returned `ancestor_roots` MUST be derived solely from the parent as the parent's existing chain followed only for a strictly narrower child by the parent's own root (lexically normalized; an empty or `.` root is appended as explicit `.`, never dropped), yielding a root-first chain containing every strict ancestor. Equal roots including `.` are valid and keep the chain unchanged. `requested.ancestor_roots` MUST be ignored and never trusted: ancestry is seeded only on the root policy or derived through `narrow` by the sanctioned writers of `CTR-API-03` (`rcode-tool-runtime` seeds the root policy, `rcode-agent-runtime` derives nested policies), and no caller may inject, shorten, or widen a chain. `WorkspacePolicy` serializes `ancestor_roots` as a required JSON array; no serde default or other empty-substitution may silently erase missing ancestry.
- **`PROTO-INV-05` (Virtual File Isolation)**: Virtual file dispatch, authorization and provider commits use `PROTO-API-04`; no virtual URI may fall back to disk, borrow disk permissions, or bypass trusted execution context. Captured virtual rules survive narrowing unchanged. Registry mutation cannot retarget an already resolved provider handle.
- **`PROTO-INV-03` (Tool Name Reservation, Visibility, & Definition Validity)**: A `ToolRegistry` name is either unreserved or owned by exactly one registry-lifetime `ToolReservation`; at most one callable `Tool` may be registered per name. A reservation is not a registration: reservation-only names are absent from `get`, `get_with_definition_scoped`, `list`, and `definitions`. Only visible callable registrations with valid current definitions whose names match their registered names are resolvable/listed/disclosed. `register` and `register_reserved` sample one definition, validate it outside registry locks, and reject invalid definitions without changing registration or reservation state. `get`, `get_with_definition_scoped`, `list`, and `definitions` recheck the current dynamic definition before disclosing a tool handle, current name, or schema; each operation samples a candidate's definition once, validates and uses that exact sample, and invokes neither `Tool::definition` nor schema validation while holding a registry lock. Invalid or name-mismatched dynamic definitions are omitted from `get`/`get_with_definition_scoped`/`list`/`definitions`; `is_registered` continues to report callable registration regardless of current validity or visibility. The executor resolves through `get_with_definition_scoped` and uses that exact definition snapshot for argument normalization and execution admission, without rereading `Tool::definition`; a failing definition/argument check produces no tool execution and is surfaced as the normal value-free tool error. A single-name visibility change is atomic for that name; `set_visibility_batch` validates every entry (registry ownership, existing callable registration, unique names) before committing any update, and a successful batch is one atomic visibility transition, so concurrent `get`/`list`/`definitions` never observe a partially applied group. `list` and `definitions` each derive registry membership and visibility from one read snapshot before dynamic definition validation outside the lock. Visibility changes affect only future lookups, never `Arc<dyn Tool>` handles already returned or tool executions already in flight. Duplicate reservations/registrations/names, foreign or mismatched reservations, invalid registration definitions, and reservation-only visibility changes are rejected instead of overwriting. Reservations and visibility stay fully generic: no official tool name, built-in enable flag, or extension-specific policy may be encoded in `rcode-protocol` (`PROTO-EXC-05`).
- **`PROTO-INV-04` (Session lease scope, propagation and writer hygiene)**:
  - Exclude other holders of the same `SessionId` across cooperating processes without blocking distinct sessions. Even same-process contenders wait. Never block the async executor; cancelled acquisition leaves no detached waiter and releases nothing it does not own.
  - Acquire one lease before the first store access in a turn. Pass the actual handle through all nested work, including forks, never a boolean or implicit global/thread-local reentry bypass. Typed scope state may carry the handle. Do not retain it while idle. Standalone create, delete and load serialize with turns; passive listing follows `PROTO-API-06`.
  - Writers never survive or cross a lease gap. Explicit release flushes and discards writers and surfaces errors; last-handle drop releases synchronously and discards without flushing or reporting errors. Never use drop for durability.
  - Verify shared state under the same lease at checkpoint preflight. Fail closed on changes since capture except exact same-snapshot finalization and verified v3 JSONL progress under `STR-API-06`. Release before remaining prepare/apply; later drift is accepted, never revalidated or overwritten. Keep file handles, OS locks, paths and wait primitives outside the lease API (`PROTO-INV-01`, `PROTO-EXC-01`).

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

- **`PROTO-ACC-04`**: Unit tests verify `ToolRegistry` (including duplicate rejection and allowlist filtering), `ProviderRegistry` root binding and owner semantics, `ArtifactStore`, `AgentMailbox` bounded FIFO overflow/drain (including the `AgentMailbox::new(0)` edge: zero capacity stays bounded, drops every incoming message, and `push` returns `true` for overflow), and `WorkspacePolicy::narrow` monotonic narrowing guarantees, including ordered multi-level ancestor-chain derivation (unchanged for equal roots, otherwise the parent chain followed by the parent's root), isolation from `requested.ancestor_roots`, and explicit `.` preservation when the parent root is empty or `.`.
  - Verify root isolation, startup owner freeze, declaration purity, activation generation checks, disabled ownership, release on omission and rejection of foreign mutations.
- Exercise scope-dependent definitions, default delegation, projection, single sampling and concurrent isolation. Verify model fallback preserves the primary binding.
  - Exercise desired and effective collisions, atomic ID transfers, unchanged reloads, concurrent admissions, stale activation rejection and retention of admitted calls. Exercise typed routing feedback, quota absence versus zero, cache invalidation, coalescing and partial failures.
  - Verify unique catalog installation with weak producer retention, snapshot and refresh delegation without retaining scopes, unsupported physical entries without a producer, derived aliases, and stale result suppression. Catalog DTOs and `ModelCatalogUpdatedEvent` reject unknown fields.
- **`PROTO-ACC-05`**: Exercise `PROTO-API-04` and `PROTO-INV-03` offline. Verify Draft 2020-12, fragment-only `$ref` and `$dynamicRef`, annotation-only format, rejection of other schemas, external refs and unknown required vocabularies. Cover malformed root/properties, type or required mismatches, empty/duplicate names, invalid defaults and disallowed unknown keys. Validate missing required arguments before optional default injection, then apply recursive object, array and enum constraints to supplied and injected values. Errors are value-free. Verify atomic registration failure, reservation-only and hidden states, owner-only visibility, deterministic ascending lookup and dynamic name/schema revalidation. Invocation uses the exact single validated snapshot; hiding cannot revoke an existing handle.
- **`PROTO-ACC-06`**: Exercise `set_visibility_batch` with deterministic synchronization, without sleeps. A foreign, unbound or duplicate reservation leaves the whole batch unchanged. During a valid multi-name transition, concurrent `list`/`definitions` readers see only the whole old or new set; `get` sees one of those states. Existing handles remain usable.
- **`PROTO-ACC-07`**: Deterministic mock-based tests verify the session lease surface: `dyn SessionStore` and `dyn SessionLease` are object-safe and usable behind `Arc`; `lease_session` returns a handle whose `session_id` equals the acquired ID; `append_message`/`load_messages`/`fork_messages` take no session ID and operate only on that bound session; an explicit `release` is idempotent, and operations after release return the identity-populated `CoreError::External` without writing; cloning the `Arc` does not acquire a second lease; `SessionController::load_session_messages` defaults to returning an empty vector; and `cargo check -p rcode-protocol` still shows no direct `tokio`, filesystem, or `uuid` dependency (`PROTO-ACC-02`).
  - Existing third-party lease and controller implementations can omit the metrics methods and report the feature as unsupported. Journal operations on released built-in leases return the same identity-populated error as history operations.
  - Legacy `SubagentSpec` JSON omits the resume target and still requests a new child. Explicit target IDs round-trip verbatim. Unsupported lease implementations do not invent registered children.
- **`PROTO-ACC-08`**: Check `PROTO-API-06` passive listing while a lease is held. Simulate concurrent deletion before reading metadata (skip only that entry; preserve order), an absent namespace (successful empty list), and unrelated failures (propagate permission, malformed metadata, corruption and I/O errors).
- **`PROTO-ACC-09`**: Deterministic tests verify the grammar-bearing `CommandSpec` and argument/completion DTO JSON round-trips; registration rejects malformed command/alias syntax, duplicate/colliding names and aliases, and malformed descriptors; canonical-name and alias resolution produce a one-shot `PreparedCommand`. `prepare` and `execute` preserve the same parsed invocation, classification, ordered alternatives, reserved-literal precedence, and handler dispatch. Tests cover required/optional/alternative/repeated arguments, exact case-sensitive literals/choices, free-text whitespace and quote decoding, raw-remainder byte preservation, UTF-8 spans, and rejection of unknown/excess/missing/incomplete/malformed input before operation admission. The shared lexer still treats concatenated segments, single-quoted content, unquoted escapes, double-quote escapes (`\"`, `\\`, preserving unknown backslashes), and empty quoted tokens exactly as specified without shell expansion/operators/comments. Tolerant completion uses the same grammar but never authorizes a value rejected by strict preparation. Candidate sources, cursor clamping/UTF-8 boundaries, full-token replacement ranges, safe insertion escaping, and value-free diagnostics/hints retain their existing behavior. Verify compact branch usage, complete help, alias spelling, placeholder labels, option forms and the absence of `usage` on the wire.
  - Exercise flags before, among and after positional words with ordered spans and positional indices; aliases, missing and duplicate values, quoted/escaped literals, terminator, negative values, untouched raw tails, restrictive policy, and named-option completion with suffix and Unicode ranges.
  - Verify required descriptions survive descriptor serialization and completion, including aliases, each choice, long and short options, option values and intermediate stops. Reject invalid static metadata in both registration paths; test ordering, collisions and source isolation with repeated spellings in different slots.
  - Exercise the shared namespace, route mismatch rejection, one-shot typed caller state, legacy JSON omission, typed presentation round trips, inert brace/control characters and the explicit session-only event.
  - Slash-dispatch tests verify that leading Unicode whitespace followed by a raw `/` enables strict parsing and tolerant completion, while a quoted or escaped initial slash does not: strict parsing rejects those inputs before handler invocation and `complete_input` returns `None`. This source-based recognition rule does not change shell-like argument decoding, UTF-8 byte spans or cursor behavior, or the existing no-expansion, no-operator, and no-comment rules.
  - Model catalog completion tests use a preloaded snapshot and verify the separate grammar-selected provider, single-target, and embedded-CSV candidate sets; segmented replacement preserves other list items and separators, and strict parsing recovers the same logical value. Completion performs no provider I/O, does not make catalog rows an inference allowlist, and leaves existing `/config` completion unchanged.
  - Verify that opt-in segmented sources advance one boundary at a time, including a unique leaf, shared prefixes, a leaf alongside a branch, embedded separators, Unicode, quotes, existing suffixes and malformed offsets. Verify intermediate versus final spacing and unchanged ordinary completion for all other sources.
  - Verify default DTO omission and round trips, command/alternative inheritance and overrides, aliases, strict alternative order, malformed input, ambiguous prefixes, quoted or escaped leading slashes, opaque raw remainders and independent history/echo decisions.

- **`PROTO-ACC-10`**: Native-continuation tests verify `native_continuation()` is dyn-compatible and defaults to `None`, capability and envelope provider/model/dialect/scope matching, the exact closed v1 envelope schema, redacted `Debug`, and lossless opaque payload serialization. Canonical-helper tests verify the exact effective-request fields and exclusions, map-order independence, message/tool/parameter and nested-array order preservation, timestamp/display/native-key/timeout/retry independence, range and serialization errors without partial bytes, and that runtime/adapters hash the returned bytes unchanged; changed, missing, truncated, or reordered required active prefixes, invalid envelopes supplied directly to adapters, and incomplete, duplicate, orphan, or malformed tool pairs fail closed before provider I/O without dropping messages or rerunning tools. Registry integration preserves an already-captured provider `Arc` for its in-flight request; before a subsequent native-continuation dispatch it rechecks that the provider ID remains enabled. Disable or unavailability aborts without fallback; replacement alone does not abort or retarget, and dispatch continues through the exact previously captured `Arc`.
- **`PROTO-ACC-11`**: Hook/event integration tests verify `LLM_BEFORE_REQUEST` removes only the reserved native/display keys while preserving unrelated message fields (including `TOOL_RESULT_IS_ERROR_KEY`), `LLM_AFTER_RESPONSE` does not receive native metadata, and the committed response event plus history/checkpoint reads retain the full appended message metadata. Include `tool_presentation` in both exclusion and persistence tests.
- **`PROTO-ACC-12`**: `TurnMetricsSummary` round-trips `subagent_totals` with its `known_sum`, `reported_responses`, and `overflowed` dimensions; legacy serialized summaries without the field deserialize with `subagent_totals = None`, not a zero aggregate. A newly computed summary returns `Some(TurnMetricsTotals::default())` even when no non-root records exist, and adding nested child records accumulates each non-root record's exclusive totals exactly once while preserving `totals` as the root-plus-all-children aggregate. `status_template_from_raw` uses the supplied corresponding shared default only for an absent field, returns a present array of strings as-is (including an empty array), and value-freely returns `ExpectedStringArray` for every other present shape, including arrays containing non-strings.
  - Request-output summary tests verify `request_output` round-trips its four fields, defaults to `None` when absent, and omits `None`; only same-response positive output and successful-request-duration pairs contribute, aggregate each pair once into root/session and child-only totals, preserve `reported_responses`, and propagate overflow without wrapping. Legacy `stream_output` retains its exact raw historical shape and checked-merge behavior; legacy absence remains `None` with no backfill, and new observations never populate that field.

- **`PROTO-ACC-13`**: Deterministic tests verify `DialogMessage::tool_outcome_unknown` produces a paired `Role::Tool` error message with the exact reserved marker and value-free explanatory content, and round-trips its fields and unrelated `extra` entries. `validate_tool_history` accepts complete ordered call/result batches including an `outcome_unknown` result, and rejects missing, duplicate, orphaned, out-of-order, or mismatched results; non-assistant calls; empty/duplicate call IDs or empty names; malformed `tool_result_is_error`; and every malformed `tool_result_outcome` role/value/error shape, while preserving legacy absence of `tool_result_is_error` as success. The helpers return value-free errors and do not reinterpret provider-continuation metadata.
  - `child_history_prefix(None)` validates and returns the entire original slice. `child_history_prefix(Some(ids))` strips only the final assistant batch whose full ordered IDs match, validates its retained prefix, and preserves all retained message fields and opaque metadata exactly; malformed prior history, malformed active batches, missing/non-trailing batches, and ID/order mismatches fail. A legacy `SessionLease` default validates before delegating exact `fork_messages` for `None`, leaves a pre-existing target unchanged on failure, and rejects `Some` as unsupported without mutation.
- **`PROTO-ACC-14`**: Deterministic mock-based tests verify `SessionController::list_stored_sessions` uses the configured store or official internal fallback with the passive sorted, lease-free, non-atomic listing semantics; its legacy default reports unsupported rather than `Ok(Vec::new())`. Tests verify `read_live_session_status` defaults to unsupported rather than `Ok(None)` or an idle value, returns `Ok(None)` only for an actually non-live session, performs no store read/lease/attach, distinguishes queued busy from active root execution, exposes only a valid typed primary model, and omits the excluded-target background count unless requested.
- **`PROTO-ACC-15`**: Deterministic tests verify the shared scanner emits borrowed literals/placeholders, one-brace escape tokens, and only the supported style tags/colors, while preserving unmatched/empty braces as literals without a token-vector allocation. They verify `status_value_needs_summary` is true exactly for every summary-backed display key (including all last-root and child-only keys) and false for `live_session_count` and every other key; demand is derived from actual placeholder tokens in selected templates only. Lazy per-key projection tests verify no-focus input, the `safe_status_title` `None` result for blank or complete known-ID titles, control replacement and borrowed unchanged titles, inclusion of the target and other known IDs in the safety check, and that only the `session` display key applies the exact `"session"` fallback. They also verify one requested key is computed, inserted braces/style tags remain inert, unknown metrics return `None` except the existing `"unknown"` session-state value, and typed model/journal/count values preserve measured-zero, partial, overflow/saturation lower-bound, and `subagent_totals` semantics; the default top template creates no journal demand.
- **`PROTO-ACC-16`**: Deterministic protocol tests verify the closed version-1 prompt-cache binding, candidate, strategy, and record shapes; reject unknown versions/fields, malformed digests, and invalid strategy combinations; and round-trip normalized optional usage without raw prompts, endpoint/scope labels, credentials, native payloads, or remote IDs. Stream-candidate tests verify `From` yields an approved wrapper, `deferred` starts unapproved, `approve` enables `into_approved`, pending candidates return `None`, and wrapper/token types have no serde representation. Legacy `SessionLease` defaults return an empty load and unsupported `false` store. Legacy `LlmProvider` implementations called through `complete_with_cache` / `stream_with_cache` delegate exactly once to the original method and return no candidate; cache candidates remain outside `LlmResponse` and `LlmStreamEvent`.

- **`PROTO-ACC-17`**: Verify `PROTO-API-06` metric views, exact paging and legacy compatibility.
  - Round-trip flattened records, optional totals and event measurements. Legacy root/child events may lack `turn_metrics`. Verify fully reported zero, missing or partial dimensions, overflow, zero or saturated completions, checked-sum overflow and no double-counting cache subsets.
  - Check per-response uncached input with cache writes, missing operands, reads exceeding input, measured zero, partial coverage, overflow and root/child merges. Invalid pairs affect no other dimensions or response acceptance. Missing legacy dimensions remain unknown without backfill; omit default-empty fields but preserve measured zero and the checkpoint version/envelope.
  - Exercise append order including children, limits, exact and unknown cursors, continuation and supported empty versus unsupported pages. Legacy leases and controllers return `None`.
  - `LlmResponse.request_output_duration_ns` serialization verifies nonzero round-trip, absent-field default to `None`, omission of `None`, and no alias or fallback from `stream_output_duration_ns`; provider-stream tests verify timing from immediately before successful-attempt dispatch after preparation through the read completing the accepted terminal, exclude failed attempts and retry backoff, allow a single buffered read, exclude EOF tail, and omit the duration for complete-only, synthetic, failed/cancelled, unavailable, or nonpositive cases. Strict Responses tests still require clean EOF/tail validation before publication, and Chat `[DONE]` remains accepted when `finish_reason` is missing.
- **`PROTO-ACC-18`**: Check replay (`PROTO-API-06`) and footer projection (`PROTO-API-09`).
  - Verify strict `TurnDisplayAnchor` role/kind/provenance, the 2,000-ID bound, deduplication, requested-only append order, unsupported defaults and supported empty reads. Preserve root history. Reject copied, foreign, unregistered, duplicate and ambiguous child matches. Select bounded latest replies by anchored root input and unique ordinal independently of metrics.
  - Exercise all turn keys, numeric-only values, exact totals, raw completion milliseconds and uncached input (unknown, zero, complete, partial, overflow and saturation). Verify paired rates across mixed coverage, root and child aggregation, intervals, legacy decoding and overflow. Unknown keys, including retired `turn_output_tokens_per_second`, return `None`. Check exact duration formatting at 0, 1, 1,000, 1,200 and `u64::MAX` ms, including the saturated lower bound.
  - Verify the paired `request_output` estimate, tenths rounding including ties, incomplete or saturated coverage, nonpositive sums, overflow and legacy `stream_output` alone. Check strict raw-array parsing and the exact default footer including `~` and including `turn_uncached_input_tokens` instead of `turn_input_tokens`.

- **`PROTO-ACC-19`**: Deterministic tests verify `classify_command_name` accepts only a raw leading slash after optional Unicode whitespace; returns the fully decoded first token and exact UTF-8 byte span when complete; marks a token ambiguous when an unfinished quote or trailing escape prevents finding its boundary and returns only the unambiguous decoded prefix/span; and ignores malformed argument suffixes after an unquoted separator. Cover concatenated quote segments and escapes, including `/con"fig"` decoding to `/config` when complete and `/config" hidden ...` returning an ambiguous `/config` prefix without the suffix. Quoted or escaped leading slashes return `None`; the result contains no argument/full-input text, does not define a command, and leaves strict raw-marker recognition and shell-like tokenization after a recognized marker unchanged.
- **`PROTO-ACC-20`**: Deterministic tests verify the static status declaration table exactly covers the built-in keys accepted by `project_status_value` in deterministic key order, with exact demand fields for session metadata/activity, background busy count, primary model, config version, live-session count, and turn-metrics summary. Unknown keys have no declaration, demand, or projected value; demand union is fieldwise logical OR; summary demand matches `status_value_needs_summary`; `busy` preserves unavailable versus `false`/`true`; and `live_session_count` preserves unavailable versus zero and positive decimal values without focus. Demand and projection use only supplied typed facts and perform no source lookup or hydration.
- **`PROTO-ACC-22`**: Exercise `PROTO-API-04` virtual registry registration, case-insensitive duplicate and reserved-prefix rejection, dynamic removal and in-flight handles; exact opaque paths and trusted request context with `intent` of `Read`, `Write`, or `Edit`, unchanged across edit preimage and commit, and no request `operation` alias; preserve `VirtualFileRule.operation`. Exercise conditional put, delete and same-prefix move conflicts; default-deny, ordered virtual rules and narrowing. Verify default and populated feedback, omission of absent and empty fields and objects, explicit read and successful commit feedback, move destination only, and no preimage, failed-operation or forged hook feedback. Verify authoritative transformed `actual_text` and unchanged submitted-text fallback, delete absence, byte counts, edit display/diff/snapshots and credit without extra provider calls or automatic echo. Verify virtual and mixed success, failure and partial envelopes, atomically dropped oversized feedback, bounded valid JSON, per-target results and error/truncation flags, while disk-only output remains unchanged.
- **`PROTO-ACC-21`**: Deterministic operation tests verify trusted frontends share one process-wide `OperationIdIssuer`, issuing non-reused IDs across concurrent operations/connections; IDs never substitute for JSON-RPC, session, turn, or event-envelope IDs. Trusted ingress supplies a stable opaque source identity per active client instance; source IDs are never taken from untrusted requests, command metadata, or raw actor IDs. First-prompt creation and submission use distinct IDs. Only root contexts own completion permits; nested contexts preserve identity without completion authority.
  - Command tests verify `CommandRegistry::prepare` parses and invokes required `SharedCommand::kind(&CommandInvocation)` before admission or action-ID allocation, with no command-name whitelist. Read-only, preview, and confirmation-prompt forms classify as `Query`; only mutation forms classify as `Action`. A top-level Action receives one root permit; nested Actions reuse the same operation through `nested()`. Independent Query dispatch uses `None` with no operation ID; nested Query dispatch uses `Some(nested())` without completion authority. `CommandRegistry::execute` rejects a Query with a root completion permit and rejects an Action without an operation.
  - Tests exercise direct service calls, prepared commands, direct `SharedCommand` execution, and owner fallback paths: outer action handlers retain their root permit and delegate with `nested()`; nested action handlers do not mint permits. `/config reload` transfers the root context to Loader. `CommandOutput.content`, `is_error`, `extra` (including successful informational `deleted_session_id`), returned errors, and publication IDs never create, suppress, correlate, or deduplicate activity or an operation message or trigger UI follow-up.
  - Admitted action owners publish exactly one activity completion for each terminal outcome, including no-op, failure, and cancellation. For each admitted session create/close/delete/model-mutation and config reload, tests verify exactly one safe global operation-message attempt by the outer owner; ConfigEditor emits one for every admitted mutation, including failures and no-ops. The message carries a trusted source_id and safe target/result summary, has no session-routing key or raw/private content, and is independent of activity and business events. Queries, previews, confirmation prompts, rejected admissions, parse failures, and subscription control publish no message. Direct results do not wait on daemon observers, subscriber delivery, or event receipts. Required in-process `Reliable` lifecycle publications complete in producer order before a terminal result is returned; activity and operation-message `Broadcast` delivery remains independent.
  - Event-control tests verify that only explicit `events.subscribe`/`events.unsubscribe` for an eligible live session or safe global scope changes a connection's event stream. `operation.message` additionally requires an explicit global selector; its ack exposes the subscriber connection's own source_id, which clients compare locally without server-side `is_self`. Creation, turn submission, operation IDs, source IDs, and creator status never enroll or bypass authorization; controls return direct replies only, notifications reach only currently subscribed clients with best-effort/no-replay semantics and no creator exception, and status GET/watch remains separate.
  - Event round-trips verify optional lifecycle `operation_id` defaults to `None` for legacy/unrelated events. Producers stamp trusted correlation after mutable hooks and immediately before publish; hook mutation cannot forge or erase it. Envelope IDs and scopes remain unchanged. `OperationMessage` is root/global, independently projected with its source_id, and does not inherit a session ID or expose raw actor IDs; clients do not use source_id for authorization or deduplication. Activity serialization omits its internal `session_id`; session-targeted completions are not routed to global subscribers, and root-lineage lifecycle events are never routed into a session stream using payload `session_id` alone.
  - Controller tests verify create, attach, close, metadata update, `patch_session_model`, confirmed delete, cancel acceptance, and terminal-turn results retain their operation IDs. The applicable session mutation owner emits exactly one safe summary; a lifecycle-event or direct-result consumer creates no duplicate notice. `StoreDeleteOutcome` distinguishes actual deletion from absence under the store lease; only `Deleted` emits `session.deleted`, while a live close followed by absent/failed deletion returns `ClosedButNotDeleted` and emits only the real close. `StoreModelPatchOutcome { meta, changed }` returns authoritative post-operation metadata and accurately reports whether it changed. Concurrent model and unrelated metadata edits preserve both fields; patches merge under one lease without a separate load/whole-map write, missing sessions are not recreated, and unchanged `Preserve`/set/clear patches avoid writes across memory, JSONL, shared, and runtime-fallback stores.
  - Accepted queued turns settle exactly once even if the session closes before execution; they return a typed cancelled terminal outcome and publish ordered reliable completion before the direct result. Rejection before action admission has no completion. An admitted `turn.submit` rejected by the worker returns a correlated error and one owner failure completion without a fabricated `session.turn.completed`; ordinary pre-ingress rejection has neither operation ID nor completion. Direct and event-driven paths share one execution and never execute the same input twice; direct results do not await bus observers.
  - `OperationReloader` tests verify object-safe root registration separately from Core `ConfigReloader`; explicit CLI reload reserves its mandatory typed private one-shot slot before admission and shares it through nested contexts. Delivery is non-blocking and required while the initiating frontend is live and unsealed; only a gone/sealed frontend suppresses it. Each admitted CLI terminal path emits at most one safe `ReloadTerminalEvent { operation_id, status, version }`, never broadcasts/replays or projects command output. Core `config.*` events retain their existing `Broadcast` mode and order, without becoming a delivery barrier. Effective-config processing remains independent; an event or version alone never attests a commit.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `PROTO-DEC-01` | Structured JSON `serde_json::Map<String, Value>` for `ToolCallRequest::arguments` + `ParamType` / optional `raw_json_schema` | Flat `HashMap<String, String>` arguments | Supports real-world LLM tool schemas (arrays, integers, booleans, nested objects) without lossy string coercion. |
| `PROTO-DEC-02` | `LlmProvider::stream` returns `LlmEventStream` (`futures_core::Stream`) instead of a sync `FnMut(String)` callback | Sync `FnMut` closure | Eliminates the async-inside-sync impedance mismatch when publishing streaming `llm.response.chunk` events on `EventBus`. |
| `PROTO-DEC-03` | Place `SessionStore`/`SessionLease`, `SessionController`, `ProviderRegistry`, `ToolRegistry`, and `SubagentSpawner` traits in `rcode-protocol` | Put traits in concrete extensions (`agent_runtime`, `tool_runtime`) | Allows zero-coupling swapping of storage backends, LLM providers, custom tools, and subagent callers (`DIR-INV-02`, `DIR-INV-04`). |
| `PROTO-DEC-04` | Enforce "zero direct `tokio` dependency" rather than "zero transitive `tokio`" | Split `rcode-core` into an extra `rcode-types` crate | Resolves the transitive contradiction cleanly while keeping workspace crate count lean. |
| `PROTO-DEC-05` | Expose `ToolExecutor` and `MetricsReader` traits in `rcode-protocol` and add `extra` JSON maps to core extensible DTOs | Route tool execution without caller `Scope`; expose concrete `ObservabilityMetrics` from `rcode-observability`; keep DTOs strictly closed | Preserves exact caller scope propagation, enforces `ARCH-INV-02` zero sibling coupling for metrics queries, and lets new features persist/pass custom fields without editing `rcode-protocol` (`DIR-INV-04`). |
| `PROTO-DEC-06` | Registry-lifetime name reservations plus per-registration `ToolVisibility` gated by an opaque `ToolReservation` handle, with hidden registrations still counted as callable registrations | Unregister/re-register built-ins on every toggle; name-only hiding without ownership; separate wrapper registries per built-in | Keeps ownership and duplicate handling centralized and generic, lets disabled tools retain their name claim without becoming callable, and makes toggles atomic for future lookups without invalidating in-flight handles (`PROTO-INV-03`). |
| `PROTO-DEC-07` | Ownership-checked batch visibility transaction (`set_visibility_batch`) with validate-all-before-commit and one atomic registry transition, plus single-read-snapshot `list`/`definitions` | Sequential per-tool `set_visibility` calls; optimistic apply-then-rollback | Guarantees concurrent readers never observe a partially switched built-in group while keeping already-resolved handles stable (`PROTO-INV-03`, `PROTO-ACC-06`). |
| `PROTO-DEC-08` | Lease-bound session handle (`SessionStore::lease_session` returning an opaque `SessionLease`) explicitly propagated through one turn and all of its nested subagents, with passive lease-free listings, leased standalone metadata reads, and explicit `attach_session` | A separate optional lease service discovered from `Scope`; a process-global/thread-local "lease held" flag with implicit store reentry; retaining writers or leases across idle gaps | Makes the single cross-process exclusion point explicit in the type system, lets each turn share one handle without global reentry, and prevents writes outside a lease or reuse of writers after a lease gap (`PROTO-INV-04`). |
| `PROTO-DEC-09` | Add passive stored-session discovery and an immediate typed live-status snapshot to `SessionController`, plus one pure borrowed status-template scanner and one lazy per-key projector over a neutral typed input | Treat stored presence as liveness; attach or acquire a lease during status reads; infer activity from arbitrary provider strings; duplicate template grammars or pass raw provider maps or scope identities through shared projection | Lets frontends discover stored IDs and reuse safe status formatting without coupling, false idle defaults, UI dependencies, or hidden storage work (`PROTO-API-06`, `PROTO-API-09`, `CTR-EVT-02`). |
| `PROTO-DEC-10` | Carry one trusted `OperationId` and source identity through each admitted outer operation; give only its designated owner completion and one-message authority; publish value-free `activity.completed` and a safe global `operation.message` independently from direct results and actual lifecycle events; keep rich/private recovery effects on private routes | Reuse request/event IDs, caller-supplied source IDs, or command metadata; publish completion/message from each wrapper; use source identity for authorization or deduplication; wait for broadcast delivery to produce direct terminal results; infer state from summaries or completion alone; broadcast private UI/config payloads | Preserves producer authority, gives every frontend a common safe operation summary without duplicate notices or Core changes, supports concurrent frontends and fallback paths, and keeps state evidence, direct results, and private recovery distinct (`CTR-EVT-03`, `PROTO-API-03`, `PROTO-API-06`, `PROTO-API-08`). |
