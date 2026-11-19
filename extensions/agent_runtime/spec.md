# Agent Runtime Extension Specification (`rcode-agent-runtime`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `AGT`

## Purpose

Orchestrates multi-session execution, homogeneous agentic LLM↔Tool turn loops, and hierarchical subagent collaboration trees (`rcode-agent-runtime`). Coordinates exclusively through `rcode-core` (`Scope`, `HookRegistry`, `EventBus`, `ConfigStore`) and `rcode-protocol` (`ProviderRegistry`, `ToolRegistry`, `ToolExecutor`, `SessionStore`, `SubagentSpawner`), remaining completely independent of concrete frontends, LLM wire protocols, storage engines, and tool implementations (`DIR-INV-01`, `DIR-INV-02`, `ARCH-INV-02`).

## Responsibilities

- Manage multiple concurrent sessions (`SessionManager`), each isolated in its own child `Session Scope` with independent `SessionMeta`, `ArtifactStore`, root `AgentContext Scope` (with bounded `AgentMailbox`), and child `CancellationToken`.
- Subscribe to `session.turn.submitted` (from any frontend: CLI, daemon, HTTP, or user extensions) and `agent.mailbox.message` (routing messages into the target agent's `keys::AGENT_MAILBOX` inbox), executing serialized turns per agent context while running distinct sessions and parallel subagents concurrently.
- Drive the complete multi-iteration agentic loop: pin `ConfigSnapshot` per `Turn Scope` (`fork_pinned()`), drain unread `keys::AGENT_MAILBOX` messages into turn context, invoke `session.before_turn`, resolve `LlmProvider` from `ProviderRegistry`, invoke `llm.before_request`, stream/complete responses (emitting `llm.response.chunk` and `llm.response.completed`), invoke `llm.after_response`, execute tool batches directly via `dyn ToolExecutor` (`PROTO-API-04`) under `&turn_scope` (passing narrowed `WorkspacePolicy`, `AgentContextState`, turn cancellation, and subagent ancestry directly), repeat up to `max_tool_iterations`, and emit `session.turn.completed`.
- Implement and register `dyn SubagentSpawner` (`PROTO-API-06`) in root `Services`, enabling hierarchical tree-supervised subagent spawning with `ContextMode` (`Isolated`, `ForkedSnapshot`, `SharedWorkspace`), depth/concurrency quotas, monotonic tool allowlist narrowing, and `agent.mailbox.message` coordination.
- Validate live configuration changes for the `"agent_runtime"` namespace via `HOOK_CONFIG_VALIDATE` so model routing, system prompts, iteration caps, and subagent quotas hot-reload atomically for new turns (`CTR-INV-04`).

## Public Contract

### `AGT-API-01`: Extension Identity, Ordering, & Factory

```rust
// Spec: AGT-API-01
pub fn create_extension() -> rcode_core::CoreResult<std::sync::Arc<dyn rcode_core::Extension>>;
```

`AgentRuntimeExtension` implements `rcode_core::Extension`:
- `name() -> "agent_runtime"`
- `depends_on() -> &[]`
- `after() -> &["config_loader", "session_store", "llm_providers", "tool_runtime"]` (soft ordering so optional stores/providers/tools initialize first when present, without failing minimal compositions)
- `init(&self, scope: &Scope)`:
  - Reads initial `AgentRuntimeConfig` from `scope.config().section_or_default("agent_runtime")`.
  - Registers `HOOK_CONFIG_VALIDATE` validator for `"agent_runtime"`.
  - Registers `Arc<dyn SessionController>` and `Arc<dyn SubagentSpawner>` in root `Services` (`CTR-API-02`, `PROTO-API-06`).
  - Subscribes to `topics::SESSION_TURN_SUBMITTED` and `topics::AGENT_MAILBOX_MESSAGE` before `run` starts.
- `run(&self, scope: Scope)`: Supervises concurrent session workers, mailbox delivery routing, and turn dispatch until root cancellation.
- `shutdown(&self, scope: &Scope)`: Cancels all active session scopes, awaits graceful turn/subagent drain, and emits `session.closed`.

### `AGT-API-02`: Hot-Reloadable Configuration (`"agent_runtime"`)

```rust
// Spec: AGT-API-02
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct AgentRuntimeConfig {
    pub default_provider: String,
    pub default_model: String,
    pub system_prompt: Option<String>,
    pub temperature: Option<f32>,
    pub max_tokens: Option<u32>,
    pub request_timeout_ms: u64,
    pub max_retries: u32,
    pub stream_responses: bool,
    pub max_tool_iterations: u32,
    pub max_concurrent_sessions: usize,
    pub max_subagent_depth: u32,
    pub max_concurrent_subagents: usize,
    pub tool_batch_timeout_ms: u64,
    /// When true, `session.turn.submitted` for an unknown `SessionId` automatically creates a session instead of failing.
    pub auto_create_session: bool,
    /// Maximum unread messages buffered per agent's `AgentMailbox` before dropping oldest.
    pub mailbox_capacity: usize,
}
```

Validation rules enforced in `HOOK_CONFIG_VALIDATE`:
- `max_tool_iterations >= 1`, `max_concurrent_sessions >= 1`, `max_concurrent_subagents >= 1`, `request_timeout_ms >= 100`, `tool_batch_timeout_ms >= 100`, `mailbox_capacity >= 1`.
- Rejected reloads return `Err(CoreError::ConfigReloadRejected { .. })`, keeping the active snapshot intact.

### `AGT-API-03`: Multi-Session Management & Turn Control

Implements and registers `dyn rcode_protocol::SessionController` (`PROTO-API-06`) in root `Services`, providing:
- Creating sessions (`SessionId`, `SessionMeta`, forked `Session Scope`, initial `AgentContext Scope` with `keys::AGENT_MAILBOX`, `SHARED_ARTIFACTS` `ArtifactStore`, `topics::SESSION_CREATED`).
- Routing `session.turn.submitted` to the target session (auto-creating a session when `auto_create_session == true` or rejecting unknown session IDs with `TurnCompletedEvent { status: Failed }`).
- Single-turn cancellation: cancelling a `Turn Scope` aborts in-flight LLM streaming and tool waits for that turn only, emitting `TurnCompletedEvent { status: Cancelled }` while leaving the session alive.
- Closing a session: cancels the `Session Scope` (automatically cancelling all child agent/subagent/turn tokens), emits `topics::SESSION_CLOSED`.

### `AGT-API-04`: Multi-Iteration Agent Loop, Tool Execution, & Mailbox Delivery

For each turn inside a `Turn Scope` (`agent_scope.fork_pinned()`):
1. Runs `hooks::SESSION_BEFORE_TURN`. If `HookOutcome::ShortCircuit`, immediately emits `session.turn.completed` (`ShortCircuited`) with `short_circuit_reply` (if any) without calling an LLM.
2. Appends the user `DialogMessage` to `SessionStore` (or internal fallback in-memory store if no `SessionStore` service is registered).
3. Loops for `iteration in 1..=max_tool_iterations`:
   - Drains any queued messages from the agent's `keys::AGENT_MAILBOX` (`AgentMailbox::drain_all()`) and appends them as structured `Role::System` mailbox delivery notices (with `extra["mailbox_from"]` metadata) so peer/parent/child agents can receive asynchronous `agent.mailbox.message` deliveries cleanly without mutating sibling state.
   - Loads messages from `SessionStore` and effective tool definitions from `ToolRegistry::definitions(agent_ctx.allowed_tools.as_deref())`.
   - Builds `LlmRequest`, triggers `hooks::LLM_BEFORE_REQUEST` (supporting `ShortCircuit` with `short_circuit_response`, e.g., semantic cache hooks).
   - Emits `topics::LLM_REQUEST_SENT` and invokes `LlmProvider::stream` (or `complete`), forwarding `LlmStreamEvent::TextDelta` as `topics::LLM_RESPONSE_CHUNK` scoped to the `Turn Scope`.
   - Triggers `hooks::LLM_AFTER_RESPONSE`, persists the assistant `DialogMessage`, and emits `topics::LLM_RESPONSE_COMPLETED`.
   - If `message.tool_calls` is empty → exits loop with `TurnCompletionStatus::Completed`.
   - If `message.tool_calls` is non-empty → resolves `dyn ToolExecutor` from `turn_scope.require_service::<dyn ToolExecutor>()` (`PROTO-API-04`) and invokes `executor.execute_batch(&turn_scope, batch_id, calls)` bounded by `tool_batch_timeout_ms` and `turn_scope.cancellation()`, appends each `DialogMessage::tool_result` in order, and continues to the next iteration. (If no `ToolExecutor` is registered in a minimal composition, returns an error `ToolCallResult` for each call and continues.)
4. If the loop exhausts `max_tool_iterations` → emits `session.turn.completed` with `TurnCompletionStatus::MaxIterationsReached`.
5. Invokes `hooks::SESSION_AFTER_TURN` (`IsolateAndLog`) before emitting `topics::SESSION_TURN_COMPLETED`.

### `AGT-API-05`: Hierarchical Subagent Collaboration (`SubagentSpawner`)

- **Tree Supervision**: Every subagent forks an `AgentContext Scope` from `parent_scope` (`depth = parent.depth + 1`) with its own `keys::AGENT_MAILBOX` (`AgentMailbox::new(mailbox_capacity)`), enforcing `depth <= max_subagent_depth` and acquiring a permit from the global/session `max_concurrent_subagents` `tokio::sync::Semaphore` (returning `CoreError::LimitExceeded` on depth violation).
- **Hook Gate**: Invokes `hooks::AGENT_BEFORE_SUBAGENT_SPAWN`; `ShortCircuit` denies spawning cleanly with `deny_reason`.
- **Context Isolation Modes (`PROTO-API-01`)**:
  - `ContextMode::Isolated`: Fresh `AgentId` with empty history seeded only by `spec.task`.
  - `ContextMode::ForkedSnapshot`: Calls `SessionStore::fork_messages(session_id, parent_agent_id, child_agent_id)` before running.
  - `ContextMode::SharedWorkspace`: Fresh history plus inherited read/append access to ancestor `keys::SHARED_ARTIFACTS`.
- **Monotonic Permission Narrowing**: Effective child `allowed_tools` MUST be the intersection of parent's effective tools and `spec.allowed_tools`; requesting a tool outside parent's allowlist is rejected with `CoreError::Config`.
- **Completion & Events**: Emits `topics::AGENT_SUBAGENT_SPAWNED` on start, runs the same homogeneous `AgentLoop`, invokes `hooks::AGENT_AFTER_SUBAGENT_COMPLETE`, emits `topics::AGENT_SUBAGENT_COMPLETED`, and returns `SubagentResult`.

## What It MUST NOT Do

- **`AGT-EXC-01`**: MUST NOT implement concrete LLM HTTP/SSE wire protocols or depend on `rcode-llm-providers` / `reqwest`.
- **`AGT-EXC-02`**: MUST NOT execute filesystem/shell tools directly or depend on `rcode-tool-runtime`.
- **`AGT-EXC-03`**: MUST NOT read stdin, render terminal UI, or depend on `rcode-frontend-cli` / `rcode-frontend-daemon`.
- **`AGT-EXC-04`**: MUST NOT depend on `rcode-session-store`, `rcode-config-loader`, or `rcode-observability`.
- **`AGT-EXC-05`**: MUST NOT allow a subagent to widen its parent's tool allowlist or workspace policy.

## Extension Points

- **Hooks Triggered**: `session.before_turn`, `session.after_turn`, `agent.before_subagent_spawn`, `agent.after_subagent_complete`, `llm.before_request`, `llm.after_response`, `llm.on_error`.
- **Hooks Registered**: `config.validate` (validates `"agent_runtime"` section).
- **Events Published**: `session.created`, `session.closed`, `session.turn.started`, `session.turn.completed`, `agent.subagent.spawned`, `agent.subagent.completed`, `llm.request.sent`, `llm.response.chunk`, `llm.response.completed`, `llm.error`.
- **Events Consumed**: `session.turn.submitted`, `agent.mailbox.message`.

## Dependencies & Configuration

- **Crate Dependencies**: `rcode-core`, `rcode-protocol`, `tokio` (`sync`, `time`, `rt`), `futures-util`, `serde`, `serde_json`, `async-trait`, `tracing`.
- **Cargo Metadata**: Declares `[package.metadata.rcode] entry = "create_extension"` (`BLD-API-01`).
- **Configuration Namespace**: `"agent_runtime"` via `Scope::config()`.

## Acceptance / Verification

- **`AGT-ACC-01`**: Two concurrent sessions execute turns in parallel with mock `LlmProvider`s without leaking messages, `TurnId`s, or scoped events across sessions.
- **`AGT-ACC-02`**: Multi-iteration tool loop invokes `dyn ToolExecutor::execute_batch(&turn_scope, ...)` with narrowed `AgentContext` & `WorkspacePolicy`, appends ordered `Role::Tool` results, repeats until final assistant response, and enforces `max_tool_iterations`.
- **`AGT-ACC-03`**: `SubagentSpawner::run_subagent` and `run_subagents_parallel` verify all three `ContextMode`s (`Isolated`, `ForkedSnapshot`, `SharedWorkspace`), enforce `max_subagent_depth` and `max_concurrent_subagents`, reject attempts to widen `allowed_tools`, and deliver `agent.mailbox.message` payloads into target agents' `AgentMailbox` for subsequent iteration injection.
- **`AGT-ACC-04`**: Cancelling a `Turn Scope` aborts only the active turn (session remains usable); cancelling a `Session Scope` cancels the session and all active child subagents without affecting sibling sessions.
- **`AGT-ACC-05`**: Hot-reloading `"agent_runtime"` config takes effect on subsequent turns without mutating an in-flight pinned turn, and invalid config values (`max_tool_iterations = 0`) are rejected by `HOOK_CONFIG_VALIDATE`.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `AGT-DEC-01` | Run main agents and subagents on the same homogeneous `AgentLoop` inside forked `AgentContext Scope`s | Build a separate subagent execution engine | Eliminates duplicate loop/hook/streaming logic and ensures every user hook works identically on both main agents and subagents (`DIR-INV-02`). |
| `AGT-DEC-02` | Provide an internal in-memory fallback when no `SessionStore` service is registered | Hard-depend on `rcode-session-store` | Lets ultra-minimal presets run `agent_runtime` without persistence crates while seamlessly upgrading when `session_store` is linked. |
| `AGT-DEC-03` | Tree-supervised `SubagentSpawner` with explicit `ContextMode` and monotonic tool narrowing | Unrestricted peer-to-peer recursive spawning with shared mutable history | Prevents deadlocks, recursive fork bombs, and accidental cross-subagent history corruption. |
