# Cross-Cutting Contracts Specification

- **Status**: `Approved`
- **Tier**: `Contracts`
- **ID Prefix**: `CTR`

All cross-cutting contracts below MUST conform to `core.spec.md` (`DIR-INV-01..05`, `DIR-EXC-01..04`) and `architecture.spec.md` (`ARCH-INV-01..05`).

## Error Model

### `CTR-ERR-01`: `CoreError` and `CoreResult<T>`

`rcode-core` defines the canonical structured error enum using `thiserror` and result alias shared across `rcode-protocol`, all extensions, and presets:

```rust
// Spec: CTR-ERR-01
pub type CoreResult<T> = Result<T, CoreError>;

#[derive(Debug, thiserror::Error)]
pub enum CoreError {
    #[error("extension not found: {0}")]
    ExtensionNotFound(String),

    #[error("duplicate extension name: {0}")]
    DuplicateExtension(String),

    #[error("extension dependency cycle detected: {0:?}")]
    DependencyCycle(Vec<String>),

    #[error("extension '{extension}' requires missing dependency '{dependency}'")]
    MissingDependency { extension: String, dependency: String },

    #[error("invalid engine lifecycle state: expected {expected}, actual {actual}")]
    InvalidLifecycleState { expected: &'static str, actual: &'static str },

    #[error("service already registered: {0}")]
    DuplicateService(&'static str),

    #[error("required service not registered: {0}")]
    ServiceMissing(&'static str),

    #[error("hook '{hook}' execution failed: {source}")]
    HookExecutionFailed {
        hook: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[error("hook payload type mismatch for '{hook}': expected {expected}")]
    HookTypeMismatch { hook: String, expected: &'static str },

    #[error("event publish failed on topic '{topic}': {reason}")]
    EventPublishFailed { topic: String, reason: String },

    #[error("event topic type mismatch for '{topic}': expected {expected}")]
    EventTypeMismatch { topic: String, expected: &'static str },

    #[error("state key not found: {0}")]
    StateKeyMissing(String),

    #[error("state type mismatch for key '{key}': expected {expected}")]
    StateTypeMismatch { key: String, expected: &'static str },

    #[error("configuration error: {0}")]
    Config(String),

    #[error("configuration reload rejected: {reason}")]
    ConfigReloadRejected { reason: String },

    #[error("resource limit exceeded: {resource} (limit: {limit})")]
    LimitExceeded { resource: String, limit: usize },

    #[error("operation timed out after {timeout_ms}ms: {operation}")]
    Timeout { operation: String, timeout_ms: u64 },

    #[error("operation cancelled")]
    Cancelled,

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("extension '{extension}' error: {message}")]
    External { extension: String, message: String },
}
```

## Shared State, Services, & Scope Keys

### `CTR-API-01`: Typed `StateKey<T>` & `Services` Contract

Cross-extension data is strictly separated into two mechanisms to prevent mutual interference (`DIR-INV-02`):

1. **`Services` (Type-keyed Read-Only Capabilities)**: Long-lived thread-safe service handles (`Arc<T>` where `T: ?Sized + Send + Sync + 'static`, supporting both concrete types and `dyn Trait` objects via `TypeId::of::<Arc<T>>()`) registered once during `init` on the root `Scope` (or explicitly shadowed on a child `Scope` when narrowing capabilities). Lookups are compile-time typed.
2. **`StateKey<T>` (Typed Scoped Dynamic State)**: Mutable per-`Scope` dynamic state accessed via `const`-constructible typed keys:

```rust
// Spec: CTR-API-01
pub struct StateKey<T: Send + Sync + 'static> {
    name: &'static str,
    _marker: std::marker::PhantomData<fn() -> T>,
}

impl<T: Send + Sync + 'static> StateKey<T> {
    pub const fn new(name: &'static str) -> Self;
    pub const fn name(&self) -> &'static str;
}
```

Extensions MUST NOT store or read untyped raw keys outside `StateKey<T>`. Mutations to shared dynamic collections MUST use atomic closure updates (`Scope::update_local`) rather than read-clone-write races. Each registered key has a single designated writer owner (`Single-Writer` invariant) unless explicitly marked concurrent; other extensions read it or propose changes through hooks.

### `CTR-API-02`: Registered Shared `Services`

| Service Type | Scope Level | Owner (Registrar) | Consumers | Notes |
| :--- | :--- | :--- | :--- | :--- |
| `ToolRegistry` | Root (shadowable on child Scope for narrowing) | `rcode-tool-runtime` (lazy-init safe via `PROTO-API-04`) | `rcode-agent-runtime`, `rcode-tool-runtime`, `user_extensions/*` | Thread-safe tool registration & schema lookup |
| `ToolExecutor` (`dyn ToolExecutor`) | Root | `rcode-tool-runtime` (`PROTO-API-04`) | `rcode-agent-runtime`, `user_extensions/*` | Executes validated tool batches directly under the caller's `&Scope` (preserving narrowed `WorkspacePolicy`, `AgentContextState`, turn `CancellationToken`, and subagent ancestry) |
| `ProviderRegistry` | Root | `rcode-llm-providers` (lazy-init safe via `PROTO-API-05`) | `rcode-agent-runtime`, `rcode-llm-providers`, `user_extensions/*` | Thread-safe LLM provider registration, lookup, and hot upsert/removal |
| `SessionStore` (`dyn SessionStore`) | Root | `rcode-session-store` (optional; `agent_runtime` falls back to in-memory if absent) | `rcode-agent-runtime`, frontends, `user_extensions/*` | Multi-session & multi-context message persistence |
| `SubagentSpawner` (`dyn SubagentSpawner`) | Root | `rcode-agent-runtime` | `rcode-tool-runtime`, `user_extensions/*` | Allows tools or custom extensions to spawn/await subagents cleanly without depending on `rcode-agent-runtime` |
| `SessionController` (`dyn SessionController`) | Root | `rcode-agent-runtime` | Frontends (`frontend_cli`, `frontend_daemon`), `user_extensions/*` | Creates/lists/closes live sessions and cancels single active turns without coupling frontends to `rcode-agent-runtime` |
| `MetricsReader` (`dyn MetricsReader`) | Root | `rcode-observability` (`PROTO-API-07`) | Frontends, `user_extensions/*` | Read-only live global & per-session `AgentMetrics` snapshot queries without depending on `rcode-observability` |
| `ConfigReloader` (`dyn ConfigReloader`) | Root | `rcode-config-loader` (defined in `rcode-core` `CORE-API-07`) | Frontends, `user_extensions/*` | Triggers programmatic hot config reload from disk/env without depending on `rcode-config-loader` |

### `CTR-API-03`: Registered Scoped `StateKey<T>` Constants

All core domain `StateKey<T>` constants are defined in `rcode-protocol` (`PROTO-API-02`). Independent features (official or user) MAY define additional namespaced `StateKey<T>` constants in their own thin `*-contract` crate (`CTR-API-04`) without modifying `contracts.spec.md` or `protocol/`.

| Key Name | Value Type | Scope Level | Single Writer | Readers | Notes |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `session.meta` | `SessionMeta` | Session Scope | `rcode-agent-runtime` | Frontends, `session_store`, `observability`, user extensions | Session ID, title, creation time, status, custom tags |
| `agent.context` | `AgentContextState` | AgentContext Scope | `rcode-agent-runtime` | `tool_runtime`, `observability`, user extensions | Agent ID, parent Agent ID, depth, context mode, narrowed tool allowlist |
| `turn.state` | `TurnState` | Turn Scope | `rcode-agent-runtime` | Frontends, `tool_runtime`, `observability`, user extensions | Turn ID, iteration counter, active model/provider, start timestamp |
| `workspace.policy` | `WorkspacePolicy` | Root / Session / AgentContext (inherited) | `rcode-tool-runtime` / `rcode-agent-runtime` | `tool_runtime`, user extensions | Effective `workspace_root`, command allowlist, timeout & output caps; child scopes may only narrow |
| `shared.artifacts` | `Arc<ArtifactStore>` | Session Scope (inherited by subagents) | Concurrent append-only (`ArtifactStore`) | `agent_runtime`, `tool_runtime`, subagents, user extensions | Explicit collaborative artifact store for `ContextMode::SharedWorkspace` subagents |
| `agent.mailbox` | `Arc<AgentMailbox>` | AgentContext Scope | Concurrent bounded queue (`AgentMailbox`) | `agent_runtime`, `tool_runtime`, user extensions | Bounded per-agent inbox fed by `agent.mailbox.message` events for cross-agent coordination |

### `CTR-API-04`: Decentralized Feature Contract Crates (`*-contract`) & Namespace Ownership

To uphold `DIR-INV-04` and `ARCH-DEC-09` without sacrificing SSOT or type safety:

- `contracts.spec.md` and `rcode-protocol` own **only** the frozen core agent contracts listed in `CTR-API-02..03`, `CTR-EVT-02`, and `CTR-HOOK-02`.
- Any newly added feature domain (official extension or `user_extensions/*` crate) that needs to expose its own `StateKey<T>`, `HookKey<P>`, `EventTopic<T>`, or `Services` trait MAY publish a thin, zero-I/O `<feature>-contract` crate (no `Extension` implementation, no runtime I/O, depending only on `rcode-core` and optionally `rcode-protocol`).
- Feature contract keys, topics, and hooks MUST use a unique `<feature_namespace>.<name>` prefix (matching the feature's canonical namespace, never colliding with core prefixes `config.*`, `signal.*`, `session.*`, `agent.*`, `llm.*`, `tool.*`, `frontend.*`).
- Sibling implementation extensions and user hooks MAY depend on a `<feature>-contract` crate to interoperate with zero edits to `core/`, `protocol/`, `contracts.spec.md`, or unrelated extensions (`ARCH-INV-02`, `ARCH-INV-04`).

## Event & Hook Conventions

### `CTR-EVT-01`: Typed `EventTopic<T>`, `EventEnvelope<T>`, & Delivery Semantics

All events published on `EventBus` MUST use compile-time typed `EventTopic<T>` constants with namespaced `<domain>.<event>` names, wrapped in `EventEnvelope<T>`:

```rust
// Spec: CTR-EVT-01
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryMode {
    /// Bounded backpressure channel; critical control/state transitions MUST NOT be silently dropped.
    Reliable,
    /// High-throughput read-only broadcast (`Arc<T>`); slow observers receive lag warnings without blocking producers.
    Broadcast,
}

pub struct EventTopic<T: Send + Sync + 'static> {
    name: &'static str,
    delivery: DeliveryMode,
    _marker: std::marker::PhantomData<fn() -> T>,
}

#[derive(Debug, Clone)]
pub struct EventEnvelope<T: Send + Sync + 'static> {
    pub id: u64,
    pub correlation_id: Option<String>,
    pub scope_id: ScopeId,
    pub scope_lineage: Arc<[ScopeId]>,
    pub topic: &'static str,
    pub source: String,
    pub timestamp_ms: u64,
    pub payload: Arc<T>,
}
```

- **Zero-Subscriber Safety**: Publishing to a topic with zero active subscribers MUST succeed with `Ok(())` (essential for headless presets without CLI or observability extensions).
- **Read-Only Isolation**: Payloads are wrapped in `Arc<T>`; multiple subscribers receive shared immutable handles with zero deep copy and zero cross-subscriber mutation (`DIR-INV-02`).
- **Scoped Filtering**: Subscribers MAY filter events globally (`ScopeFilter::All`), by exact `ScopeId` (`ScopeFilter::Exact(id)`), or by subtree (`ScopeFilter::Subtree(id)` — matches when `id` appears in `scope_lineage`).
- **Non-Blocking Observer Subscription & Cleanup**: Even for `DeliveryMode::Reliable` topics, read-only observer extensions (such as `observability`) MUST subscribe via `EventBus::subscribe_observer` (lossy/non-blocking ring with lag tracking) rather than `subscribe` so a slow observer NEVER exerts backpressure on critical producers (`DIR-INV-02`). `EventBus` automatically prunes closed subscriber channels to prevent memory leaks across dynamic sessions and RPC connections.

### `CTR-EVT-02`: Registered Event Topics

Canonical `EventTopic<T>` constants and payload DTOs live in `rcode-protocol` (`PROTO-API-03`) except `config.*`, whose generic reload notifications live in `rcode-core` (`CORE-API-07`).

| Topic | Delivery | Payload Type | Producer(s) | Description |
| :--- | :--- | :--- | :--- | :--- |
| `config.reloaded` | `Broadcast` | `ConfigReloadedEvent` | `rcode-core` (`ConfigStore`) | Atomic config snapshot committed (old/new version, changed sections) |
| `config.reload.failed` | `Broadcast` | `ConfigReloadFailedEvent` | `rcode-core` (`ConfigStore`) | Candidate config failed validation; active snapshot unchanged |
| `session.created` | `Reliable` | `SessionCreatedEvent` | `rcode-agent-runtime` | New concurrent session initialized with its `Session Scope` |
| `session.closed` | `Reliable` | `SessionClosedEvent` | `rcode-agent-runtime` | Session closed and its scope tree cancelled/drained |
| `session.turn.submitted` | `Reliable` | `TurnSubmittedEvent` | Any frontend (`frontend_cli`, `frontend_daemon`, user extensions) | User or external trigger submits input to a target `SessionId` |
| `session.turn.started` | `Broadcast` | `TurnStartedEvent` | `rcode-agent-runtime` | Turn execution began under a pinned `ConfigSnapshot` |
| `session.turn.completed` | `Reliable` | `TurnCompletedEvent` | `rcode-agent-runtime` | Turn finished (completed, cancelled, max-iterations, or error) |
| `agent.subagent.spawned` | `Reliable` | `SubagentSpawnedEvent` | `rcode-agent-runtime` | Child subagent forked under parent `AgentContext Scope` |
| `agent.subagent.completed` | `Reliable` | `SubagentCompletedEvent` | `rcode-agent-runtime` | Subagent finished with final output, status, and token summary |
| `agent.mailbox.message` | `Reliable` | `AgentMailboxMessage` | `rcode-agent-runtime`, user extensions | Scoped asynchronous coordination message between parent/child or sibling agents |
| `llm.request.sent` | `Broadcast` | `LlmRequestSentEvent` | `rcode-agent-runtime` | Request dispatched to a resolved `LlmProvider` |
| `llm.response.chunk` | `Broadcast` | `LlmResponseChunkEvent` | `rcode-agent-runtime` | Incremental streamed text/reasoning delta from provider |
| `llm.response.completed` | `Broadcast` | `LlmResponseCompletedEvent` | `rcode-agent-runtime` | Single LLM call assembled (message, finish reason, usage, tool calls) |
| `llm.error` | `Broadcast` | `LlmErrorEvent` | `rcode-agent-runtime` | LLM request or stream error / cancellation |
| `tool.batch.requested` | `Broadcast` | `ToolBatchRequestedEvent` | `rcode-tool-runtime` | Observational notice that a batch of 1..N tool calls began executing |
| `tool.call.started` | `Broadcast` | `ToolCallStartedEvent` | `rcode-tool-runtime` | Individual tool invocation started (observation only) |
| `tool.call.output_chunk` | `Broadcast` | `ToolOutputChunkEvent` | `rcode-tool-runtime` | Optional incremental stdout/stderr chunk from a running tool |
| `tool.call.completed` | `Broadcast` | `ToolCallCompletedEvent` | `rcode-tool-runtime` | Individual tool invocation completed (success or error) |
| `tool.batch.completed` | `Broadcast` | `ToolBatchCompletedEvent` | `rcode-tool-runtime` | Observational notice with ordered `Vec<ToolCallResult>` after a batch finishes |
| `frontend.output.display` | `Broadcast` | `FrontendOutputDisplayEvent` | Any extension / user extension | Arbitrary user-visible notice or formatted output targeting a session |

### `CTR-HOOK-01`: Typed `HookKey<P>`, Ordering, Control Flow, & Failure Isolation

Hooks MUST be declared as compile-time typed `HookKey<P>` constants named `<domain>.<phase>_<action>`:

```rust
// Spec: CTR-HOOK-01
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookOutcome {
    /// Proceed to the next registered hook in priority order.
    Continue,
    /// Legitimately halt remaining hooks (e.g., policy denial, cache hit, command handled) without treating it as an error.
    ShortCircuit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookErrorPolicy {
    /// Gatekeeper hook: first `Err(CoreError)` aborts the remaining chain and propagates `CoreError::HookExecutionFailed`.
    FailFast,
    /// Observer/cleanup hook: errors (and panics when guarded) are logged via `tracing` and remaining hooks continue.
    IsolateAndLog,
}

pub struct HookKey<P: Send + 'static> {
    name: &'static str,
    error_policy: HookErrorPolicy,
    _marker: std::marker::PhantomData<fn(&mut P)>,
}
```

- **Deterministic Ordering**: Registered async hook handlers execute in strictly ascending `priority: i32`, tie-broken by registration order.
- **Explicit Payload Access**: Each hook receives `(&Scope, &mut P)` so handlers inspect/transform the exact in-flight payload (or set a rejection reason before returning `HookOutcome::ShortCircuit`) without mutating unrelated global state (`DIR-INV-02`).
- **Domain-Free Core Policy**: Failure policy (`FailFast` vs. `IsolateAndLog`) is carried by `HookKey<P>` metadata rather than hardcoded hook-name string matching inside `rcode-core` (`ARCH-INV-01`).

### `CTR-HOOK-02`: Registered Hooks

`config.validate` and `signal.interrupt` are owned by `rcode-core` (`CORE-API-07`, `CORE-API-08`); all core domain `HookKey<P>` constants and hook payload structs are owned by `rcode-protocol` (`PROTO-API-03`). Additional feature-domain hooks MAY live in independent `*-contract` crates (`CTR-API-04`).

| Hook Name | Payload Type `P` | Policy | Owner | Invocation Point |
| :--- | :--- | :--- | :--- | :--- |
| `config.validate` | `ConfigValidationPayload` | `FailFast` | `rcode-core` | Startup validation pass (end of `Engine::init`) and Phase 1 of atomic hot reload before swapping `ConfigSnapshot` |
| `signal.interrupt` | `InterruptSignalPayload` | `FailFast` | `rcode-core` | Dispatched by preset entrypoint on interactive interrupt (`SIGINT` / `Ctrl+C`); `ShortCircuit` means an extension handled it (e.g., cancelled an active turn) and root shutdown is skipped |
| `session.before_turn` | `TurnInputHookPayload` | `FailFast` | `rcode-agent-runtime` | Before a submitted turn enters `AgentLoop` (may normalize, enrich, or short-circuit) |
| `session.after_turn` | `TurnCompleteHookPayload` | `IsolateAndLog` | `rcode-agent-runtime` | After a turn finishes, before emitting `session.turn.completed` |
| `agent.before_subagent_spawn` | `SubagentSpawnHookPayload` | `FailFast` | `rcode-agent-runtime` | Before forking a subagent scope (may enforce quotas, narrow tools, or deny) |
| `agent.after_subagent_complete` | `SubagentResultHookPayload` | `IsolateAndLog` | `rcode-agent-runtime` | After a subagent completes and before returning its result to the parent |
| `llm.before_request` | `LlmRequestHookPayload` | `FailFast` | `rcode-agent-runtime` | Before dispatching messages/tools/params to `LlmProvider` |
| `llm.after_response` | `LlmResponseHookPayload` | `FailFast` | `rcode-agent-runtime` | After provider returns a complete message and before committing to `SessionStore` |
| `llm.on_error` | `LlmErrorHookPayload` | `IsolateAndLog` | `rcode-agent-runtime` | When an LLM call fails after retries or is cancelled |
| `tool.before_execute` | `ToolExecuteHookPayload` | `FailFast` | `rcode-tool-runtime` | Before executing each validated `ToolCallRequest` (security guards/approvals can short-circuit) |
| `tool.after_execute` | `ToolResultHookPayload` | `FailFast` | `rcode-tool-runtime` | After tool execution completes (may redact/post-process `ToolCallResult`) |
| `tool.on_error` | `ToolErrorHookPayload` | `IsolateAndLog` | `rcode-tool-runtime` | When validation, policy check, timeout, or tool execution fails |
| `frontend.on_output_display` | `FrontendOutputHookPayload` | `IsolateAndLog` | Frontends | Before rendering output to a user terminal or transport |

## Execution Model

- **`CTR-INV-01` (Async Runtime & Hierarchical Cancellation)**: The workspace uses `tokio` + `tokio_util::sync::CancellationToken`. `Extension` lifecycle methods (`init`, `run`, `shutdown`) are dyn-compatible async methods (`async-trait`). Every `Scope` owns a `CancellationToken`; child scopes inherit parent cancellation via `child_token()`. Cancelling a `Turn Scope` aborts only that turn; cancelling an `AgentContext Scope` aborts that agent and its descendants; cancelling a `Session Scope` aborts that session; cancelling the `Root Scope` initiates graceful process shutdown.
- **`CTR-INV-02` (Two-Phase DAG + Concurrent Supervisor Lifecycle)**:
  - Extensions declare hard dependencies (`depends_on() -> &[&str]`) and optional ordering hints (`after() -> &[&str]`).
  - `EngineBuilder::build()` validates unique names, missing hard dependencies (`CoreError::MissingDependency`), and cycles across the combined dependency + present-`after` graph (`CoreError::DependencyCycle`).
  - `Engine::init()` runs `Extension::init(&Scope)` sequentially in topological order, then executes a startup `HOOK_CONFIG_VALIDATE` pass across all registered validators against the loaded initial `ConfigSnapshot`. If any extension's `init` or the startup validation pass fails, extensions already initialized run `shutdown` in reverse order before returning the error.
  - `Engine::run()` spawns all extensions' `Extension::run(Scope)` concurrently in a supervised `tokio::task::JoinSet`. When any extension returns an unrecoverable error or triggers root cancellation, `Engine` cancels the root `CancellationToken`, awaits remaining tasks up to the configured shutdown timeout, and guarantees reverse-topological `Engine::shutdown()`.
  - Preset entrypoints wire OS signals centrally: `SIGTERM` directly calls `root_scope.request_shutdown()`; `SIGINT` (`Ctrl+C`) invokes `HOOK_SIGNAL_INTERRUPT` on `root_scope` and only calls `root_scope.request_shutdown()` if hooks return `HookOutcome::Continue` (`CORE-API-08`).
- **`CTR-INV-03` (Hierarchical `Scope` & Interior Mutability)**: `Scope` is `Clone + Send + Sync + 'static` (internally `Arc`-backed) so extensions can freely clone and move it into spawned async tasks. Local state uses concurrent interior mutability with atomic closure updates (`update_local`), eliminating `&mut Context` borrow conflicts and read-clone-write races.
- **`CTR-INV-04` (Atomic Hot Configuration Reload & Turn Pinning)**:
  - `ConfigStore` manages layered immutable `Arc<ConfigSnapshot>` values (precedence: `Built-in Defaults < Config File < Preset Overrides < Environment Variables < Runtime Session/Agent Overrides`).
  - Reloading runs a two-phase transaction (`config.validate` hook → atomic `watch` swap). Validation failure leaves the active snapshot untouched.
  - Every `Turn Scope` pins the current `Arc<ConfigSnapshot>` at turn start so in-flight turns never observe torn configuration.

## Workspace & Dependency Policy

- **`CTR-INV-05` (Workspace Layout & Toolchain)**:
  - Root `Cargo.toml` `[workspace]` manages `core`, `build_support`, `protocol`, `extensions/*`, and `user_extensions/*`.
  - Each `presets/<name>/` is a standalone Cargo project outside the root `[workspace]` with its own `Cargo.toml` and `build.rs` invoking `rcode-build`.
  - Common third-party crate versions are centralized in root `[workspace.dependencies]`.
  - All crates target Rust edition `2021` with a pinned toolchain in `rust-toolchain.toml`.
- **`CTR-INV-06` (Crate Naming, Static TLS, Logging, & Secret Redaction)**:
  - Official package mapping:
    - `core/` → `rcode-core`
    - `build_support/` → `rcode-build`
    - `protocol/` → `rcode-protocol`
    - `extensions/agent_runtime/` → `rcode-agent-runtime`
    - `extensions/session_store/` → `rcode-session-store`
    - `extensions/llm_providers/` → `rcode-llm-providers`
    - `extensions/tool_runtime/` → `rcode-tool-runtime`
    - `extensions/config_loader/` → `rcode-config-loader`
    - `extensions/frontend_cli/` → `rcode-frontend-cli`
    - `extensions/frontend_daemon/` → `rcode-frontend-daemon`
    - `extensions/observability/` → `rcode-observability`
  - All HTTP/TLS clients MUST use pure-Rust `rustls` (`default-features = false` on `reqwest` with `rustls-tls-webpki-roots` and the `ring` crypto provider rather than `aws-lc-rs`/CMake or system CA reliance) so static cross-platform and minimal-container binaries work out of the box; native OpenSSL (`openssl-sys`) and `native-tls` are strictly prohibited (`DIR-INV-03`, `DIR-EXC-03`).
  - Structured logging across the workspace uses the `tracing` facade; only `rcode-observability` or preset entrypoints install a global `tracing` subscriber.
  - API keys and credentials MUST use `secrecy::SecretString` or environment-variable references and MUST NEVER appear in `Debug`, `Display`, serialized config snapshots, event payloads, or logs.

## Testing & Isolation Policy

- **`CTR-INV-07` (Deterministic, Isolated Unit Testing)**:
  - **Zero-Coupling Component Tests**: Every crate MUST be unit-testable in isolation without booting sibling extensions (`ARCH-INV-02`). Tests inject mock `LlmProvider`, `ToolExecutor`, `SessionStore`, `SubagentSpawner`, `MetricsReader`, or `ConfigReloader` implementations into `Scope` via `Scope::new_root(...)` (`CORE-API-03`) or `EngineBuilder::new().register(...)`.
  - **No Global Process State Mutation**: Tests MUST NOT mutate process-wide environment variables (`std::env::set_var`/`remove_var`, which is `unsafe` in modern Rust and races under parallel `cargo test`), current working directory, or global stdin/stdout. Crates reading env vars or terminal streams MUST keep an injectable internal source (`env` lookup closure/map, `AsyncBufRead`/`AsyncWrite`) for deterministic tests.
  - **No Hardcoded Ports or Shared Temp Paths**: Network listener tests (daemon transports, mock HTTP/SSE servers) MUST bind ephemeral loopback ports (`127.0.0.1:0`) and read back the bound `SocketAddr`; filesystem tests MUST use unique per-test temporary directories (e.g., `tempfile::TempDir`).
  - **Pure-Logic + Thin Integration Split**: Heavy external/toolchain interactions (e.g., `cargo metadata` in `rcode-build`, filesystem watchers in `config_loader`, HTTP/SSE adapters in `llm_providers`) MUST separate pure transformation/parsing logic for fast deterministic unit tests from a minimal set of offline loopback/temp-dir integration tests (`*ACC-*`).
  - **No-Sleep Async Synchronization**: Async tests MUST synchronize on `EventBus` envelopes, channels, `Notify`, or `CancellationToken` rather than arbitrary `tokio::time::sleep` delays (except explicit timeout/debounce tests with tight bounded durations).
  - **Global Tracing Safety**: Any code installing a global `tracing` subscriber MUST use `try_init()` so parallel unit tests never panic on duplicate subscriber initialization.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `CTR-DEC-01` | Structured `CoreError` (`thiserror`) covering lifecycle, service, hook/event/state type safety, limits, timeout, and config reload | `anyhow::Error` in library contracts | Enables deterministic matching and clean error classification across extensions and hooks. |
| `CTR-DEC-02` | Compile-time typed `StateKey<T>`, `HookKey<P>` (with `HookOutcome` & `HookErrorPolicy`), and `EventTopic<T>` (with `DeliveryMode`) | Untyped string topics/hooks; boolean/unit-only hooks; core string-matching `"cli.on_session_end"` | Eliminates runtime topic/hook payload mismatches, supports legitimate short-circuiting without fake errors, isolates faulty observer hooks, and keeps `rcode-core` domain-free. |
| `CTR-DEC-03` | Separate `Services` (read-only `TypeId` capabilities) from scoped mutable `State` with `Single-Writer` + atomic `update_local` | Single flat mutable `Context` KV map | Prevents accidental runtime overwriting of shared registries and eliminates read-clone-write races under concurrent sessions and subagents. |
| `CTR-DEC-04` | Dual delivery modes (`Reliable` backpressure vs. `Broadcast` `Arc<T>`) + `ScopeFilter` routing on `EventBus` | Single `tokio::broadcast` channel for everything | Prevents silent dropping of critical turn/tool/subagent state transitions while keeping high-frequency streaming deltas non-blocking and scope-isolated. |
| `CTR-DEC-05` | Two-phase atomic `ConfigStore` with `config.validate` hook and per-turn snapshot pinning | Unvalidated hot swap; restart-only configuration | Guarantees zero torn turns and zero partial-reload corruption when users live-edit configuration files. |
| `CTR-DEC-06` | `tracing` facade across workspace + `rustls` everywhere + `secrecy` redaction | `log` crate; `native-tls`/OpenSSL; plaintext `String` keys | Enables dynamic log-level reloading in `rcode-observability`, static cross-platform release builds, and defense-in-depth secret safety. |
| `CTR-DEC-07` | Execute tool batches directly via `dyn ToolExecutor` service under caller's `&Scope` while keeping `tool.batch.*` as observational `Broadcast` events | Route tool execution asynchronously through `EventBus` without `Scope` handles | Preserves exact caller `Turn Scope` / `AgentContext Scope` (narrowed `WorkspacePolicy`, `allowed_tools`, turn `CancellationToken`, subagent parent ancestry) with zero `batch_id` race or scope-retention leaks. |
| `CTR-DEC-08` | Decentralize new feature-domain hooks/topics/state keys/services into thin `*-contract` crates (`CTR-API-04`) and add `extra` extension maps on core DTOs | Centralize every future feature's keys inside `contracts.spec.md` and `rcode-protocol` | Eliminates the need to edit `protocol/` or `contracts.spec.md` when introducing new features or hooks targeting them (`DIR-INV-04`). |
| `CTR-DEC-09` | Provide `HOOK_SIGNAL_INTERRUPT` in `rcode-core` for cooperative `SIGINT` handling and `EventBus::subscribe_observer` for non-blocking observation | Let `main.rs` and `frontend_cli` race on `SIGINT`; let observers backpressure `Reliable` channels | Eliminates process-wide `Ctrl+C` races while keeping `rcode-core` domain-free, and guarantees read-only observers can never stall producers (`DIR-INV-02`). |
| `CTR-DEC-10` | Codify workspace-wide unit test isolation rules (`CTR-INV-07`), standalone `Scope::new_root`, and ephemeral `port: 0` daemon binding | Rely on ad-hoc test helpers, global env mutation, or fixed test ports | Prevents parallel `cargo test` flakes, eliminates `unsafe std::env::set_var` races, and lets every extension verify its `ACC` criteria offline and deterministically. |
