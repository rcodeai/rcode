# Observability Extension Specification (`rcode-observability`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `OBS`

## Purpose

Provides zero-interference structured logging, multi-session / subagent execution tree tracing, token usage aggregation, and dynamic log-level hot reload (`rcode-observability`). Operates strictly as a read-only observer over `EventBus` and `IsolateAndLog` hooks so enabling, removing, or reconfiguring observability NEVER alters business logic or blocks execution (`DIR-INV-02`, `CTR-INV-06`).

## Responsibilities

- Install a `tracing-subscriber` registry with a `reload::Handle` (`EnvFilter`) during `init` (if no global subscriber is already installed), supporting text or JSON log formatting (`stderr` or rotating/appended log file).
- Subscribe read-only via `EventBus::subscribe_observer` (`ScopeFilter::All`, non-blocking ring so slow observability never exerts backpressure on `Reliable` producers, `DIR-INV-02`, `CTR-EVT-01`) to lifecycle, turn, LLM, tool, subagent, and config events to record structured spans/metrics (per-session & per-agent token usage, tool latency histograms/summaries, subagent call tree relationships, and config reload audit logs).
- Implement and register `Arc<dyn rcode_protocol::MetricsReader>` (`PROTO-API-07`, `CTR-API-02`) in root `Services` so frontends or user extensions can query live `AgentMetrics` snapshots without depending on `rcode-observability` (`ARCH-INV-02`).
- Support live hot reload of `"observability"` (`log_level` filter via `tracing_subscriber::reload::Handle`, output toggles) via `HOOK_CONFIG_VALIDATE` and `TOPIC_CONFIG_RELOADED`.

## Public Contract

### `OBS-API-01`: Extension Identity, Ordering, & Factory

```rust
// Spec: OBS-API-01
pub fn create_extension() -> rcode_core::CoreResult<std::sync::Arc<dyn rcode_core::Extension>>;
```

`ObservabilityExtension` implements `rcode_core::Extension`:
- `name() -> "observability"`
- `depends_on() -> &[]`
- `after() -> &["config_loader"]`
- `init(&self, scope: &Scope)`: Loads `ObservabilityConfig` from `"observability"`, installs reloadable `tracing` subscriber (using `try_init()` so test harnesses with pre-installed subscribers never panic), registers `HOOK_CONFIG_VALIDATE`, registers `Arc<dyn rcode_protocol::MetricsReader>` in root `Services` (`CTR-API-02`, `PROTO-API-07`), and subscribes via `EventBus::subscribe_observer` to monitored events.
- `run(&self, scope: Scope)`: Aggregates event metrics and applies live `EnvFilter` reloads on `TOPIC_CONFIG_RELOADED` until root cancellation.
- `shutdown(&self, scope: &Scope)`: Flushes log writers cleanly and emits a final session/token summary log.

### `OBS-API-02`: Hot-Reloadable Configuration (`"observability"`)

```rust
// Spec: OBS-API-02
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    Compact,
    Pretty,
    Json,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ObservabilityConfig {
    /// Tracing `EnvFilter` directive string (e.g., "info,rcode_core=debug"). Hot-reloadable live.
    pub log_filter: String,
    pub format: LogFormat,
    /// Optional log file path; when `None`, writes to stderr (never stdout, avoiding CLI/NDJSON corruption).
    pub log_file: Option<std::path::PathBuf>,
    pub track_token_usage: bool,
    pub track_tool_latency: bool,
    pub track_subagent_tree: bool,
}
```

Validation in `HOOK_CONFIG_VALIDATE`: parses `log_filter` with `EnvFilter::try_new(&cfg.log_filter)` so invalid filter syntax is rejected before committing the config snapshot.

### `OBS-API-03`: Read-Only Metrics Service (`dyn rcode_protocol::MetricsReader`)

Implements `rcode_protocol::MetricsReader` (`PROTO-API-07`) backed by lock-free atomics and a per-session `RwLock<HashMap<SessionId, ...>>` table, and registers `Arc<dyn MetricsReader>` in root `Services` (`CTR-API-02`):
- `global_snapshot(&self) -> rcode_protocol::AgentMetrics`
- `session_snapshot(&self, session_id: &rcode_protocol::SessionId) -> Option<rcode_protocol::AgentMetrics>`

Consumers (`frontend_cli`, `frontend_daemon`, or user extensions) look up `scope.service::<dyn rcode_protocol::MetricsReader>()` with zero compile-time dependency on `rcode-observability` (`ARCH-INV-02`).

## What It MUST NOT Do

- **`OBS-EXC-01`**: MUST NOT register `FailFast` hooks (except `HOOK_CONFIG_VALIDATE` for its own `"observability"` namespace), MUST NOT return `HookOutcome::ShortCircuit` on any domain hook, and MUST NOT use blocking `EventBus::subscribe` on `Reliable` topics (MUST use `subscribe_observer`) — observability MUST NEVER block or alter execution (`DIR-INV-02`).
- **`OBS-EXC-02`**: MUST NOT write logs to `stdout` (would corrupt CLI output and `StdioNdjson` daemon frames); logs MUST target `stderr` or `log_file`.
- **`OBS-EXC-03`**: MUST NOT log plaintext API keys, raw `Authorization` headers, or unredacted secrets (`CTR-INV-06`).
- **`OBS-EXC-04`**: MUST NOT depend on any sibling extension crate (`ARCH-INV-02`) or panic if a global `tracing` subscriber was already initialized by a test/preset.

## Extension Points

- **Services Registered**: `dyn rcode_protocol::MetricsReader` (`CTR-API-02`, `PROTO-API-07`).
- **Hooks Registered**: `config.validate` (`"observability"` — validates `EnvFilter` directive syntax).
- **Events Consumed (Read-Only)**: `session.created`, `session.closed`, `session.turn.started`, `session.turn.completed`, `agent.subagent.spawned`, `agent.subagent.completed`, `llm.request.sent`, `llm.response.completed`, `llm.error`, `tool.call.started`, `tool.call.completed`, `config.reloaded`, `config.reload.failed`.

## Dependencies & Configuration

- **Crate Dependencies**: `rcode-core`, `rcode-protocol`, `tokio` (`sync`, `fs`), `serde`, `serde_json`, `async-trait`, `tracing`, `tracing-subscriber` (`env-filter`, `fmt`, `json`, `reload`).
- **Cargo Metadata**: Declares `[package.metadata.rcode] entry = "create_extension"` (`BLD-API-01`).
- **Configuration Namespace**: `"observability"`.

## Acceptance / Verification

- **`OBS-ACC-01`**: Removing `rcode-observability` from a preset causes zero behavioral changes in any other extension; enabling it records accurate per-session and global `AgentMetrics` queryable via `scope.service::<dyn rcode_protocol::MetricsReader>()` without backpressuring `Reliable` event producers.
- **`OBS-ACC-02`**: Hot-reloading `"observability.log_filter"` dynamically updates the active `tracing` `EnvFilter` via `reload::Handle`, and invalid filter directives are rejected by `HOOK_CONFIG_VALIDATE` without altering the active filter.
- **`OBS-ACC-03`**: Calling `init` when a global `tracing` subscriber is already installed succeeds cleanly without panicking.
- **`OBS-ACC-04`**: All log output targets `stderr` or configured `log_file`, never `stdout`.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `OBS-DEC-01` | Dedicated optional `rcode-observability` extension using `tracing-subscriber` reload handle + read-only `EventBus` subscription | Hardcode logging/metrics inside `rcode-core` or `agent_runtime` | Preserves core purity (`ARCH-INV-01`), guarantees zero interference (`DIR-INV-02`), and supports live dynamic log-level tuning during production debugging. |
| `OBS-DEC-02` | Restrict log sinks to `stderr` or file (never `stdout`) | Default `stdout` logging | Prevents log lines from corrupting interactive CLI streams and `StdioNdjson` JSON-RPC frames. |
