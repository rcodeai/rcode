# Daemon Frontend Extension Specification (`rcode-frontend-daemon`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `DMN`

## Purpose

Provides a headless, multi-session programmatic frontend (`rcode-frontend-daemon`) for background automation, JSON-RPC / NDJSON transport (stdio pipe, Unix domain socket, or loopback TCP), and scheduled triggers — enabling the `daemon` preset (and hybrid CLI+daemon presets) to drive many concurrent sessions and subagent workflows with zero terminal dependency (`DIR-INV-01`, `DIR-INV-02`, `DIR-INV-03`).

## Responsibilities

- Expose a lightweight, pure-Rust framed JSON-RPC 2.0 / NDJSON transport over configurable endpoints (`stdio`, Unix domain socket on Unix, or `127.0.0.1:<port>` TCP) with zero external web framework or native TLS requirement.
- Accept concurrent multi-session client requests (`session.create`, `session.list`, `session.close`, `turn.submit`, `turn.cancel`, `config.reload`, `health`) and bridge them exclusively via `EventBus` (`topics::SESSION_TURN_SUBMITTED`, `topics::SESSION_TURN_COMPLETED`, etc.) and `Services` (`dyn SessionController`, `dyn SessionStore`, `dyn ConfigReloader`, optional `dyn MetricsReader`).
- Stream per-session incremental events (`llm.response.chunk`, `tool.call.*`, `agent.subagent.*`, `session.turn.completed`) back only to clients subscribed to that `SessionId` (`ScopeFilter` / session routing).
- Support optional declarative periodic triggers (`schedules`) in configuration to automatically submit turns to designated sessions on an interval.
- Participate in atomic hot reload for `"frontend_daemon"` (`max_connections`, `schedules`, rate limits) without dropping active client connections.

## Public Contract

### `DMN-API-01`: Extension Identity, Ordering, & Factory

```rust
// Spec: DMN-API-01
pub fn create_extension() -> rcode_core::CoreResult<std::sync::Arc<dyn rcode_core::Extension>>;
```

`FrontendDaemonExtension` implements `rcode_core::Extension`:
- `name() -> "frontend_daemon"`
- `depends_on() -> &[]`
- `after() -> &["config_loader", "agent_runtime"]`
- `init(&self, scope: &Scope)`: Loads `DaemonConfig` from `"frontend_daemon"`, registers `HOOK_CONFIG_VALIDATE`, validates and pre-binds configured network/socket listener(s) (defaulting to `DaemonTransport::TcpLoopback { port: 7878 }`, supporting `port: 0` ephemeral OS-assigned port binding for parallel tests and recording the resolved `SocketAddr` via `DMN-API-02` / internal getter so clients can connect immediately after `init` without polling or port collisions).
- `run(&self, scope: Scope)`: Runs accept loop on the bound listener(s) and schedule loop concurrently under `scope.cancellation()`; keeps the engine alive in headless `daemon` presets until root cancellation (`SIGTERM` / shutdown request).
- `shutdown(&self, scope: &Scope)`: Stops accepting new connections, drains active client responses up to timeout, and cleans up Unix socket files if created.

### `DMN-API-02`: Hot-Reloadable Configuration (`"frontend_daemon"`)

```rust
// Spec: DMN-API-02
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DaemonTransport {
    /// Newline-delimited JSON-RPC over stdin/stdout (for IDE/supervisor integration).
    StdioNdjson,
    /// Unix domain socket (Unix targets).
    #[cfg(unix)]
    UnixSocket { path: std::path::PathBuf },
    /// Loopback TCP socket (cross-platform; default transport: `127.0.0.1:7878`).
    /// `port: 0` requests an OS-assigned ephemeral loopback port (resolved during `init` for collision-free testing, `CTR-INV-07`).
    TcpLoopback { port: u16 },
}

impl Default for DaemonTransport {
    fn default() -> Self {
        Self::TcpLoopback { port: 7878 }
    }
}

/// Resolved runtime transport endpoint recorded by `FrontendDaemonExtension::init` and exposed via `bound_endpoint()`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BoundEndpoint {
    Stdio,
    Tcp(std::net::SocketAddr),
    #[cfg(unix)]
    Unix(std::path::PathBuf),
}

impl FrontendDaemonExtension {
    /// Returns the actual bound endpoint once `init` succeeds (e.g., the resolved ephemeral port when configured with `port: 0`).
    pub fn bound_endpoint(&self) -> Option<BoundEndpoint>;
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ScheduledTrigger {
    pub id: String,
    pub session_id: String,
    pub interval_secs: u64,
    pub prompt: String,
    pub enabled: bool,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct DaemonConfig {
    pub transport: DaemonTransport,
    pub max_connections: usize,
    pub max_frame_bytes: usize,
    #[serde(default)]
    pub schedules: Vec<ScheduledTrigger>,
}
```

### `DMN-API-03`: Wire RPC Methods

Supported JSON-RPC / NDJSON methods:
- `health` → returns `{ "status": "ok", "config_version": u64, "metrics": Option<AgentMetrics> }` (populates `metrics` from `scope.service::<dyn rcode_protocol::MetricsReader>()` when registered).
- `session.create` (`{ title?, metadata?: BTreeMap<String, String> }`) → invokes `SessionController::create_session`.
- `session.list` → queries `SessionController::list_active_sessions` (or `SessionStore::list_sessions`).
- `session.close` (`{ session_id, reason? }`) → invokes `SessionController::close_session`.
- `turn.submit` (`{ session_id, input }`) → publishes `topics::SESSION_TURN_SUBMITTED`, streams scoped session notifications (`turn.chunk`, `tool.event`, `subagent.event`) to the caller, and returns final `TurnCompletedEvent`.
- `turn.cancel` (`{ session_id, turn_id? }`) → invokes `SessionController::cancel_turn`.
- `config.reload` → invokes `ConfigReloader::reload_now()` if registered.

## What It MUST NOT Do

- **`DMN-EXC-01`**: MUST NOT bind to non-loopback public interfaces (`0.0.0.0`) by default without explicit user-authored transport/auth extensions.
- **`DMN-EXC-02`**: MUST NOT depend on `rcode-frontend-cli`, `rcode-agent-runtime`, `rcode-llm-providers`, or `rcode-tool-runtime`.
- **`DMN-EXC-03`**: MUST NOT accept unbounded frame sizes (`max_frame_bytes` MUST be enforced before deserialization).
- **`DMN-EXC-04`**: MUST NOT leak events from Session A to a client connected to Session B.

## Extension Points

- **Hooks Registered**: `config.validate` (`"frontend_daemon"` — validates `max_connections >= 1`, `max_frame_bytes >= 1024`, `interval_secs >= 1`).
- **Events Published**: `session.turn.submitted`.
- **Events Consumed**: `session.created`, `session.closed`, `session.turn.completed`, `llm.response.chunk`, `tool.call.started`, `tool.call.completed`, `agent.subagent.spawned`, `agent.subagent.completed`, `config.reloaded`.

## Dependencies & Configuration

- **Crate Dependencies**: `rcode-core`, `rcode-protocol`, `tokio` (`net`, `io-std`, `io-util`, `sync`, `time`), `serde`, `serde_json`, `async-trait`, `tracing`.
- **Cargo Metadata**: Declares `[package.metadata.rcode] entry = "create_extension"` (`BLD-API-01`).
- **Configuration Namespace**: `"frontend_daemon"`.

## Acceptance / Verification

- **`DMN-ACC-01`**: Two concurrent RPC clients submit turns to distinct `SessionId`s over `TcpLoopback { port: 0 }` (reading `bound_endpoint()` after `init`, `CTR-INV-07`) and `StdioNdjson` (via injectable in-memory duplex streams in unit tests) and receive strictly isolated streaming deltas and final `TurnCompletedEvent`s.
- **`DMN-ACC-02`**: Oversized JSON frames exceeding `max_frame_bytes` are rejected cleanly without crashing the daemon or affecting other connected clients.
- **`DMN-ACC-03`**: Scheduled triggers fire at `interval_secs`, emit `session.turn.submitted`, and update dynamically when `"frontend_daemon"` config hot-reloads.
- **`DMN-ACC-04`**: Root cancellation (`shutdown`) cleanly closes listeners, drains active clients, and unlinks any created Unix socket file.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `DMN-DEC-01` | Lightweight NDJSON/JSON-RPC over `tokio::net` / stdio | Pull heavy HTTP server + OpenSSL stack into default daemon | Keeps `daemon` preset tiny, fast-compiling, 100% static cross-platform, and trivially integrable with editors, supervisors, and scripts (`DIR-INV-03`). |
| `DMN-DEC-02` | Keep `frontend_daemon` completely independent of `frontend_cli` | Special-case headless mode inside `cli_interface` | Allows standalone headless binaries and hybrid CLI+daemon binaries with zero interference (`DIR-INV-02`). |
| `DMN-DEC-03` | Default `DaemonTransport` to `TcpLoopback { port: 7878 }` rather than `StdioNdjson` | Default `StdioNdjson` | Prevents `stdin`/`stdout` contention in hybrid CLI+daemon presets (`PRE-DEC-01`) while keeping `StdioNdjson` opt-in for IDE/supervisor pipes. |
