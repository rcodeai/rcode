# Daemon Preset Specification (`rcode-daemon`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `PDMN`

## Purpose

Pre-composed headless multi-session background agent service binary (`presets/daemon/`) assembling the core microkernel with official runtime, storage, LLM provider, tool execution, live config reload, headless RPC/scheduled daemon frontend, and observability extensions (`DIR-INV-03`, `PRE-INV-01..05`).

## Responsibilities

- Compose the headless daemon extension set in `Cargo.toml` (excluding interactive terminal crates) and auto-discover them via `rcode-build` (`build.rs`).
- Wire `SIGTERM` and `SIGINT` centrally (`SIGTERM` → immediate graceful shutdown; `SIGINT` → `HOOK_SIGNAL_INTERRUPT` → graceful shutdown when unhandled, `PRE-INV-03`, `CORE-API-08`).
- Run the full `Engine` lifecycle (`init` → `run` → guaranteed `shutdown`, `CTR-INV-02`) cleanly under supervisors, containers, or IDE stdio pipes.

## Public Contract

### `PDMN-API-01`: Composed Extensions & Features

- **Core**: `rcode-core`
- **Build Dependency**: `rcode-build`
- **Default Composed Extensions**:
  - `rcode-agent-runtime`
  - `rcode-session-store`
  - `rcode-llm-providers`
  - `rcode-tool-runtime`
  - `rcode-config-loader`
  - `rcode-frontend-daemon`
  - `rcode-observability`
- **Cargo Features**:
  - `default = []`

### `PDMN-API-02`: Configuration & Entry/Exit Behavior

- **Config Lookup**: Delegated to `rcode-config-loader` (`RCODE_CONFIG` → `./rcode.toml` → defaults, overridden by `RCODE__*` env vars). Default transport is `TcpLoopback { port: 7878 }` (`DMN-API-02`); `StdioNdjson` or `UnixSocket` is selected explicitly via config/env.
- **Logging Discipline**: All logs target `stderr` or `observability.log_file` (`OBS-EXC-02`), keeping `stdout` strictly clean for optional `StdioNdjson` framing.
- **Exit**: Graceful drain on `SIGTERM`/`SIGINT` (closing listeners, finishing in-flight responses within shutdown timeout, unlinking Unix socket if created, flushing `session_store`).

## What It MUST NOT Do

- **`PDMN-EXC-01`**: MUST NOT link `rcode-frontend-cli` or TUI dependencies by default (`PRE-DEC-01`).
- **`PDMN-EXC-02`**: MUST NOT contain reusable domain or RPC transport logic (`PRE-EXC-02`).
- **`PDMN-EXC-03`**: MUST NOT belong to root `[workspace] members` (`PRE-EXC-01`) or link OpenSSL/dynamic plugins (`DIR-EXC-03`).

## Dependencies & Configuration

- **Dependencies**: Listed in `PDMN-API-01` plus `tokio` (`rt-multi-thread`, `macros`, `signal`).
- **Configuration**: Standard `rcode.toml` namespaces (`agent_runtime`, `session_store`, `llm_providers`, `tool_runtime`, `config_loader`, `frontend_daemon`, `observability`, plus any user extension namespaces).

## Acceptance / Verification

- **`PDMN-ACC-01`**: `cargo build --release` inside `presets/daemon/` produces a single static headless binary with zero CLI/TUI/OpenSSL dependencies.
- **`PDMN-ACC-02`**: Daemon starts, answers `health` and multi-session `session.create` / `turn.submit` JSON-RPC calls, and shuts down cleanly on `SIGTERM` / `SIGINT`.
- **`PDMN-ACC-03`**: Adding a user extension crate to `Cargo.toml` auto-registers it with zero changes to `src/main.rs` or upstream crates (`DIR-INV-04`).

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `PDMN-DEC-01` | Default `frontend_daemon` transport to `TcpLoopback` rather than `StdioNdjson` | Default `StdioNdjson` | Safe by default in interactive shells, background supervisors, and hybrid CLI+daemon compositions without accidentally seizing `stdin`/`stdout`. |
