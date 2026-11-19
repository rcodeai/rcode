# Chatbot Preset Specification (`rcode-chatbot`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `PBOT`

## Purpose

Pre-composed interactive multi-session CLI/TUI agent binary (`presets/chatbot/`) assembling the core microkernel with official runtime, storage, LLM provider, tool execution, live config reload, interactive CLI frontend, and observability extensions into a single static native binary (`DIR-INV-03`, `PRE-INV-01..05`).

## Responsibilities

- Compose the interactive agent extension set in `Cargo.toml` and auto-discover them at build time via `rcode-build` (`build.rs`).
- Configure cooperative OS signal handling (`SIGTERM` → immediate graceful shutdown; `SIGINT` → `HOOK_SIGNAL_INTERRUPT` before falling back to graceful shutdown, `PRE-INV-03`, `CORE-API-08`).
- Expose an opt-in `tui` feature forwarding to `rcode-frontend-cli/tui` (`default = []`).
- Run the full `Engine` lifecycle (`init` → `run` → guaranteed `shutdown`, `CTR-INV-02`).

## Public Contract

### `PBOT-API-01`: Composed Extensions & Features

- **Core**: `rcode-core`
- **Build Dependency**: `rcode-build`
- **Default Composed Extensions**:
  - `rcode-agent-runtime`
  - `rcode-session-store`
  - `rcode-llm-providers` (default providers: `openai`, `anthropic`, `openai-compat`)
  - `rcode-tool-runtime`
  - `rcode-config-loader`
  - `rcode-frontend-cli` (default CLI mode; TUI gated behind `tui` feature)
  - `rcode-observability`
- **Cargo Features**:
  - `default = []`
  - `tui = ["rcode-frontend-cli/tui"]`

### `PBOT-API-02`: Configuration & Entry/Exit Behavior

- **Config Lookup**: Delegated to `rcode-config-loader` (`RCODE_CONFIG` env var → `./rcode.toml` if present → built-in defaults, overridden by `RCODE__*` env vars, `CFG-API-02`).
- **Entry**: Initializes Tokio multi-thread runtime, constructs `EngineBuilder::new().with_registry(build_generated_registry())`, attaches signal handler task (`SIGTERM` / `SIGINT` via `HOOK_SIGNAL_INTERRUPT`), and runs `engine.run_lifecycle()`.
- **Exit**: Exits with code `0` on graceful `/exit`, EOF, `SIGTERM`, or idle `Ctrl+C` (after reverse-topological `shutdown`); exits non-zero with a concise error message on startup/config failure.

## What It MUST NOT Do

- **`PBOT-EXC-01`**: MUST NOT contain reusable domain, LLM, tool, or UI logic (`PRE-EXC-02`).
- **`PBOT-EXC-02`**: MUST NOT belong to root `[workspace] members` (`PRE-EXC-01`).
- **`PBOT-EXC-03`**: MUST NOT link native OpenSSL or dynamic plugins (`DIR-EXC-03`, `PRE-INV-05`).

## Dependencies & Configuration

- **Dependencies**: Listed in `PBOT-API-01` plus `tokio` (`rt-multi-thread`, `macros`, `signal`).
- **Configuration**: Standard `rcode.toml` namespaces (`agent_runtime`, `session_store`, `llm_providers`, `tool_runtime`, `config_loader`, `frontend_cli`, `observability`, plus any user extension namespaces).

## Acceptance / Verification

- **`PBOT-ACC-01`**: `cargo build --release` inside `presets/chatbot/` produces a single static binary with zero OpenSSL/dynamic-plugin dependencies (`cargo tree` check).
- **`PBOT-ACC-02`**: Adding a user extension crate to `Cargo.toml` auto-registers it via `build.rs` with zero changes to `src/main.rs` or any other crate (`DIR-INV-04`).
- **`PBOT-ACC-03`**: `--features tui` compiles cleanly with TUI support while default build excludes TUI crates; `SIGINT` during an active turn cancels only the turn via `HOOK_SIGNAL_INTERRUPT`, and `SIGINT` while idle shuts down cleanly.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `PBOT-DEC-01` | Keep `tui` opt-in (`default = []`) | Enable TUI by default | Keeps default binary lean, fast-compiling, and friendly to minimal terminals and CI environments. |
