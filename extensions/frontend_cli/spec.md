# CLI / TUI Frontend Extension Specification (`rcode-frontend-cli`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `CLI`

## Purpose

Provides the interactive terminal user interface (`rcode-frontend-cli`) supporting multiple concurrent sessions, subagent activity display, streaming responses, special slash commands (including `/new`, `/sessions`, `/switch`, `/reload`), single-turn `Ctrl+C` interruption, and an opt-in `tui` Cargo feature — communicating exclusively through `rcode-core` and `rcode-protocol` (`DIR-INV-02`, `ARCH-INV-02`).

## Responsibilities

- Provide an interactive prompt loop reading user input from stdin (or TUI input handler under `feature = "tui"`) and persisting command history to a configured file.
- Support switching between multiple concurrent sessions (`/new [title]`, `/sessions`, `/switch <id>`, `/close [id]`), submitting normal prompts as `topics::SESSION_TURN_SUBMITTED` (`PROTO-API-03`), and awaiting `topics::SESSION_TURN_COMPLETED` before re-displaying the active prompt (preventing prompt/stream interleaving).
- Handle built-in frontend commands locally (`/help`, `/exit`, `/config`, `/reload`, `/new`, `/sessions`, `/switch`, `/close`), invoking `dyn rcode_protocol::SessionController` (for session create/list/close and single-turn cancellation) and `dyn rcode_core::ConfigReloader` (for `/reload`) from `Services` when registered.
- Subscribe to scoped events (`llm.response.chunk`, `llm.response.completed`, `llm.error`, `tool.call.started`, `tool.call.output_chunk`, `tool.call.completed`, `agent.subagent.spawned`, `agent.subagent.completed`, `session.turn.completed`, `frontend.output.display`, `config.reloaded`, `config.reload.failed`) and render only events matching the currently focused `SessionId` (plus global notices), invoking `hooks::FRONTEND_ON_OUTPUT_DISPLAY` before output.
- Implement cooperative two-tier `Ctrl+C` behavior via `rcode_core::HOOK_SIGNAL_INTERRUPT` (`CORE-API-08`, `PRE-INV-03`): during `init`, registers a `FailFast` handler on `HOOK_SIGNAL_INTERRUPT` that cancels the currently active turn on the focused session and returns `HookOutcome::ShortCircuit` when a turn is in flight, or returns `HookOutcome::Continue` at an idle prompt so the preset's central signal handler initiates graceful root shutdown (and `/exit` / EOF directly invoke `scope.request_shutdown()`). MUST NOT install its own competing `tokio::signal::ctrl_c()` handler.
- Keep all TUI crates strictly opt-in behind `feature = "tui"` (`default = []`).

## Public Contract

### `CLI-API-01`: Extension Identity, Ordering, Features, & Factory

```rust
// Spec: CLI-API-01
pub fn create_extension() -> rcode_core::CoreResult<std::sync::Arc<dyn rcode_core::Extension>>;
```

`FrontendCliExtension` implements `rcode_core::Extension`:
- `name() -> "frontend_cli"`
- `depends_on() -> &[]`
- `after() -> &["config_loader", "agent_runtime"]`
- `init(&self, scope: &Scope)`: Loads `CliConfig` from `"frontend_cli"`, registers `HOOK_CONFIG_VALIDATE` and `HOOK_SIGNAL_INTERRUPT` (`CORE-API-08`), and pre-subscribes to required `EventBus` topics.
- `run(&self, scope: Scope)`: Runs interactive CLI (or TUI when `--features tui` is enabled) session loop and output renderer concurrently until `/exit`, EOF, or root cancellation.
- `shutdown(&self, scope: &Scope)`: Flushes terminal state (restoring raw mode if TUI active) and persists input history.

### `CLI-API-02`: Hot-Reloadable Configuration (`"frontend_cli"`)

```rust
// Spec: CLI-API-02
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CliConfig {
    pub prompt: String,
    pub history_file: Option<std::path::PathBuf>,
    pub enable_syntax_highlighting: bool,
    pub show_subagent_tree: bool,
    pub show_tool_output: bool,
    #[cfg(feature = "tui")]
    pub keybindings: TuiKeybindings,
}

#[cfg(feature = "tui")]
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct TuiKeybindings {
    pub submit: String,
    pub cancel_turn: String,
    pub next_session: String,
    pub scroll_up: String,
    pub scroll_down: String,
    pub quit: String,
}
```

### `CLI-API-03`: Turn Synchronization & Multi-Session Isolation

- Tracks a set of known sessions from `topics::SESSION_CREATED` / `topics::SESSION_CLOSED` and maintains a `focused_session_id`.
- Events belonging to background sessions do NOT interleave into the focused session's terminal output (they may update a compact status indicator or TUI session tab badge).
- After publishing `topics::SESSION_TURN_SUBMITTED`, waits for the matching `TurnId` on `topics::SESSION_TURN_COMPLETED` (while streaming `llm.response.chunk` and tool/subagent status lines) before rendering the next interactive prompt.
- Switching focus via `/switch <id>` lets the user interact with another session while a previous session continues running in the background.

## What It MUST NOT Do

- **`CLI-EXC-01`**: MUST NOT invoke LLM APIs, execute tools, or depend on `rcode-agent-runtime`, `rcode-llm-providers`, `rcode-tool-runtime`, or `rcode-session-store`.
- **`CLI-EXC-02`**: MUST NOT couple `agent_runtime` to CLI-specific keys or assume it is the sole frontend in the binary (`frontend_cli` and `frontend_daemon` may coexist).
- **`CLI-EXC-03`**: MUST NOT enable TUI dependencies (`ratatui`, `crossterm`) in default Cargo features (`default = []`).
- **`CLI-EXC-04`**: MUST NOT leave the terminal in raw mode on panic, cancellation, or shutdown.

## Extension Points

- **Hooks Triggered**: `frontend.on_output_display` (`IsolateAndLog`).
- **Hooks Registered**: `config.validate` (`"frontend_cli"`), `signal.interrupt` (`HOOK_SIGNAL_INTERRUPT`, `CORE-API-08` — short-circuits when cancelling an active turn).
- **Events Published**: `session.turn.submitted`, `frontend.output.display`.
- **Events Consumed**: `session.created`, `session.closed`, `session.turn.started`, `session.turn.completed`, `llm.response.chunk`, `llm.response.completed`, `llm.error`, `tool.call.started`, `tool.call.output_chunk`, `tool.call.completed`, `agent.subagent.spawned`, `agent.subagent.completed`, `frontend.output.display`, `config.reloaded`, `config.reload.failed`.

## Dependencies & Configuration

- **Crate Dependencies**: `rcode-core`, `rcode-protocol`, `tokio` (`io-std`, `io-util`, `sync`), `serde`, `serde_json`, `async-trait`, `tracing`. Optional TUI crates (`ratatui`, `crossterm`) strictly gated behind `feature = "tui"` with `default = []`.
- **Cargo Metadata**: Declares `[package.metadata.rcode] entry = "create_extension"` (`BLD-API-01`).
- **Configuration Namespace**: `"frontend_cli"`.

## Acceptance / Verification

- **`CLI-ACC-01`**: Interactive loop (tested deterministically over injectable in-memory `AsyncBufRead` / `AsyncWrite` streams per `CTR-INV-07`) handles `/help`, `/config`, `/new`, `/sessions`, `/switch`, `/close`, `/reload`, and `/exit` cleanly without panicking; `HOOK_SIGNAL_INTERRUPT` cancels only the active turn (`ShortCircuit`) when busy and yields (`Continue`) when idle; exits gracefully on `/exit`, EOF, or root cancellation.
- **`CLI-ACC-02`**: Normal input publishes `topics::SESSION_TURN_SUBMITTED` for `focused_session_id` and waits for matching `topics::SESSION_TURN_COMPLETED` before displaying the next prompt, rendering only focused-session streaming/tool/subagent events without cross-session interleaving.
- **`CLI-ACC-03`**: Hot-reloading `"frontend_cli"` updates `prompt`, `enable_syntax_highlighting`, and `show_subagent_tree` live without restarting the session; history persists to `history_file` on shutdown.
- **`CLI-ACC-04`**: Compiling `rcode-frontend-cli` with default features pulls zero TUI crate dependencies; `--features tui` compiles with TUI rendering and keybindings cleanly.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `CLI-DEC-01` | Submit `session.turn.submitted` and synchronize prompt re-display on `session.turn.completed` | Legacy `cli.user_input` / `cli.output_buffer` shared strings | Eliminates CLI naming leakage into headless daemons, removes `cli.output_buffer` write races, and prevents prompt/stream interleaving across multi-iteration tool turns. |
| `CLI-DEC-02` | Support multi-session focus switching (`/new`, `/sessions`, `/switch`) with background session isolation | Single hardcoded interactive session | Directly surfaces the microkernel's multi-session architecture to interactive users. |
