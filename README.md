# rcode

[![Rust](https://img.shields.io/badge/Rust-1.99%2B%20(stable)-dea584?logo=rust&logoColor=white)](rcode/rust-toolchain.toml)
[![Edition](https://img.shields.io/badge/Edition-2021-blue)](#project-layout)
[![Architecture](https://img.shields.io/badge/Architecture-Microkernel%20%2B%20Extensions-0969da)](rcode/architecture.spec.md)
[![TLS](https://img.shields.io/badge/TLS-pure--Rust%20rustls-success)](rcode/Cargo.toml)
[![Presets](https://img.shields.io/badge/Presets-minimal%20%7C%20chatbot%20%7C%20daemon-6f42c1)](rcode/presets/spec.md)

**rcode** is an extensible, spec-driven AI coding agent written in Rust. It separates a domain-free async microkernel (`rcode-core`) from modular extensions and standalone binary compositions (`rcode/presets/*`), enabling custom tools, hooks, providers, storage backends, and frontends to be composed at compile time without modifying core, protocol, or official extension code.

## Highlights

- **Domain-free async microkernel** — `rcode-core` provides hierarchical `Scope` cancellation, typed services, ordered hooks, reliable and broadcast event buses, versioned config snapshots with atomic hot reload, and cooperative checkpoint/restore orchestration.
- **Compile-time static discovery** — `rcode-build` inspects active direct Cargo dependencies declaring `[package.metadata.rcode]` and generates deterministic static registration code at build time (no `dlopen`, no scripting runtime).
- **Pure-Rust networking & TLS** — HTTP/TLS uses `reqwest` with `rustls` (`ring` + bundled WebPKI roots), avoiding `openssl-sys` and `native-tls`.
- **Crash-safe persistence & checkpoints** — Append-only JSONL session storage (`fsync_on_append` enabled by default in presets) with cross-process leases, paired with generational file-backed graceful checkpoints (`rcode-checkpoint-support`).
- **Ready-to-build standalone presets** — Choose between `rcode-chatbot` (interactive CLI / opt-in TUI), `rcode-daemon` (headless JSON-RPC 2.0 over TCP loopback, stdio NDJSON, or Unix socket), and `rcode-minimal` (bare-bones custom composition starter).
- **Zero-modification user extensibility** — Copy [`rcode/user_extensions/starter_template/`](rcode/user_extensions/starter_template/) to add custom tools, hooks, and hot-reloadable configuration namespaces.

---

## Architecture Overview

```text
rcode/presets/{minimal,chatbot,daemon}   (standalone binaries; build.rs -> rcode-build)
        │
        ├──▶ rcode/checkpoint_support    (explicitly registered file CheckpointBackend)
        ├──▶ rcode/extensions/*          (official domain extensions; auto-discovered)
        ├──▶ rcode/user_extensions/*     (custom extensions; auto-discovered)
        │
        ▼
   rcode/protocol / *-contract           (zero-I/O shared DTOs, traits, hooks, topics)
        │
        ▼
      rcode/core                         (rcode-core microkernel; zero domain logic)
```

- **`rcode/core/` (`rcode-core`)**: Engine lifecycle, `Scope` hierarchy, typed `Services`, `HookRegistry`, `EventBus`, `ConfigStore`, and checkpoint orchestration.
- **`rcode/protocol/` (`rcode-protocol`)**: Shared zero-I/O agent DTOs, service traits (`SessionStore`, `LlmProvider`, `Tool`, `ToolExecutor`, `SubagentSpawner`), typed hooks, and event topics.
- **`rcode/build_support/` (`rcode-build`)**: Build-script crate (`generate_registry()`) that discovers active direct dependencies with `[package.metadata.rcode]` and emits `$OUT_DIR/generated_registry.rs`.
- **`rcode/checkpoint_support/` (`rcode-checkpoint-support`)**: Shared persistent file-backed `CheckpointBackend` (explicitly registered by each preset/composition, never auto-discovered).

---

## Official Extensions

All official extensions live under `rcode/extensions/` and export `create_extension` via `[package.metadata.rcode]`:

| Crate | Path | Responsibility |
| :--- | :--- | :--- |
| `rcode-agent-runtime` | [`rcode/extensions/agent_runtime/`](rcode/extensions/agent_runtime/) | Multi-session agent loop, LLM↔tool iteration, hierarchical subagents, mailboxes, concurrency limits |
| `rcode-session-store` | [`rcode/extensions/session_store/`](rcode/extensions/session_store/) | Session & history persistence (`memory` and append-only `jsonl` with multi-process lease) |
| `rcode-llm-providers` | [`rcode/extensions/llm_providers/`](rcode/extensions/llm_providers/) | `openai`, `anthropic`, and `openai_compat` (e.g. Ollama, vLLM, DeepSeek) streaming & tool-calling adapters |
| `rcode-tool-runtime` | [`rcode/extensions/tool_runtime/`](rcode/extensions/tool_runtime/) | Tool registry, schema validation, workspace policy, parallel batches; built-ins: `read_file`, `write_file`, `execute_command`, `spawn_subagent` |
| `rcode-config-loader` | [`rcode/extensions/config_loader/`](rcode/extensions/config_loader/) | Layered defaults + TOML + `RCODE__*` env overrides, file watch, `SIGHUP`, and programmatic atomic reload |
| `rcode-frontend-cli` | [`rcode/extensions/frontend_cli/`](rcode/extensions/frontend_cli/) | Multi-session interactive CLI with streaming output, slash commands, turn cancellation, and opt-in `tui` |
| `rcode-frontend-daemon` | [`rcode/extensions/frontend_daemon/`](rcode/extensions/frontend_daemon/) | Headless JSON-RPC 2.0 / NDJSON server (loopback TCP, stdio, Unix socket) and scheduled triggers |
| `rcode-observability` | [`rcode/extensions/observability/`](rcode/extensions/observability/) | Read-only structured tracing, token usage, tool latency, subagent execution tree, and reload auditing |

---

## Prerequisites

- **Rust toolchain**: `stable` channel, **Rust 1.99+** (`edition = "2021"`, configured via [`rcode/rust-toolchain.toml`](rcode/rust-toolchain.toml) and [`rcode/Cargo.toml`](rcode/Cargo.toml)). Run Cargo and rustup commands from `rcode/` so rustup discovers its `rust-toolchain.toml`; for standalone presets, pass `--manifest-path` relative to `rcode/`.
- **LLM API credentials** (for `rcode-chatbot` / `rcode-daemon` when invoking an LLM): an API key environment variable such as `OPENAI_API_KEY` or `ANTHROPIC_API_KEY`, or an `openai_compat` endpoint such as a local server.

> **Important:** `rcode-build` runs `cargo metadata --offline --locked` during preset builds. Keep each preset's `Cargo.lock` under `rcode/presets/` up to date and ensure dependencies are available in Cargo's cache if building completely offline.

---

## Quick Start

### 1. Create a `rcode.toml` configuration

`rcode-chatbot` and `rcode-daemon` do **not** auto-register an LLM provider just from `OPENAI_API_KEY` alone—you must declare at least one provider under `[llm_providers.providers.<id>]` (the default agent model uses provider `"openai"` and model `"gpt-4o-mini"`).

Create `rcode.toml` in the directory from which you will run the preset (the repository's `rcode/` directory in the commands below), or point `RCODE_CONFIG=/path/to/rcode.toml` at it:

```toml
[llm_providers.providers.openai]
kind = "openai"
# api_key_env defaults to "OPENAI_API_KEY" for kind = "openai"
# base_url defaults to "https://api.openai.com/v1"

# Optional Anthropic example:
# [llm_providers.providers.anthropic]
# kind = "anthropic"
# api_key_env = "ANTHROPIC_API_KEY"

# Optional OpenAI-compatible example (e.g. Ollama / vLLM / DeepSeek):
# [llm_providers.providers.local]
# kind = "openai_compat"
# base_url = "http://127.0.0.1:11434/v1"
```

### 2. Build and run `rcode-chatbot`

```sh
cd rcode

export OPENAI_API_KEY="sk-..."

# Plain line-oriented CLI (default)
cargo run --release --manifest-path presets/chatbot/Cargo.toml

# With opt-in full-screen TUI (activates automatically when stdin & stdout are a TTY)
cargo run --release --manifest-path presets/chatbot/Cargo.toml --features tui
```

> Note: Presets do not take CLI flags or subcommands; configuration is provided via `rcode.toml` and environment variables.

---

## Presets & Usage

Each directory under `rcode/presets/` is a standalone Cargo project excluded from the `rcode/` workspace so dependency graphs and `Cargo.lock` files stay independent:

| Preset | Binary | Cargo Features | Details |
| :--- | :--- | :--- | :--- |
| [`rcode/presets/chatbot/`](rcode/presets/chatbot/README.md) | `rcode-chatbot` | `default = []`; optional `tui` | Interactive multi-session CLI (or TUI with `--features tui` on a TTY) |
| [`rcode/presets/daemon/`](rcode/presets/daemon/README.md) | `rcode-daemon` | `default = []` | Headless JSON-RPC 2.0 daemon (loopback TCP, stdio NDJSON, Unix socket) |
| [`rcode/presets/minimal/`](rcode/presets/minimal/README.md) | `rcode-minimal` | `default = []` | Bare-bones template (`rcode-core` + `rcode-checkpoint-support` only; no TOML/env loader) |

### Interactive Chatbot (`rcode-chatbot`)

Built-in slash commands:

- `/help` — Show available commands
- `/config` — Display active `frontend_cli` configuration
- `/new [title]` — Create and focus a new session
- `/sessions` — List known sessions
- `/switch <id>` — Switch focus to another session
- `/close [id]` — Close the focused or specified session
- `/reload` — Trigger immediate configuration reload
- `/exit` — Gracefully commit checkpoint and exit

Any other non-empty line is submitted as a prompt to the focused session.

- **Interrupting / Exiting**: Pressing `Ctrl+C` (`SIGINT`) cancels an active turn in the focused session if one is running; when idle (or on `/exit`, EOF, or `SIGTERM`), the process prepares and commits a graceful checkpoint before shutting down.
- **TUI keybindings** (when compiled with `--features tui`, configurable under `[frontend_cli.keybindings]`):
  - Submit: `enter` · Cancel turn: `ctrl+c` · Next session: `ctrl+n` · Scroll: `up` / `down` · Quit: `ctrl+q`

### Headless Daemon (`rcode-daemon`)

By default (when `[frontend_daemon]` is omitted), `rcode-daemon` listens on loopback TCP `127.0.0.1:7878`.

Available transports under `[frontend_daemon]`:

- `tcp_loopback` — `{ type = "tcp_loopback", port = 7878 }` (`port = 0` requests an OS-assigned ephemeral port)
- `stdio_ndjson` — `{ type = "stdio_ndjson" }` (newline-delimited JSON-RPC 2.0 over stdin/stdout; keep logs on stderr or `observability.log_file`)
- `unix_socket` — `{ type = "unix_socket", path = "/tmp/rcode-daemon.sock" }` (Unix only; socket file is removed on exit)

> **Important:** When defining a `[frontend_daemon]` table in `rcode.toml`, include `transport` and all four limit fields (`max_connections`, `max_frame_bytes`, `max_requests_per_second`, `max_request_burst`); only `schedules` may be omitted.

```toml
[frontend_daemon]
transport = { type = "stdio_ndjson" }
max_connections = 64
max_frame_bytes = 1048576
max_requests_per_second = 20
max_request_burst = 40

# Optional periodic triggers:
# [[frontend_daemon.schedules]]
# id = "heartbeat"
# session_id = "default"
# interval_secs = 300
# prompt = "Summarize pending workspace changes."
# enabled = true
```

Supported JSON-RPC 2.0 methods:

- `health`
- `session.create`
- `session.list`
- `session.close`
- `turn.submit`
- `turn.cancel`
- `config.reload`

### Minimal Binary Template (`rcode-minimal`)

`rcode/presets/minimal/` links only `rcode-core` and `rcode-checkpoint-support` (namespace `minimal`), reads no `rcode.toml` or env config layer, and serves as a clean starting point for assembling your own custom binary. Add any auto-discoverable extension crate to its `Cargo.toml` `[dependencies]` and rebuild.

---

## Configuration Reference

`rcode-chatbot` and `rcode-daemon` use `rcode-config-loader`.

### File Discovery & Layer Precedence

Configuration file path resolution (fixed for the process lifetime):

1. Non-empty `RCODE_CONFIG`
2. Non-empty `RCODE__CONFIG_LOADER__PATH`
3. Preset override/default `config_loader.path` (if provided)
4. `./rcode.toml` in the current working directory (only if it already exists)
5. Otherwise, no TOML file is loaded

Merge precedence (lowest to highest):

`preset defaults` < `TOML file` < `preset overrides` < `RCODE__*` environment variables

Both `rcode-chatbot` and `rcode-daemon` seed preset defaults with:

```toml
[session_store]
backend = "jsonl"
fsync_on_append = true
```

Structured environment overrides map `RCODE__<SECTION>__<KEY>` (lowercased) onto the config tree, parsing values as JSON first and falling back to strings:

```sh
export RCODE__SESSION_STORE__FSYNC_ON_APPEND=false
export RCODE__OBSERVABILITY__LOG_FILTER="info,rcode_core=debug"
```

Reloading is supported via native file watching (`config_loader.watch_enabled = true`), Unix `SIGHUP`, CLI `/reload`, or daemon RPC `config.reload`. Settings marked restart-required (`config_loader.path`, `checkpoint.directory`, `session_store.backend`, `session_store.data_dir`, `frontend_daemon.transport`, `observability.format`, `observability.log_file`) are validated and reported as pending restart rather than silently ignored.

### Configuration Sections

| Section | Key Settings & Defaults | Notes |
| :--- | :--- | :--- |
| `[llm_providers]` | `providers.<name>.kind` (`"openai"` / `"anthropic"` / `"openai_compat"`), `base_url`, `api_key_env`, `default_timeout_ms`, `default_max_retries`, `extra_headers` | Empty map by default; keys are read lazily from env at request time |
| `[agent_runtime]` | `default_provider` (`"openai"`), `default_model` (`"gpt-4o-mini"`), `system_prompt`, `temperature`, `max_tokens`, `request_timeout_ms` (`120000`), `max_retries` (`2`), `stream_responses` (`true`), `max_tool_iterations` (`8`), `max_concurrent_sessions` (`8`), `max_subagent_depth` (`3`), `max_concurrent_subagents` (`4`), `tool_batch_timeout_ms` (`120000`), `auto_create_session` (`false`), `mailbox_capacity` (`32`) | Defaults apply when the section is omitted; if present, supply all non-optional fields |
| `[session_store]` | `backend` (`"memory"` / `"jsonl"`), `data_dir` (default `~/.rcode/sessions/<id>/data/`), `max_messages_per_context`, `fsync_on_append` | Presets default to `backend = "jsonl"`, `fsync_on_append = true` |
| `[tool_runtime]` | `workspace_root` (`"."`), `default_timeout_ms` (`30000`), `max_output_bytes` (`65536`), `allowed_commands` (`[]`), `max_parallel_calls` (`4`), `enable_builtin_fs` (`true`), `enable_builtin_command` (`true`), `enable_builtin_subagent_tool` (`true`) | `allowed_commands = []` is deny-by-default; defaults apply when section is omitted, or provide all fields if present |
| `[checkpoint]` | `directory` (default `~/.rcode/checkpoints/<preset>`), `retention` (`3`) | Path must be absolute, `~`, or `~/...` without `..` |
| `[config_loader]` | `watch_enabled` (`true`), `debounce_ms` (`200`, min `20`), `env_prefix` (`"RCODE__"`) | Partial section supported; `config_loader.path` cannot be set inside the TOML file itself |
| `[frontend_cli]` | `prompt` (`"rcode> "`), `history_file`, `enable_syntax_highlighting` (`false`), `show_subagent_tree` (`true`), `show_tool_output` (`true`), `keybindings` (`tui` feature only) | Partial section supported |
| `[frontend_daemon]` | `transport` (`tcp_loopback:7878`), `max_connections` (`64`), `max_frame_bytes` (`1048576`), `max_requests_per_second` (`20`), `max_request_burst` (`40`), `schedules` (`[]`) | If section is present, provide `transport` and all 4 limit fields |
| `[observability]` | `log_filter` (`"info"`), `format` (`"compact"` / `"pretty"` / `"json"`), `log_file` (default stderr), `track_token_usage` (`true`), `track_tool_latency` (`true`), `track_subagent_tree` (`true`) | Partial section supported |

### Checkpoints, Sessions & Signals

- **Paths**: Default session data lives under `~/.rcode/sessions/<session_id>/data/`, and default checkpoints under `~/.rcode/checkpoints/<namespace>/` (`HOME` on Unix, `USERPROFILE` on Windows).
- **Graceful shutdown & restore**: On startup, presets restore the newest complete checkpoint generation before admitting input/requests (failing closed if missing backend, lock conflict, or corrupt latest generation). On clean exit (`SIGTERM`, unhandled `SIGINT`/Ctrl+C, `/exit`, or CLI EOF), presets run checkpoint preparation (30,000 ms deadline) and atomic commit before draining ordinary tasks (5,000 ms deadline). Forced shutdown/panics do not commit checkpoints.

---

## Authoring Custom Extensions

You can add custom tools, hooks, providers, or config namespaces without touching `rcode/core/`, `rcode/protocol/`, or `rcode/extensions/`:

1. Read the [User Extension Authoring Guide](rcode/user_extensions/README.md) (`UEXT-INV-01..06`).
2. Copy the [Starter Template](rcode/user_extensions/starter_template/README.md):
   ```sh
   cd rcode

   cp -R user_extensions/starter_template user_extensions/my_extension
   ```
3. In `user_extensions/my_extension/Cargo.toml` (from `rcode/`), keep `[package.metadata.rcode] entry = "create_extension"` and export `pub fn create_extension() -> CoreResult<Arc<dyn Extension>>`.
4. From `rcode/`, copy a standalone preset (such as `presets/minimal/` or `presets/chatbot/`) to `presets/my_preset/` and add your crate under `[dependencies]` in `presets/my_preset/Cargo.toml`. `rcode-build` will discover and link it automatically.

---

## Development & Testing

Run the `rcode/` workspace unit and integration test suites (note: `rcode/presets/*` are excluded from the workspace and tested via `--manifest-path`):

```sh
cd rcode

# Workspace (core, build_support, protocol, checkpoint_support, extensions/*, user_extensions/*)
cargo test --workspace --lib --tests

# Standalone presets
cargo test --manifest-path presets/minimal/Cargo.toml
cargo test --manifest-path presets/daemon/Cargo.toml
cargo test --manifest-path presets/chatbot/Cargo.toml
cargo test --manifest-path presets/chatbot/Cargo.toml --features tui
```

Build standalone release binaries:

```sh
cd rcode

cargo build --release --manifest-path presets/minimal/Cargo.toml
cargo build --release --manifest-path presets/daemon/Cargo.toml
cargo build --release --manifest-path presets/chatbot/Cargo.toml
cargo build --release --manifest-path presets/chatbot/Cargo.toml --features tui
```

---

## Project Layout

```text
.
├── .gitignore
├── AGENTS.md
├── README.md
└── rcode/
    ├── Cargo.toml
    ├── Cargo.lock
    ├── rust-toolchain.toml
    ├── core/                  # rcode-core microkernel
    ├── protocol/              # rcode-protocol shared domain contracts
    ├── build_support/         # rcode-build compile-time extension discovery
    ├── checkpoint_support/    # rcode-checkpoint-support file checkpoint backend
    ├── extensions/            # 8 official modular extensions
    │   └── spec.md
    ├── presets/               # Standalone binary compositions (minimal, chatbot, daemon)
    │   └── spec.md
    ├── user_extensions/       # Authoring guide & starter_template
    │   └── spec.md
    ├── tasks.md
    ├── core.spec.md           # Tier 0: Immutable project direction (North Star)
    ├── architecture.spec.md   # Tier 1: Global architecture specification
    └── contracts.spec.md      # Tier 1: Cross-cutting contracts
```

## Specifications

`rcode` is developed spec-first. Authoritative design contracts live in `rcode/` and each component root:

- [`rcode/core.spec.md`](rcode/core.spec.md) — Tier 0 immutable core direction (`DIR-*`)
- [`rcode/architecture.spec.md`](rcode/architecture.spec.md) — Tier 1 layers, dependency boundaries, and static composition (`ARCH-*`)
- [`rcode/contracts.spec.md`](rcode/contracts.spec.md) — Tier 1 error model, shared keys, event/hook conventions, and lifecycle (`CTR-*`)
- [`rcode/extensions/spec.md`](rcode/extensions/spec.md), [`rcode/presets/spec.md`](rcode/presets/spec.md), [`rcode/user_extensions/spec.md`](rcode/user_extensions/spec.md) — Container rules
- [`AGENTS.md`](AGENTS.md) — Spec governance and change classification rules
