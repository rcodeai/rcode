# Presets Directory Specification

- **Status**: `Approved`
- **Tier**: `Container`
- **ID Prefix**: `PRE`

## Purpose

Pre-composed, ready-to-run standalone binary templates under `presets/`. Users build them directly or copy a preset to compose custom extension subsets (including `user_extensions/*` or external crates.io extensions) into a single cross-platform static binary (`DIR-INV-03`, `DIR-INV-04`).

## Structure & Naming Conventions

Each preset is a standalone, compilable Cargo project outside the root `[workspace]` (`CTR-INV-05`, `ARCH-DEC-03`):

```text
presets/
├── spec.md                   # This container specification
├── chatbot/                  # Interactive multi-session CLI/TUI agent
│   ├── Cargo.toml            # [build-dependencies] rcode-build; selected extensions
│   ├── build.rs              # Calls rcode_build::generate_registry()
│   ├── spec.md
│   ├── README.md
│   └── src/main.rs
├── daemon/                   # Headless multi-session background agent service
│   ├── Cargo.toml
│   ├── build.rs
│   ├── spec.md
│   ├── README.md
│   └── src/main.rs
└── minimal/                  # Bare-bones template (rcode-core only)
    ├── Cargo.toml
    ├── build.rs
    ├── spec.md
    ├── README.md
    └── src/main.rs
```

### Standard Presets

- **`chatbot`**: Composes `rcode-core` + `rcode-agent-runtime` + `rcode-session-store` + `rcode-llm-providers` + `rcode-tool-runtime` + `rcode-config-loader` + `rcode-frontend-cli` + `rcode-observability` for interactive multi-session terminal/TUI work with subagents and hot config reload.
- **`daemon`**: Composes `rcode-core` + `rcode-agent-runtime` + `rcode-session-store` + `rcode-llm-providers` + `rcode-tool-runtime` + `rcode-config-loader` + `rcode-frontend-daemon` + `rcode-observability` for headless multi-session RPC/IPC/scheduled automation.
- **`minimal`**: Composes `rcode-core` only (zero extensions) as a clean starting template for custom static binaries.

### User Presets

Users MAY create custom presets under `presets/<name>/` (or anywhere outside this repository) following the exact same standalone Cargo project layout — achieving 100% zero edits to upstream files when composing custom extensions (`DIR-INV-04`). Multiple frontends (e.g., `frontend_cli` + `frontend_daemon`) MAY coexist in a single preset (when combined, `frontend_daemon` MUST use a non-stdio transport such as `TcpLoopback` or `UnixSocket` so it does not compete with `frontend_cli` for `stdin`/`stdout`).

## Child Entry Requirements

- **`PRE-INV-01` (Standalone Project Layout)**: Each preset MUST be a standalone Cargo project at `presets/<name>/` containing `Cargo.toml`, `build.rs`, `src/main.rs`, `spec.md`, and `README.md`.
- **`PRE-INV-02` (Dependency Declaration)**: `Cargo.toml` MUST declare `rcode-core` under `[dependencies]`, `rcode-build` under `[build-dependencies]`, and zero or more extension crates (by path or registry).
- **`PRE-INV-03` (Runtime Entry & Cooperative Signal Handling)**: `src/main.rs` MUST:
  1. Initialize the `tokio` runtime.
  2. Build `ExtensionRegistry` via `include!(concat!(env!("OUT_DIR"), "/generated_registry.rs"))` (optionally adding or overriding extensions programmatically via `EngineBuilder::register` / `EngineBuilder::replace`).
  3. Wire OS termination signals centrally without racing with extensions:
     - `SIGTERM` (Unix) directly invokes `root_scope.request_shutdown()`.
     - `SIGINT` (`Ctrl+C`) triggers `rcode_core::HOOK_SIGNAL_INTERRUPT` on `root_scope` (`CORE-API-08`); if hooks return `HookOutcome::Continue` (no extension consumed the interrupt), `main.rs` calls `root_scope.request_shutdown()`.
  4. Execute the full `Engine` lifecycle (`init` → `run` → guaranteed `shutdown`, `CTR-INV-02`).
- **`PRE-INV-04` (Composition Spec)**: Each preset's `spec.md` MUST document its composed extensions, default feature flags, configuration file lookup path, and entry/exit behavior.
- **`PRE-INV-05` (Single-Binary Release)**: `cargo build --release` inside `presets/<name>/` MUST produce a single static native binary requiring zero external runtimes and zero system OpenSSL (`DIR-INV-03`, `CTR-INV-06`).

## Exclusions (`MUST NOT`)

- **`PRE-EXC-01`**: Presets MUST NOT be listed in the root `Cargo.toml` `[workspace] members`.
- **`PRE-EXC-02`**: Presets MUST NOT contain reusable domain logic that belongs in `extensions/` or `user_extensions/`.
- **`PRE-EXC-03`**: Presets MUST NOT rely on dynamic plugin loading or external runtime interpreters (`DIR-EXC-03`).

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `PRE-DEC-01` | Allow zero, one, or multiple frontends/extensions per preset orchestrated by two-phase `Engine` | Require exactly one entry extension | Supports `minimal` (zero extensions), `daemon` (headless), and hybrid binaries combining CLI + daemon + custom hooks simultaneously. |
| `PRE-DEC-02` | Each preset runs a minimal `build.rs` delegating to `rcode-build` | Copy-pasting build codegen scripts per preset; putting `build.rs` in `rcode-core` | Keeps preset boilerplate to ~3 lines while preserving clean downward Cargo dependencies (`ARCH-INV-02`). |
| `PRE-DEC-03` | Route `SIGINT` through `rcode_core::HOOK_SIGNAL_INTERRUPT` from `main.rs` while mapping `SIGTERM` directly to `root_scope.request_shutdown()` | Let `main.rs` and `frontend_cli` independently install `tokio::signal::ctrl_c()` listeners | Prevents process-wide `Ctrl+C` races between presets and interactive frontends while preserving two-tier turn-cancel vs. exit UX (`CTR-DEC-09`). |
