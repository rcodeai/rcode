# Extensions Directory Specification

- **Status**: `Approved`
- **Tier**: `Container`
- **ID Prefix**: `EXT`

## Purpose

Defines the container rules for official first-party extensions under `extensions/`. Official extensions are decomposed into 8 orthogonal crates implementing all domain, storage, provider, tooling, configuration, frontend, and observability capabilities outside `rcode-core` (`DIR-INV-01`, `DIR-INV-02`, `ARCH-INV-01`).

## Structure & Naming Conventions

```text
extensions/
├── spec.md                   # This container specification
├── agent_runtime/            # Package: rcode-agent-runtime
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   └── src/lib.rs
├── session_store/            # Package: rcode-session-store
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   └── src/lib.rs
├── llm_providers/            # Package: rcode-llm-providers
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   └── src/lib.rs
├── tool_runtime/             # Package: rcode-tool-runtime
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   └── src/lib.rs
├── config_loader/            # Package: rcode-config-loader
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   └── src/lib.rs
├── frontend_cli/             # Package: rcode-frontend-cli
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   └── src/lib.rs
├── frontend_daemon/          # Package: rcode-frontend-daemon
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   └── src/lib.rs
└── observability/            # Package: rcode-observability
    ├── Cargo.toml
    ├── spec.md
    ├── tasks.md
    └── src/lib.rs
```

- Directory names use `snake_case` (`extensions/<name>/`).
- Cargo package names use `rcode-<kebab-case-name>` (`CTR-INV-06`).

## Child Entry Requirements

- **`EXT-INV-01` (Crate Root Layout)**: Every child extension MUST reside at `extensions/<name>/` and contain `Cargo.toml`, `spec.md`, `tasks.md`, and `src/lib.rs` at the crate root.
- **`EXT-INV-02` (Extension Trait & Static Discovery Metadata)**: Every child extension MUST:
  - Implement `rcode_core::Extension` (`CORE-API-01`) with a unique `name()`, explicit `depends_on()` (hard) and `after()` (soft) declarations, and `init(&Scope)` / `run(Scope)` / `shutdown(&Scope)` lifecycle methods.
  - Declare `[package.metadata.rcode]` in `Cargo.toml` exposing its static factory function (`entry = "create_extension"` by default) matching `fn() -> rcode_core::CoreResult<std::sync::Arc<dyn rcode_core::Extension>>` (`BLD-API-01`).
- **`EXT-INV-03` (Decoupled Communication & Zero Mutual Interference)**: Child extensions MAY depend only on `rcode-core`, `rcode-protocol`, optional zero-I/O `*-contract` crates (`CTR-API-04`), and approved workspace third-party crates. They MUST communicate with sibling implementation extensions exclusively through `Services`, `StateKey<T>`, `HookKey<P>`, `EventTopic<T>`, and `ConfigStore`, NEVER by importing another implementation extension crate or its internal modules (`DIR-INV-02`, `ARCH-INV-02`).
- **`EXT-INV-04` (Layered Contract Ownership & Hot-Reload Participation)**: Core shared contracts live in `contracts.spec.md` and `protocol/spec.md` (`CTR-API-02..03`, `CTR-EVT-02`, `CTR-HOOK-02`). When a new independent official feature domain introduces its own domain-specific service trait, `StateKey<T>`, `HookKey<P>`, or `EventTopic<T>`, it MAY publish a dedicated zero-I/O `<feature>-contract` crate with a unique namespace prefix (`CTR-API-04`) instead of modifying `contracts.spec.md` or `protocol/`. Extensions with runtime configuration MUST read their own namespace from `Scope::config()` and register a `config.validate` hook (`CTR-INV-04`) to participate in startup validation and atomic hot reload.
- **`EXT-INV-05` (Multi-Session & Scope Safety)**: Extensions MUST NEVER store per-session or per-agent mutable state in process-global singletons or the root `Scope` when it belongs to a `Session Scope`, `AgentContext Scope`, or `Turn Scope`. Read-only observer extensions MUST use `EventBus::subscribe_observer` so they never backpressure `Reliable` producers (`DIR-INV-02`).
- **`EXT-INV-06` (Isolated Unit Testing)**: Every child extension MUST follow `CTR-INV-07` — testing against mock `Scope` / trait services with zero sibling extension crates, zero `std::env::set_var` races, ephemeral loopback ports (`127.0.0.1:0`), and isolated temporary directories.

## Exclusions (`MUST NOT`)

- **`EXT-EXC-01`**: Child extensions MUST NOT place `spec.md` inside `src/`, `tests/`, or any internal subdirectory.
- **`EXT-EXC-02`**: Child extensions MUST NOT depend on sibling `extensions/*`, `presets/*`, `user_extensions/*`, or `build_support/`.
- **`EXT-EXC-03`**: Child extensions MUST NOT introduce native OpenSSL dependencies (`CTR-INV-06`), dynamic library loading (`DIR-EXC-03`), or plaintext secret logging.
- **`EXT-EXC-04`**: Child extensions MUST NOT assume a single global session or assume `frontend_cli` is present.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `EXT-DEC-01` | 8 orthogonal official extension crates (`agent_runtime`, `session_store`, `llm_providers`, `tool_runtime`, `config_loader`, `frontend_cli`, `frontend_daemon`, `observability`) | Legacy 3-crate layout (`cli_interface`, `dialog_llm`, `tool_executor`); single monolithic `extensions` crate | Eliminates hidden coupling between agent orchestration, wire protocols, storage, config hot reload, and UI frontends while letting presets link only what they need. |
| `EXT-DEC-02` | Require `[package.metadata.rcode]` + `create_extension()` factory on every official extension crate | Hardcoded registration lists in presets; `Default`-only constructors | Uniformly supports `rcode-build` compile-time auto-discovery and runtime config loading via `ConfigStore`. |
