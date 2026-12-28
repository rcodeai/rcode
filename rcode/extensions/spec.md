# Extensions Directory Specification

- **Status**: `Approved`
- **Tier**: `Container`
- **ID Prefix**: `EXT`

## Purpose

Defines the container rules for official first-party extensions under `extensions/`. Official extensions are decomposed into independent crates implementing all domain, storage, provider, tooling, configuration, frontend, and observability capabilities outside `rcode-core` (`DIR-INV-01`, `DIR-INV-02`, `ARCH-INV-01`).

Checkpoint participation is part of the mandatory `rcode_core::Extension` contract for every child extension (`EXT-INV-07`, `CORE-API-09`): each one explicitly declares `Stateless` or supplies its `CheckpointParticipant`, contributes `quiesce` fences for every ingress, producer, internal-admission, or observer role it owns, and joins its own producer/publication futures before its `DrainProducers` returns.

## Structure & Naming Conventions

```text
extensions/
├── spec.md                   # This container specification
├── checkpoint_support/       # Package: rcode-checkpoint-support
├── provider_command/         # Package: rcode-provider-command
├── config_command/           # Package: rcode-config-command
├── vault/                    # Package: rcode-vault
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   └── src/lib.rs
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
├── llm_balancer/             # Package: rcode-llm-balancer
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
- **`EXT-INV-02` (Extension Trait & Static Discovery Metadata)**: Follow `CTR-INV-11` registration and `BLD-API-01` metadata requirements.
- **`EXT-INV-03` (Decoupled Communication & Zero Mutual Interference)**: Follow `CTR-INV-11` isolation, provider ownership and operation rules.
- **`EXT-INV-04` (Layered Contract Ownership & Hot-Reload Participation)**: Use `CTR-API-04` for independent feature contracts and `CTR-INV-11` for configuration and overrides.
- **`EXT-INV-05` (Multi-Session & Scope Safety)**: Follow `CTR-INV-11` scope and observer rules.
- **`EXT-INV-06` (Isolated Unit Testing)**: Apply the isolated testing requirements of `CTR-INV-07` and `CTR-INV-11`.
- **`EXT-INV-07` (Checkpoint Participation, State Ownership & Graceful Quiescence)**: Apply `CTR-INV-08` and `CTR-INV-11` for participation, payload redaction, backend selection and quiescence.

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
| `EXT-DEC-03` | Declare `Stateless` for configuration/provider/policy-derived runtime resources and for live OS/RPC connection state, and restore only state that cannot be rebuilt from current configuration, external durable stores, or startup wiring; quiesce seals ingress before core captures anything | Checkpointing derived registries, policies, watchers, listeners, token buckets, timers, or in-flight work; conditional participation; relying on an implicit `Stateless` default | Keeps generations minimal and free of configuration values and application-managed credentials while preserving user-authored content verbatim, makes current configuration authoritative after restart, and prevents a stale or partially drained resource from being restored over newer external state. |
