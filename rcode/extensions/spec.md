# Extensions Directory Specification

- **Status**: `Approved`
- **Tier**: `Container`
- **ID Prefix**: `EXT`

## Purpose

Defines the container rules for official first-party extensions under `extensions/`. Official extensions are decomposed into independent crates implementing all domain, storage, provider, tooling, configuration, frontend, and observability capabilities outside `rcode-core` (`DIR-INV-01`, `DIR-INV-02`, `ARCH-INV-01`).

Graceful drain is part of the mandatory `rcode_core::Extension` contract for every child extension (`EXT-INV-07`, `CORE-API-09`): each extension implements `quiesce` for every ingress, producer, internal-admission, or observer role it owns, joins its own producer/publication futures before `DrainProducers` returns, seals remaining internal admission before draining owned observers in `DrainObservers`, and may perform owner-local persistence only in `quiesce` after its ordering obligations. No extension declares global lifecycle participation or provides a global capture/restore backend.

## Structure & Naming Conventions

```text
extensions/
├── spec.md                   # This container specification
├── data_store/               # Package: rcode-data-store (PROTO-API-15)
├── skills/                   # Package: rcode-skills (SKL-API-01..06)
├── provider_command/         # Package: rcode-provider-command
├── config_command/           # Package: rcode-config-command
├── mcp/                      # Package: rcode-mcp (MCP-API-01..06; composed by chatbot/daemon, excluded from minimal)
├── context_management/       # Package: rcode-context-management (CTX-API-01)
├── workspace_trust/          # Package: rcode-workspace-trust (WTR-API-01..02; optional composition)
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
- **`workspace_trust/` child boundary**: `extensions/workspace_trust/` (`rcode-workspace-trust`, `WTR-API-01..02`) implements the read-only `WorkspaceTrustGate` root service and DataStore `Local` persistence defined with `contracts/workspace_trust/` (`WTC-API-01..02`) and Protocol (`PROTO-API-15`, `PROTO-API-08`), following `EXT-INV-02` discovery rules. Hosts MAY omit it without breaking other extensions (`DIR-INV-09`); sibling consumers use only WTC's typed gate contract and treat an absent gate as disabled project trust (`CTR-INV-15`). It MUST NOT import Loader, Skills, MCP, agent runtime or frontend implementation crates (`EXT-EXC-02`), and presets compose it optionally rather than by container requirement.
- **`EXT-INV-05` (Multi-Session & Scope Safety)**: Follow `CTR-INV-11` scope and observer rules.
- **`EXT-INV-06` (Isolated Unit Testing)**: Apply the isolated testing requirements of `CTR-INV-07` and `CTR-INV-11`.
- **`EXT-INV-07` (Graceful Drain & State Ownership)**: Apply `CORE-API-09` and `CTR-INV-02` quiescence/ordering/joining rules and `CTR-INV-11` state ownership. Every extension owns its `quiesce` fences and optional owner-local persistence; shared global small data uses the composed Protocol `DataStore` service (`PROTO-API-15`) when available, and session small data uses `SessionStore` leases (`PROTO-API-06`).

## Exclusions (`MUST NOT`)

- **`EXT-EXC-01`**: Child extensions MUST NOT place `spec.md` inside `src/`, `tests/`, or any internal subdirectory.
- **`EXT-EXC-02`**: Child extensions MUST NOT depend on sibling `extensions/*`, `presets/*`, `user_extensions/*`, or `build_support/`.
- **`EXT-EXC-03`**: Child extensions MUST NOT introduce native OpenSSL dependencies (`CTR-INV-06`), dynamic library loading (`DIR-EXC-03`), or plaintext secret logging.
- **`EXT-EXC-04`**: Child extensions MUST NOT assume a single global session or assume `frontend_cli` is present.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `EXT-DEC-01` | Orthogonal official extension crates (for example, `agent_runtime`, `session_store`, `data_store`, `llm_providers`, `tool_runtime`, `config_loader`, `frontend_cli`, `frontend_daemon`, `observability`) | Legacy 3-crate layout (`cli_interface`, `dialog_llm`, `tool_executor`); single monolithic `extensions` crate | Eliminates hidden coupling between agent orchestration, wire protocols, storage, config hot reload, and UI frontends while letting presets link only what they need. |
| `EXT-DEC-02` | Require `[package.metadata.rcode]` + `create_extension()` factory on every official extension crate | Hardcoded registration lists in presets; `Default`-only constructors | Uniformly supports `rcode-build` compile-time auto-discovery and runtime config loading via `ConfigStore`. |
| `EXT-DEC-03` | Own persistence is written when produced or committed through per-extension storage (`DataStore` global namespaces/paths, `SessionStore` session data, or explicit owned directories); graceful `quiesce` drains ingress, producers, and observers in core order and allows owner-local finalization only after ordering obligations, with no global lifecycle capture or restore | Global lifecycle participation, cross-extension capture/restore generations, or relying on `shutdown` for graceful persistence | Keeps each extension's data lifecycle independent and durable without stale restore over newer external state, while preserving deterministic graceful drain and destructive-cancellation boundaries (`CORE-API-09`, `CTR-INV-02`). |
