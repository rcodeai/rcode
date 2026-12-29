# User Extensions Directory Specification

- **Status**: `Approved`
- **Tier**: `Container`
- **ID Prefix**: `UEXT`

## Purpose

Reserved directory for third-party and user-authored custom extensions (`user_extensions/`). User crates here (as well as external crates hosted outside this repository or on crates.io) implement `rcode_core::Extension` (`CORE-API-01`) and integrate at compile time via `rcode-build` metadata discovery with **zero modifications** to `core/`, `contracts/protocol/`, or official `extensions/*` (`DIR-INV-04`, `DIR-EXC-01`, `ARCH-INV-04`).

A user extension owns its persistence and graceful-drain duties: it may use the composed root `DataStore` service (`PROTO-API-15`) for shared/local global data and extension directories or the session's `SessionStore` lease (`PROTO-API-06`) for session-scoped data, without depending on implementation crates or adding global lifecycle capture/restore state.

## Structure & Naming Conventions

Each user extension is a standalone Rust library crate:

```text
user_extensions/
├── spec.md                   # This container specification
├── my-guard-hook/
│   ├── Cargo.toml            # Declares [package.metadata.rcode]
│   ├── Cargo.lock
│   ├── spec.md               # MUST be at crate root, NEVER in src/
│   ├── tasks.md
│   ├── README.md
│   └── src/
│       └── lib.rs            # Exports `pub fn create_extension() -> CoreResult<Arc<dyn Extension>>`
└── my-custom-provider/
    ├── Cargo.toml
    ├── Cargo.lock
    ├── spec.md
    ├── tasks.md
    ├── README.md
    └── src/
        └── lib.rs
```

### Zero-Modification Integration

Users integrate custom code (hooks, tools, LLM providers, frontends, observers, or brand-new feature domains with their own `*-contract` crates) solely by adding their crate as a dependency in a preset's `Cargo.toml` — or by creating a new standalone preset crate without touching any upstream preset file (`DIR-INV-04`, `CTR-API-04`):

```toml
# In user_extensions/my-guard-hook/Cargo.toml
[package.metadata.rcode]
entry = "create_extension"
```

```toml
# In presets/<name>/Cargo.toml (or a user's standalone binary Cargo.toml)
[dependencies]
my-guard-hook = { path = "../../user_extensions/my-guard-hook" }
```

Running `cargo build --release` triggers `rcode-build` to discover `[package.metadata.rcode]` and statically link the extension into the binary with zero edits to upstream Rust source files (`DIR-INV-03`, `DIR-INV-04`).

From the repository root, `cargo rcode-preset` also supports local composition (`BLD-API-03`). Inclusion makes a crate a direct dependency; it does not authorize replacing a shared service owned by the composition, such as the root `DataStore` (`PROTO-API-15`) or `SessionStore` (`PROTO-API-06`) (`CTR-INV-11`). A user extension accesses those capabilities through root `Services` and Protocol contracts, never by importing the official implementation crate.

## Child Entry Requirements

- **`UEXT-INV-01` (Crate Root Layout)**: Each `user_extensions/<name>/` contains `Cargo.toml`, `Cargo.lock`, `spec.md`, `tasks.md`, `README.md` and `src/lib.rs`. Use kebab-case for the immediate extension directory name (for example, `my-guard-hook`). This convention does not change Rust identifiers, runtime names or configuration namespaces. Follow `CTR-INV-05` for standalone workspace membership and dependency resolution. A consuming preset resolves its own direct path dependencies under its own lockfile.
- **`UEXT-INV-02` (Extension Trait, Metadata & State Ownership)**: Apply `CTR-INV-11` registration, state ownership, and graceful-drain rules. Runnable crates provide discovery metadata and a static factory (`BLD-API-01`).
- **`UEXT-INV-03` (Zero-Interference Interaction & Feature Contracts)**: Follow `CTR-INV-11` isolation, provider ownership and operation rules. Independent user features may collaborate through namespaced `CTR-API-04` contracts without changing upstream code.
- **`UEXT-INV-04` (Scoped & Hot-Reload Safe)**: Apply `CTR-INV-11` scope, observer, configuration and override rules, including `CQC-API-04`.
- **`UEXT-INV-05` (Component Spec)**: The crate-root `spec.md` MUST follow the `AGENTS.md` Component template and document purpose, hooks/events/services used (or exported via a `*-contract` crate), config namespace, owned persistence and data lifecycle (shared `DataStore` namespaces or extension directories, session `SessionStore` usage, explicit owned paths, or none; durability and no-global-lifecycle-restore behavior), `quiesce` fences including `StopIngress`, `DrainProducers`, and the `DrainObservers` internal seal and producer/publication join ordering, owner-local finalization, root-owned-publisher strategy, and acceptance criteria.
- **`UEXT-INV-06` (Isolated Unit Testing)**: Apply the isolated testing requirements of `CTR-INV-07` and `CTR-INV-11`.

## Exclusions (`MUST NOT`)

- **`UEXT-EXC-01`**: `spec.md` MUST NOT be placed inside `src/` or any internal subdirectory.
- **`UEXT-EXC-02`**: User extensions MUST NOT require modifying `core/`, `contracts/protocol/`, or `extensions/*` source code (`DIR-EXC-01`).
- **`UEXT-EXC-03`**: Follow `CTR-INV-11` and `ARCH-INV-02`. User extensions MUST NOT import sibling implementations such as `rcode-data-store` or `rcode-session-store`, register or replace composition-owned shared services, or depend on a global lifecycle capture/restore backend.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `UEXT-DEC-01` | Crate-root `spec.md` + `[package.metadata.rcode]` metadata discovery via `rcode-build` | Directory scanning inside `rcode-core`; proc-macro `#[register_extension]` | Works identically for local `user_extensions/*` crates and external crates.io packages without requiring edits to core or official extensions. |
| `UEXT-DEC-02` | Separate extension-owned data and drain duties from composition-owned shared services (`DataStore`, `SessionStore`; `PROTO-API-15`, `PROTO-API-06`, `CTR-INV-11`) | Global lifecycle participation; implicit shared-service registration; restricting storage implementations by directory | Keeps small-data and directory ownership centralized in explicit services and per-extension lifecycle without limiting user extensions to particular storage implementations. |
