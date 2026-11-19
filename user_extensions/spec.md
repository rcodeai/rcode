# User Extensions Directory Specification

- **Status**: `Approved`
- **Tier**: `Container`
- **ID Prefix**: `UEXT`

## Purpose

Reserved directory for third-party and user-authored custom extensions (`user_extensions/`). User crates here (as well as external crates hosted outside this repository or on crates.io) implement `rcode_core::Extension` (`CORE-API-01`) and integrate at compile time via `rcode-build` metadata discovery with **zero modifications** to `core/`, `protocol/`, or official `extensions/*` (`DIR-INV-04`, `DIR-EXC-01`, `ARCH-INV-04`).

## Structure & Naming Conventions

Each user extension is a standalone Rust library crate:

```text
user_extensions/
├── spec.md                   # This container specification
├── my_guard_hook/
│   ├── Cargo.toml            # Declares [package.metadata.rcode]
│   ├── spec.md               # MUST be at crate root, NEVER in src/
│   ├── tasks.md
│   ├── README.md
│   └── src/
│       └── lib.rs            # Exports `pub fn create_extension() -> CoreResult<Arc<dyn Extension>>`
└── my_custom_provider/
    ├── Cargo.toml
    ├── spec.md
    ├── tasks.md
    ├── README.md
    └── src/
        └── lib.rs
```

### Zero-Modification Integration

Users integrate custom code (hooks, tools, LLM providers, frontends, storage backends, observers, or brand-new feature domains with their own `*-contract` crates) solely by adding their crate as a dependency in a preset's `Cargo.toml` — or by creating a new standalone preset crate without touching any upstream preset file (`DIR-INV-04`, `CTR-API-04`):

```toml
# In user_extensions/my_guard_hook/Cargo.toml
[package.metadata.rcode]
entry = "create_extension"
```

```toml
# In presets/<name>/Cargo.toml (or a user's standalone binary Cargo.toml)
[dependencies]
my-guard-hook = { path = "../../user_extensions/my_guard_hook" }
```

Running `cargo build --release` triggers `rcode-build` to discover `[package.metadata.rcode]` and statically link the extension into the binary with zero edits to upstream Rust source files (`DIR-INV-03`, `DIR-INV-04`).

## Child Entry Requirements

- **`UEXT-INV-01` (Crate Root Layout)**: Each user extension in this repository MUST reside at `user_extensions/<name>/` and contain `Cargo.toml`, `spec.md`, `tasks.md`, `README.md`, and `src/lib.rs` at the crate root.
- **`UEXT-INV-02` (Extension Trait & Metadata)**: Each runnable user extension crate MUST implement `rcode_core::Extension` (`CORE-API-01`) with a unique `name()`, declare `[package.metadata.rcode]` in `Cargo.toml`, and export its static factory function (`BLD-API-01`). Pure contract crates (`*-contract`, `CTR-API-04`) omit `[package.metadata.rcode]` and export only zero-I/O DTOs, traits, and namespaced `StateKey`/`HookKey`/`EventTopic` constants.
- **`UEXT-INV-03` (Zero-Interference Interaction & Feature Contracts)**: User extensions MAY depend on `rcode-core`, `rcode-protocol`, and any thin zero-I/O `*-contract` crate (`CTR-API-04`) — enabling both integration with official extension points (`ToolRegistry`, `ProviderRegistry`, `SessionStore`, core hooks/events) AND collaboration between multiple user extensions (e.g., User Feature A publishing `my_feat-contract` and User Hook B hooking into it) with zero modifications to `core/`, `protocol/`, `contracts.spec.md`, or official `extensions/*` (`DIR-INV-04`).
- **`UEXT-INV-04` (Scoped & Hot-Reload Safe)**: User extensions participating in configuration read their own config namespace from `Scope::config()` and register a `config.validate` hook; user hooks MUST respect `HookOutcome` (`Continue` vs. `ShortCircuit`) and MUST NOT corrupt sibling state (`DIR-INV-02`). Read-only observer extensions MUST use `EventBus::subscribe_observer` when watching `Reliable` topics.
- **`UEXT-INV-05` (Component Spec)**: The crate-root `spec.md` MUST follow the `AGENTS.md` Component template and document purpose, hooks/events/services used (or exported via a `*-contract` crate), config namespace, and acceptance criteria.
- **`UEXT-INV-06` (Isolated Unit Testing)**: User extensions MUST follow `CTR-INV-07` when verifying their `ACC` criteria (using `Scope::new_root` or `EngineBuilder` with mock services, avoiding global env/port/cwd mutation).

## Exclusions (`MUST NOT`)

- **`UEXT-EXC-01`**: `spec.md` MUST NOT be placed inside `src/` or any internal subdirectory.
- **`UEXT-EXC-02`**: User extensions MUST NOT require modifying `core/`, `protocol/`, or `extensions/*` source code (`DIR-EXC-01`).
- **`UEXT-EXC-03`**: User extensions MUST NOT depend on `presets/*`, `build_support/`, or official extension internal modules, and MUST NOT use dynamic library loading (`DIR-EXC-03`).

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `UEXT-DEC-01` | Crate-root `spec.md` + `[package.metadata.rcode]` metadata discovery via `rcode-build` | Directory scanning inside `rcode-core`; proc-macro `#[register_extension]` | Works identically for local `user_extensions/*` crates and external crates.io packages without requiring edits to core or official extensions. |
