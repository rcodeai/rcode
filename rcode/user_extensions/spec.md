# User Extensions Directory Specification

- **Status**: `Approved`
- **Tier**: `Container`
- **ID Prefix**: `UEXT`

## Purpose

Reserved directory for third-party and user-authored custom extensions (`user_extensions/`). User crates here (as well as external crates hosted outside this repository or on crates.io) implement `rcode_core::Extension` (`CORE-API-01`) and integrate at compile time via `rcode-build` metadata discovery with **zero modifications** to `core/`, `contracts/protocol/`, or official `extensions/*` (`DIR-INV-04`, `DIR-EXC-01`, `ARCH-INV-04`).

A user extension owns its checkpoint participation and may implement a backend under the same composition-selected provider rules as any other extension (`CTR-INV-08`, `CTR-INV-11`).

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

Users integrate custom code (hooks, tools, LLM providers, frontends, storage backends, observers, or brand-new feature domains with their own `*-contract` crates) solely by adding their crate as a dependency in a preset's `Cargo.toml` — or by creating a new standalone preset crate without touching any upstream preset file (`DIR-INV-04`, `CTR-API-04`):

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

Running `cargo build --release` triggers `rcode-build` to discover `[package.metadata.rcode]` and statically link the extension into the binary with zero edits to upstream Rust source files (`DIR-INV-03`, `DIR-INV-04`). To use an extension as the checkpoint provider, explicitly select it in the composition instead of the default backend (`PRE-INV-02`, `CTR-INV-08`).

From the repository root, `cargo rcode-preset` also supports local composition (`BLD-API-03`). Inclusion makes a crate a direct dependency, not an authorized replacement for the selected checkpoint backend (`CTR-INV-11`).

## Child Entry Requirements

- **`UEXT-INV-01` (Crate Root Layout)**: Each `user_extensions/<name>/` contains `Cargo.toml`, `Cargo.lock`, `spec.md`, `tasks.md`, `README.md` and `src/lib.rs`. Use kebab-case for the immediate extension directory name (for example, `my-guard-hook`). This convention does not change Rust identifiers, runtime names or configuration namespaces. Follow `CTR-INV-05` for standalone workspace membership and dependency resolution. A consuming preset resolves its own direct path dependencies under its own lockfile.
- **`UEXT-INV-02` (Extension Trait, Metadata & State Ownership)**: Apply `CTR-INV-11` registration, participation, payload and quiescence rules. Runnable crates provide discovery metadata and a static factory (`BLD-API-01`).
- **`UEXT-INV-03` (Zero-Interference Interaction & Feature Contracts)**: Follow `CTR-INV-11` isolation, provider ownership and operation rules. Independent user features may collaborate through namespaced `CTR-API-04` contracts without changing upstream code.
- **`UEXT-INV-04` (Scoped & Hot-Reload Safe)**: Apply `CTR-INV-11` scope, observer, configuration and override rules, including `CQC-API-04`.
- **`UEXT-INV-05` (Component Spec)**: The crate-root `spec.md` MUST follow the `AGENTS.md` Component template and document purpose, hooks/events/services used (or exported via a `*-contract` crate), config namespace, checkpoint participation (`Stateless` or the participant's schema version, payload contents and redaction, quiesce fences including the `DrainObservers` internal seal and producer/publication join ordering, root-owned-publisher strategy, restore compatibility and fail-closed behavior, restore-time I/O bounds, and any external-state verification), and acceptance criteria.
- **`UEXT-INV-06` (Isolated Unit Testing)**: Apply the isolated testing requirements of `CTR-INV-07` and `CTR-INV-11`.

## Exclusions (`MUST NOT`)

- **`UEXT-EXC-01`**: `spec.md` MUST NOT be placed inside `src/` or any internal subdirectory.
- **`UEXT-EXC-02`**: User extensions MUST NOT require modifying `core/`, `contracts/protocol/`, or `extensions/*` source code (`DIR-EXC-01`).
- **`UEXT-EXC-03`**: Follow `CTR-INV-11` and `ARCH-INV-02`. Implementing a backend does not permit importing sibling implementations such as `rcode-checkpoint-support` or registering an unselected backend.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `UEXT-DEC-01` | Crate-root `spec.md` + `[package.metadata.rcode]` metadata discovery via `rcode-build` | Directory scanning inside `rcode-core`; proc-macro `#[register_extension]` | Works identically for local `user_extensions/*` crates and external crates.io packages without requiring edits to core or official extensions. |
| `UEXT-DEC-02` | Separate participant ownership from composition-selected backend provision (`CTR-INV-08`, `CTR-INV-11`) | Implicit backend registration; restricting backend implementations by directory | One selected provider prevents competing registrations and shared-path races without limiting who can implement storage. |
