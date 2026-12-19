# User Extensions Directory Specification

- **Status**: `Approved`
- **Tier**: `Container`
- **ID Prefix**: `UEXT`

## Purpose

Reserved directory for third-party and user-authored custom extensions (`user_extensions/`). User crates here (as well as external crates hosted outside this repository or on crates.io) implement `rcode_core::Extension` (`CORE-API-01`) and integrate at compile time via `rcode-build` metadata discovery with **zero modifications** to `core/`, `contracts/protocol/`, or official `extensions/*` (`DIR-INV-04`, `DIR-EXC-01`, `ARCH-INV-04`).

Checkpoint ownership is split: a user extension is the sole owner of any checkpointed application state it declares, while the composition owns the single checkpoint backend and restore ordering. A user extension declares `CheckpointParticipation::Stateless` or supplies a core-owned `CheckpointParticipant`; it owns that participant's schema version, payload contents, redaction, compatibility checks, and fail-closed restore behavior (`CORE-API-01`, `CORE-API-09`, `CORE-API-10`, `ARCH-INV-02`, `ARCH-INV-04`).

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

Running `cargo build --release` triggers `rcode-build` to discover `[package.metadata.rcode]` and statically link the extension into the binary with zero edits to upstream Rust source files (`DIR-INV-03`, `DIR-INV-04`). Checkpoint backend registration is not part of extension discovery: the preset or standalone composition explicitly registers exactly one backend, and a `user_extensions/*` crate never selects or supplies it (`CORE-API-02`, `CORE-API-10`).

## Child Entry Requirements

- **`UEXT-INV-01` (Crate Root Layout)**: Each user extension in this repository MUST reside at `user_extensions/<name>/` and contain `Cargo.toml`, `spec.md`, `tasks.md`, `README.md`, and `src/lib.rs` at the crate root.
- **`UEXT-INV-02` (Extension Trait, Metadata & State Ownership)**: Each runnable user extension crate MUST implement `rcode_core::Extension` (`CORE-API-01`) with a unique `name()` (a `Participant` additionally requires a path-safe name: `[A-Za-z0-9._-]+`, never `.`/`..` or `ROOT_PARTICIPANT_ID`), declare `[package.metadata.rcode]` in `Cargo.toml`, and export its static factory function (`BLD-API-01`). It MUST also implement the required `checkpoint_participation()` method explicitly (`CORE-API-09`): `CheckpointParticipation::Stateless` when it owns no checkpointed runtime state, or `CheckpointParticipation::Participant(Arc<dyn CheckpointParticipant>)` when it does. There is no implicit default; omitting the declaration is rejected at compile time, and no composition may infer statelessness. A participant owns exactly its extension-name participant ID (never the core-reserved `ROOT_PARTICIPANT_ID`), its schema version, capture payload, two-phase prepare/apply restore, and MUST fail closed on unsupported schema versions, incompatible current configuration, or external state that drifted from the accepted baseline as observed at its `prepare_restore` preflight; that external check is point-in-time, so later changes are not revalidated and are never overwritten by restore. Independently of participation, an extension that owns producers, timers, watchers, observer buffers, or internal admission MUST implement `quiesce()` in the three core phases before capture (`CORE-API-09`): `StopIngress` promptly seals only external sources, `DrainProducers` keeps trusted internal admission open while it drains and joins every producer and publication future it owns, and `DrainObservers` first seals its own internal admission/final queue fence (without discarding already-queued work or events) and then drains its observers. Publisher ordering uses the existing `depends_on()`/`after()` edges so reverse-topological drain runs the producer first; ordering and joining are trusted and not kernel-enforced, so a late publication can be lost even though `publish` returned `Ok`, a non-compliant publication racing a receiver's seal-to-fence window may be routed/captured or lost (`publish` may still return `Ok`) while publications after the fence completes and the read loop is frozen are not routed, and zero-subscriber publication still returns `Ok(event_id)`. A user extension MUST NOT rely on a root `quiesce` hook (none exists): every publisher it needs MUST be owned, drained, and joined by the extension itself, and a composition-owned root publisher MUST be stopped/joined before `request_shutdown()` or encapsulated in an ordered registered extension. Capture and `prepare_restore` perform no live/external mutation; `apply_restore` installs in-memory state only and performs no durable external I/O. Payloads are opaque, already-redacted bytes; a participant MAY embed complete serialized state (including file-backed session history) rather than only external references. If it references external data, it MUST verify that data under its owner's lease during `prepare_restore` and fail closed on drift observed at that point-in-time check, never truncating, repairing, or overwriting newer data (`CORE-API-09`, `CTR-INV-08`). Restore-time I/O is participant-owned and MUST be bounded using the current configuration; core imposes no restore deadline. It MUST NOT checkpoint raw configuration documents, credentials, environment values, or frontend CLI history, and MUST NOT rely on the backend to redact its payload (`CTR-INV-06`). Pure contract crates (`*-contract`, `CTR-API-04`) omit `[package.metadata.rcode]` and export only zero-I/O DTOs, traits, and namespaced `StateKey`/`HookKey`/`EventTopic` constants.
- **`UEXT-INV-03` (Zero-Interference Interaction & Feature Contracts)**: User extensions MAY depend on `rcode-core`, `rcode-protocol`, and any thin zero-I/O `*-contract` crate (`CTR-API-04`) — enabling both integration with official extension points (`ToolRegistry`, `ProviderRegistry`, `SessionStore`, core hooks/events) AND collaboration between multiple user extensions (e.g., User Feature A publishing `my_feat-contract` and User Hook B hooking into it) with zero modifications to `core/`, `contracts/protocol/`, `contracts.spec.md`, or official `extensions/*` (`DIR-INV-04`).
  - Plugin providers MUST declare their exclusive, globally unique provider IDs in the single root `ProviderRegistry` (`PROTO-API-05`) during `init`, before it freezes. Duplicate declarations MUST be rejected even when an existing provider is disabled, and no new plugin ID may be declared after freeze. Child scopes MUST NOT shadow provider IDs.
  - Provider-owning extensions MUST use only the ID-specific owner handle returned for a declaration to enable, update, or disable that provider. Disabling or logging out hides it from `get` and `list` but never releases its reservation; that reservation blocks configured aliases and any later claim of the same ID. In-flight requests MAY finish after disable, but each new native continuation dispatch MUST recheck enabled state and abort if the provider is disabled. Config-owned provider IDs remain hot-reloadable outside the fixed plugin set.
  - User extensions that own admitted operations or publish their lifecycle/state events MUST follow `CTR-EVT-03` and `PROTO-API-12`. If implementing `SharedCommand`, they MUST classify each invocation through Protocol's per-invocation `SharedCommand::kind` (`CommandKind::{Query, Action}`), never a command-name whitelist. Queries, previews, and confirmation prompts do not cause activities. For an admitted action, only the designated outer owner consumes the completion permit and makes exactly one completion attempt; delegates use nested context unless operation ownership is transferred. `CommandOutput` and returned results/errors are not evidence that an activity or lifecycle event occurred. This applies equally to third-party handlers.
- **`UEXT-INV-04` (Scoped & Hot-Reload Safe)**: User extensions participating in configuration read their own config namespace from `Scope::config()` and register a `config.validate` hook; user hooks MUST respect `HookOutcome` (`Continue` vs. `ShortCircuit`) and MUST NOT corrupt sibling state (`DIR-INV-02`). Read-only observer extensions MUST use `EventBus::subscribe_observer` when watching `Reliable` topics.
  - All user extensions may stage `OverrideOp` batches during async `prepare_sources` on startup and full reload, and retain `ConfigOverrides` for runtime `set`, `remove`, `clear` and `apply_batch` (`CQC-API-04`). They do not depend on Loader. They may read exact raw lower values via `LowerConfig` from first preparation through runtime (`CQC-API-04`).
- **`UEXT-INV-05` (Component Spec)**: The crate-root `spec.md` MUST follow the `AGENTS.md` Component template and document purpose, hooks/events/services used (or exported via a `*-contract` crate), config namespace, checkpoint participation (`Stateless` or the participant's schema version, payload contents and redaction, quiesce fences including the `DrainObservers` internal seal and producer/publication join ordering, root-owned-publisher strategy, restore compatibility and fail-closed behavior, restore-time I/O bounds, and any external-state verification), and acceptance criteria.
- **`UEXT-INV-06` (Isolated Unit Testing)**: User extensions MUST follow `CTR-INV-07` when verifying their `ACC` criteria, using `Scope::new_root` for pure unit tests or `EngineBuilder` with mock services, and avoiding global env/port/cwd mutation. Any test that exercises `Engine::init` MUST explicitly register one in-memory test backend—`Arc::new(rcode_core::InMemoryCheckpointBackend::new())` or another in-memory test double—as the single `dyn CheckpointBackend` root service and explicitly declare root checkpoint participation via `EngineBuilder::with_root_checkpoint_participation(...)`; no backend is ever auto-installed. Such tests MUST NOT use the production `rcode-checkpoint-support` backend, a real home directory, or a shared global checkpoint path. The one exception is the deliberate missing-backend test, which omits the backend and asserts the `CoreError::ServiceMissing` startup error. Stateful participant tests MUST cover quiesce-to-capture ordering, capture → stage → new-engine restore, schema/participant-set mismatch, and corrupt-newest fail-closed; stateless tests MUST assert the `Stateless` declaration and that the extension contributes no participant snapshot. For any extension that owns producers or publishers, tests MUST also cover the trusted drain boundary: a delayed pre-admitted publication completing during `DrainProducers` is delivered and captured; `DrainProducers` returns only after the extension's own producer and publication futures complete; internal admission stays open through producer drain and is refused after the extension's own `DrainObservers` seal; and a root-owned publisher is either stopped/joined before `request_shutdown()` or encapsulated in an ordered registered extension, never assumed to be drained by the kernel. Tests MUST NOT require a deterministic routed/lost outcome for a non-compliant publication racing a receiver's seal-to-fence window; determinism covers compliant, already-admitted work, pre-seal queued events, and the post-fence no-routing rule only. `InMemoryCheckpointBackend::latest_generation()` MAY be used for generation assertions (`CORE-API-10`).

## Exclusions (`MUST NOT`)

- **`UEXT-EXC-01`**: `spec.md` MUST NOT be placed inside `src/` or any internal subdirectory.
- **`UEXT-EXC-02`**: User extensions MUST NOT require modifying `core/`, `contracts/protocol/`, or `extensions/*` source code (`DIR-EXC-01`).
- **`UEXT-EXC-03`**: User extensions MUST NOT depend on `presets/*`, `build_support/`, official extension internal modules, `rcode-checkpoint-support`, or other shared runtime components; they depend on rcode components only through `rcode-core`, `rcode-protocol`, and thin `*-contract` crates (`ARCH-INV-02`, `ARCH-INV-04`). They MUST NOT register, replace, or implicitly provide the root `dyn CheckpointBackend` service; the composition owns exactly one backend, and a custom backend belongs to a shared component or composition crate. User extensions MUST NOT use dynamic library loading (`DIR-EXC-03`).

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `UEXT-DEC-01` | Crate-root `spec.md` + `[package.metadata.rcode]` metadata discovery via `rcode-build` | Directory scanning inside `rcode-core`; proc-macro `#[register_extension]` | Works identically for local `user_extensions/*` crates and external crates.io packages without requiring edits to core or official extensions. |
| `UEXT-DEC-02` | Split checkpoint ownership: the user extension owns its participant state/schema/redaction/restore semantics, while the composition owns the single backend and restore ordering; user extensions never link `rcode-checkpoint-support` | Let user extensions link the file backend or auto-register a backend; infer statelessness when the declaration is omitted | Keeps state ownership with the extension that understands it, prevents duplicate/competing backends and shared-path races, and lets isolated tests use the core-owned in-memory backend (`CORE-API-01`, `CORE-API-09`, `CORE-API-10`, `ARCH-INV-02`, `ARCH-INV-04`). |
