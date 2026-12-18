# Minimal Preset Specification (`rcode-minimal`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `PMIN`

## Purpose

Bare-bones standalone binary template (`presets/minimal/`) depending on `rcode-core`, the shared `rcode-checkpoint-support` backend, and `rcode-build`, with zero auto-discovered extensions. Serves as the minimal starting point for custom static binaries and verifies zero-discovered-extension safety together with the mandatory checkpoint composition (`BLD-INV-03`, `PRE-INV-01..05`).

## Responsibilities

- Provide a minimal, compilable standalone Cargo binary invoking `rcode_build::generate_registry()` in `build.rs` and running `Engine::run_lifecycle()` in `src/main.rs`.
- Register exactly one `CheckpointSupport` extension, which installs the single checkpoint backend, with the `minimal` namespace; declare `CheckpointParticipation::Stateless` root participation; configure the 30,000ms dedicated checkpoint preparation timeout, and configure the separate 5,000ms ordinary run-task drain timeout (`CORE-API-02`, `CORE-API-09`, `PMIN-API-02`).
- Demonstrate cooperative `SIGTERM`/`SIGINT` (`HOOK_SIGNAL_INTERRUPT`) wiring and clean exit with zero auto-discovered extensions, while still committing a checkpoint on graceful or natural clean shutdown and restoring the newest complete checkpoint before `run` (`CORE-INV-09`).
- Act as a clean template users can copy to compose arbitrary subsets of official and user extensions with zero modifications to upstream repository files (`DIR-INV-04`).

## Public Contract

### `PMIN-API-01`: Composed Dependencies & Features

- **Core**: `rcode-core`
- **Explicit extension dependency**: `rcode-checkpoint-support` (exclude this exact package from generation via `BuildOptions::excluded_packages`, `BLD-API-02`).
- **Build Dependency**: `rcode-build`
- **Default Auto-Discovered Extensions**: None (0 extensions)
- **Checkpoint Namespace**: `minimal`
- **Cargo Features**: `default = []`.

### `PMIN-API-02`: Entry/Exit Behavior

- Builds an empty `ExtensionRegistry` via `include!(concat!(env!("OUT_DIR"), "/generated_registry.rs"))` with zero compiler warnings (`BLD-INV-03`).
- Builds the engine with `.with_root_checkpoint_participation(CheckpointParticipation::Stateless)` (mandatory; omitting it fails `build()`), `.with_checkpoint_preparation_timeout(Duration::from_secs(30))`, `.with_shutdown_timeout(Duration::from_secs(5))`, and an explicit `.register(CheckpointSupport::new(...)?)?` whose namespace is `minimal`, before calling `.build()?` (`CORE-API-02`, `CORE-API-09`, `CORE-API-10`, `CSP-API-01`).
- Runs `Engine::run_lifecycle()` (`init` → `run` → guaranteed `shutdown`) and exits with status `0` only after a clean lifecycle.
- `SIGTERM` and an unhandled idle `SIGINT` request graceful shutdown intent via `request_shutdown`; they do not cancel in-flight work directly. Forced root work cancellation is a distinct path and skips checkpoint creation (`CORE-API-03`, `CTR-INV-01`).
- `Engine::init` performs the mandatory backend check, loads and validates the newest complete generation, and applies the empty-participant all-stateless restore after `post_init` and before `Initialized`; `run` starts only on success (`CORE-API-02`, `CORE-INV-09`). A missing backend (`CoreError::ServiceMissing`), namespace-lock conflict, or corrupt/incompatible newest generation is a startup failure and MUST NOT be followed by `run`. Restore uses the current effective configuration and never applies a checkpointed configuration document (`CSP-INV-07`, `CSP-API-06`).
- A graceful or natural clean shutdown prepares one empty-participant generation within the 30,000ms checkpoint preparation window and, if the final pre-commit deadline check passes, commits it. A fatal run error/panic or forced work cancellation skips checkpoint creation. A preparation failure or timeout publishes nothing and leaves the previous generation authoritative, then work is force-cancelled and remaining run tasks drain under the separate 5,000ms timeout before reverse shutdown; once the atomic commit starts it is non-cancellable and awaited to its real result even beyond 30,000ms (`CSP-INV-04`, `CSP-INV-08`).

## What It MUST NOT Do

- **`PMIN-EXC-01`**: MUST NOT depend on `rcode-protocol`, or any `extensions/*` crate except `rcode-checkpoint-support`. It MUST NOT implement checkpoint storage/locking/publication or register any checkpoint backend other than the single shared `CheckpointSupport`.
- **`PMIN-EXC-02`**: MUST NOT belong to root `[workspace] members` (`PRE-EXC-01`).
- **`PMIN-EXC-03`**: MUST NOT rely on dynamic loading or external runtimes (`DIR-EXC-03`).

## Dependencies & Configuration

- **Dependencies**: `rcode-core`, `rcode-checkpoint-support`, `tokio` (`rt-multi-thread`, `macros`, `signal`); `[build-dependencies]` `rcode-build`.
- **Configuration**: `rcode-config-loader` is absent, so no TOML file or environment layer is read. The `"checkpoint"` section therefore uses the built-in defaults from `CSP-API-02`: `directory` omitted (default `~/.rcode/local/checkpoints`, namespace root `~/.rcode/local/checkpoints/minimal`) and `retention = 3`. `checkpoint.directory` is restart-required and `retention` applies to the next commit; the namespace is supplied by the explicit `CheckpointSupport` registration; a `checkpoint.namespace` key is not part of the schema and is ignored (minimal reads no TOML, so this is documentation-only). Adding `rcode-config-loader` and any extensions in `Cargo.toml` activates config loading for all sections, including `checkpoint`.
- **Status**: The checkpoint backend component's own status is owned by `extensions/checkpoint_support/spec.md`; this preset specification defines composition only and does not approve that component.

## Acceptance / Verification

- **`PMIN-ACC-01`**: `cargo build --release` inside `presets/minimal/` compiles with zero warnings, links zero auto-discovered extension crates, and links/registers exactly one `rcode-checkpoint-support` backend (`BLD-INV-03`).
- **`PMIN-ACC-02`**: Executing the built binary runs `init` → `run` → `shutdown` cleanly and exits with code `0`. A fresh namespace starts successfully; a graceful or natural clean exit commits one empty-participant generation; a second start validates and restores the newest generation before `run`, including when the participant set is empty.
- **`PMIN-ACC-03`**: The bootstrap passes exactly 30,000ms to `with_checkpoint_preparation_timeout` and exactly 5,000ms to `with_shutdown_timeout`, with independent semantics. A missing backend, omitted root participation, corrupt/incompatible newest generation, or namespace-lock conflict fails before `run` (build or startup); an expired preparation publishes nothing, leaves the previous generation authoritative, and applies the 5,000ms post-cancel run-task drain; a started atomic commit is awaited to its real result and never partially published (`CORE-API-02`, `CORE-INV-09`, `CSP-ACC-04`, `CSP-ACC-06`).

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `PMIN-DEC-01` | Zero-auto-discovered-extension standalone template using the configurable generator and the same `include!` pattern as full presets, plus one explicitly registered `CheckpointSupport` extension | Hardcoded empty `EngineBuilder::new()` without `rcode-build`; auto-discovering the checkpoint backend | Proves `rcode-build` handles 0 discovered extensions cleanly, keeps the generated registry empty, and lets users drop any extension into `Cargo.toml` immediately. |
| `PMIN-DEC-02` | Explicit `CheckpointSupport::new` registration with the `minimal` namespace, `CheckpointParticipation::Stateless` root participation, 30,000ms checkpoint preparation, and 5,000ms ordinary run-task drain | Remain core-only with no backend; auto-install an in-memory backend as a silent default; reuse the 30,000ms shutdown timeout for preparation | A missing backend is a startup error, the all-stateless checkpoint still validates newest generations, and preparation vs. ordinary drain keep independent failure semantics (`CORE-API-02`, `CORE-API-09`, `CSP-DEC-02`, `CSP-DEC-10`). |
