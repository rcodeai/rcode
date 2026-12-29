# Minimal Preset Specification (`rcode-minimal`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `PMIN`

## Purpose

Bare-bones standalone binary template (`presets/minimal/`) depending only on `rcode-core` and `rcode-build`, with zero auto-discovered extensions. Serves as the lean starting point for custom static binaries and verifies zero-discovered-extension safety (`BLD-INV-03`, `PRE-INV-01..05`).

## Responsibilities

- Provide a minimal, compilable standalone Cargo binary invoking `rcode_build::generate_registry()` in `build.rs` and running `Engine::run_lifecycle()` in `src/main.rs`.
- Run the core graceful drain lifecycle with a 30,000ms dedicated `with_drain_timeout` and a separate 5,000ms ordinary run-task `with_shutdown_timeout` (`CORE-API-02`, `CORE-API-09`, `PMIN-API-02`). Compose no extensions, no storage backend, and no `DataStore`.
- Demonstrate cooperative `SIGTERM`/`SIGINT` (`HOOK_SIGNAL_INTERRUPT`) wiring and clean exit with zero auto-discovered extensions (`CORE-API-08`, `CORE-API-03`).
- Act as a clean template users can copy to compose arbitrary subsets of official and user extensions with zero modifications to upstream repository files (`DIR-INV-04`).

## Public Contract

### `PMIN-API-01`: Composed Dependencies & Features

- **Core**: `rcode-core`
- **Build Dependency**: `rcode-build`
- **Default Auto-Discovered Extensions**: None (0 extensions)
- **Explicit Extension Dependencies**: None
- **Cargo Features**: `default = []`.

### `PMIN-API-02`: Entry/Exit Behavior

- Builds an empty `ExtensionRegistry` via `include!(concat!(env!("OUT_DIR"), "/generated_registry.rs"))` from `generate_registry()` with zero compiler warnings (`BLD-INV-03`).
- Builds the engine with `.with_drain_timeout(Duration::from_secs(30))` and `.with_shutdown_timeout(Duration::from_secs(5))` before calling `.build()?` (`CORE-API-02`, `CORE-API-09`).
- Runs `Engine::run_lifecycle()` (`init` → `run` → guaranteed `shutdown`) and exits with status `0` only after a clean lifecycle.
- `SIGTERM` and an unhandled idle `SIGINT` request graceful shutdown intent via `request_shutdown`; they do not cancel in-flight work directly. Forced root work cancellation is a distinct path and skips graceful drain (`CORE-API-03`, `CTR-INV-01`).
- `Engine::init` validates and initializes the empty extension set and enters `Initialized` after `post_init`; there is no global lifecycle load or restore. `run` starts only after successful initialization (`CORE-API-02`, `CORE-API-09`).
- A graceful or natural clean shutdown runs the core `quiesce` phases once (`StopIngress` → `DrainProducers` → `DrainObservers`, all no-ops with zero extensions) within the 30,000ms drain timeout, then force-cancels the root work token, drains remaining run tasks under the separate 5,000ms shutdown timeout, and runs reverse-topological `shutdown`. A fatal run error/panic or forced work cancellation skips graceful drain. If drain expires, remaining phases are skipped, the run-phase error is `CoreError::Timeout { operation: "graceful drain" }`, and the 5,000ms post-cancel run-task drain still applies; no global lifecycle state is captured, committed, or restored (`CORE-API-09`).

## What It MUST NOT Do

- **`PMIN-EXC-01`**: MUST NOT depend on `rcode-protocol` or any `extensions/*` crate, including storage or `DataStore` extensions. It MUST NOT implement shared/local data storage, session storage, directory management, or global lifecycle capture/restore infrastructure.
- **`PMIN-EXC-02`**: MUST NOT belong to root `[workspace] members` (`PRE-EXC-01`).
- **`PMIN-EXC-03`**: MUST NOT rely on dynamic loading or external runtimes (`DIR-EXC-03`).

## Dependencies & Configuration

- **Dependencies**: `rcode-core`, `tokio` (`rt-multi-thread`, `macros`, `signal`); `[build-dependencies]` `rcode-build`.
- **Configuration**: `rcode-config-loader` is absent, so no TOML file or environment layer is read and no extension configuration section exists. `minimal` composes no `data_store` or `session_store` configuration; adding extensions and `rcode-config-loader` in `Cargo.toml` activates their normal config loading.
- **Status**: No composed extension component owns runtime status; this preset specification defines composition only.

## Acceptance / Verification

- **`PMIN-ACC-01`**: `cargo build --release` inside `presets/minimal/` compiles with zero warnings and links zero auto-discovered extension crates (`BLD-INV-03`).
- **`PMIN-ACC-02`**: Executing the built binary runs `init` → `run` → `shutdown` cleanly and exits with code `0`; a graceful or natural clean exit runs the no-op `quiesce` phases and exits after reverse shutdown without creating or reading global lifecycle state.
- **`PMIN-ACC-03`**: The bootstrap passes exactly 30,000ms to `with_drain_timeout` and exactly 5,000ms to `with_shutdown_timeout`, with independent semantics. There is no global lifecycle backend requirement and no startup restore. A drain timeout or `quiesce` error skips remaining drain and applies the 5,000ms post-cancel run-task drain; forced cancellation or fatal run error skips graceful drain (`CORE-API-02`, `CORE-API-09`).

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `PMIN-DEC-01` | Zero-auto-discovered-extension standalone template using the configurable generator and the same `include!` pattern as full presets, with no explicit extension registration | Hardcoded empty `EngineBuilder::new()` without `rcode-build`; adding a mandatory storage extension | Proves `rcode-build` handles 0 discovered extensions cleanly, keeps the generated registry empty, and lets users drop any extension into `Cargo.toml` immediately. |
| `PMIN-DEC-02` | Core-only composition with 30,000ms graceful drain and 5,000ms ordinary run-task drain; no storage, `DataStore`, or global lifecycle backend | Give `minimal` a mandatory data-store or global lifecycle backend; reuse one timeout for drain and post-cancel task drain | Keeps the template minimal while preserving independent graceful-drain and destructive-cancellation failure semantics (`CORE-API-02`, `CORE-API-09`). |
