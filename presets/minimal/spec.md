# Minimal Preset Specification (`rcode-minimal`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `PMIN`

## Purpose

Bare-bones standalone binary template (`presets/minimal/`) depending solely on `rcode-core` and `rcode-build` (zero pre-selected extensions). Serves as the minimal starting point for custom static binaries and verifies zero-extension safety (`BLD-INV-03`, `PRE-INV-01..05`).

## Responsibilities

- Provide a minimal, compilable standalone Cargo binary invoking `rcode_build::generate_registry()` in `build.rs` and running `Engine::run_lifecycle()` in `src/main.rs`.
- Demonstrate cooperative `SIGTERM`/`SIGINT` (`HOOK_SIGNAL_INTERRUPT`) wiring and clean exit with zero extensions registered.
- Act as a clean template users can copy to compose arbitrary subsets of official and user extensions with zero modifications to upstream repository files (`DIR-INV-04`).

## Public Contract

### `PMIN-API-01`: Composed Dependencies & Features

- **Core**: `rcode-core`
- **Build Dependency**: `rcode-build`
- **Default Composed Extensions**: None (0 extensions).
- **Cargo Features**: `default = []`.

### `PMIN-API-02`: Entry/Exit Behavior

- Builds an empty `ExtensionRegistry` via `include!(concat!(env!("OUT_DIR"), "/generated_registry.rs"))` with zero compiler warnings (`BLD-INV-03`).
- Runs `EngineBuilder::new().with_registry(registry)?.build()?.run_lifecycle().await` and exits cleanly with status `0`.

## What It MUST NOT Do

- **`PMIN-EXC-01`**: MUST NOT depend on `rcode-protocol` or any `extensions/*` crate by default.
- **`PMIN-EXC-02`**: MUST NOT belong to root `[workspace] members` (`PRE-EXC-01`).
- **`PMIN-EXC-03`**: MUST NOT rely on dynamic loading or external runtimes (`DIR-EXC-03`).

## Dependencies & Configuration

- **Dependencies**: `rcode-core`, `tokio` (`rt-multi-thread`, `macros`, `signal`); `[build-dependencies]` `rcode-build`.
- **Configuration**: None by default; adding `rcode-config-loader` and any extensions in `Cargo.toml` activates config loading automatically.

## Acceptance / Verification

- **`PMIN-ACC-01`**: `cargo build --release` inside `presets/minimal/` compiles with zero warnings and zero extension crates linked (`BLD-INV-03`).
- **`PMIN-ACC-02`**: Executing the built binary runs `init` → `run` → `shutdown` cleanly and exits with code `0`.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `PMIN-DEC-01` | Zero-extension standalone template using the exact same `build.rs` + `include!` pattern as full presets | Hardcoded empty `EngineBuilder::new()` without `rcode-build` | Proves `rcode-build` handles 0 extensions cleanly and lets users drop any extension into `Cargo.toml` immediately. |
