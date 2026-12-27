# Minimal Preset (`rcode-minimal`)

`rcode-minimal` is a standalone bare-bones binary template composed of `rcode-core` and the shared `rcode-checkpoint-support` backend. It excludes the checkpoint package from generated discovery and has no auto-discovered extensions by default; it is intended as a starting point for a custom binary.

## Checkpoint behavior

The entry point explicitly registers `CheckpointSupport::new(CheckpointNamespace::new("minimal")?)` before building the engine. `BuildOptions.excluded_packages` excludes the exact Cargo package name `rcode-checkpoint-support` from generated discovery so this is the only registration.

Root checkpoint participation is `Stateless`. A missing backend is a terminal startup error (`CoreError::ServiceMissing`); startup also fails closed if the newest checkpoint generation is corrupt or incompatible (`BLD-API-02`, `CSP-API-01`).

Without `rcode-config-loader`, this preset reads no TOML file or environment configuration layer. The checkpoint backend therefore uses its built-in defaults:

- Directory: `~/.rcode/local/checkpoints/minimal` (under the current user's home directory).
- Retention: 3 complete generations.
- Checkpoint preparation timeout: 30,000 ms.
- Ordinary run-task shutdown timeout: 5,000 ms.

A clean natural or graceful shutdown commits one checkpoint generation, and startup restores the newest complete generation before `run` begins.

## Adding extensions

Add an auto-discoverable extension crate under `[dependencies]` in `Cargo.toml`. `rcode-build` discovers it when generating the registry, so composing extensions does not require Rust source edits in `src/main.rs`.

Add `rcode-config-command` if the composition needs the shared `/config` command; it can show owner-attested defaults without a Loader, while status, editing, saving, and reload require `rcode-config-loader`. If the optional command extension is absent, the frontend does not synthesize `/config`.

When adding `rcode-config-loader`, explicitly select that trusted registered instance with `EngineBuilder::with_config_source_coordinator("config_loader")` before build; only that selected coordinator receives the private configuration source authority for startup replacement and full source-mode reload proposals.

All public whole-document `ConfigStore` write entry points are removed, even for hot settings, with no compatibility shim or hot-only fallback. Extension contributions likewise cannot change restart-required configuration.

## Build and test

Building requires initialized vendored submodules and a C compiler for the native grammar code; see [Getting Started](../../../docs/guide/getting-started.md#source-checkout).

From the repository root:

```sh
cargo rcode-preset build minimal
cargo rcode-preset test minimal

# Direct stock build/test (no local composition)
cargo build --release --manifest-path rcode/presets/minimal/Cargo.toml
cargo test --manifest-path rcode/presets/minimal/Cargo.toml
```

The stock `minimal` preset has an empty generated extension registry; `cargo rcode-preset test minimal` runs against the actual local composition, so that stock assertion can fail when local user extensions are present and is never silently skipped.

`cargo rcode-preset build` and `run` default to `--release`; pass `--dev` before `--` for the dev profile (equivalent to Cargo's standard `--profile dev`; artifacts remain under `target/debug`).

Explicit Cargo `--release`, `-r`, or `--profile` selections are honored (do not combine `--dev` with another profile). Arguments after `--` are never profile selectors.
