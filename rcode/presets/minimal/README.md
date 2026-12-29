# Minimal Preset (`rcode-minimal`)

`rcode-minimal` is a standalone bare-bones binary template composed of `rcode-core` only. It has no auto-discovered extensions by default and is intended as a starting point for a custom binary.

## Lifecycle behavior

The entry point builds the engine from the empty generated registry with no explicit extension registration. Engine initialization performs no global lifecycle load or restore. The bootstrap configures a 30,000 ms dedicated graceful-drain timeout and a separate 5,000 ms ordinary run-task shutdown timeout.

Without `rcode-config-loader`, this preset reads no TOML file or environment configuration layer. A clean natural or graceful shutdown runs the core no-op quiesce phases, force-cancels the root work token, drains remaining run tasks, and runs reverse-topological shutdown. A fatal run error or forced cancellation skips graceful drain. No storage, `DataStore`, session store, or global lifecycle state is composed.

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
