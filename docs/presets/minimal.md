---
title: Minimal Preset
description: Use rcode-minimal as a clean starting point for a custom binary.
---

# `rcode-minimal`

`rcode-minimal` is a bare starting point for composing a custom `rcode` binary. Its application composition is limited to `rcode-core` and `rcode-build`; the stock build auto-discovers zero extensions and links no storage, data store, context manager, config loader, agent runtime, CLI, or daemon.

It has no configuration loader, `rcode-config-command`, TOML or environment configuration layer, data-root bootstrap, built-in CLI, daemon, or agent runtime. Because there is no configuration loader, it does not read `<DataRoot>/shared/config.toml` (`~/.rcode/shared/config.toml` under the default root), any other TOML file, or rcode configuration environment variables. It parses neither `--data-dir` nor `RCODE_DATA_DIR`, and creates no session, data, or shared directories.

## Lifecycle defaults

| Setting | Default |
| --- | --- |
| Graceful drain deadline | `30` seconds |
| Post-cancel run-task drain deadline | `5` seconds |

On startup, the preset validates and initializes its empty extension set and begins its run phase. There is no global checkpoint load, snapshot restore, or global state store.

On `SIGTERM` or an unhandled idle `SIGINT`, rcode requests graceful shutdown. With no extensions, the ordered drain phases are no-ops; core then force-cancels remaining root work, allows up to five seconds for run tasks to drain, and runs reverse-topological shutdown. A fatal error or forced cancellation skips graceful drain.

## Build and test

Building requires initialized vendored submodules and a C compiler for the native grammar code; see [Getting Started](/guide/getting-started#source-checkout).

From the repository root:

```sh
# Local composition (includes local user_extensions/*)
cargo rcode-preset build minimal
cargo rcode-preset test minimal

# Direct stock build/test (no local composition)
cargo build --release --manifest-path rcode/presets/minimal/Cargo.toml
cargo test --manifest-path rcode/presets/minimal/Cargo.toml
```

The stock `minimal` preset has an empty generated extension registry, and its stock test asserts that. A local variant composes every local `user_extensions/*` crate that declares `[package.metadata.rcode]`; therefore `cargo rcode-preset test minimal` runs that test against the actual local composition and can fail when user extensions are present.

Stock-only assumptions are never silently skipped; use the direct stock commands when you need the empty-registry guarantee.

`cargo rcode-preset build` and `run` default to `--release`. `--dev` before `--` selects the dev profile (equivalent to Cargo's standard `--profile dev`; artifacts remain under `target/debug`).

Explicit Cargo `--release`, `-r`, or `--profile` selections are honored, combining `--dev` with another profile is rejected, and arguments after `--` are never profile selectors. Direct stock commands are unchanged.

## Use it as a custom binary template

Copy [`rcode/presets/minimal/`](https://github.com/rcodeai/rcode/tree/main/rcode/presets/minimal/) into your project, then add the extension crates you want as normal dependencies under `[dependencies]` in the copied `Cargo.toml`.

The template's build script discovers active direct normal extension dependencies that declare `[package.metadata.rcode]` at build time, so adding one does not require editing `src/main.rs` just to register it.

Adding `rcode-session-store` and `rcode-data-store` enables session persistence and the root `DataStore` service over the bootstrap-selected or injected `DataRoot`, with fixed `shared` and `local` subtrees. There is no `[data_store]` configuration section; without a registered root, home `~/.rcode` is used. Adding `rcode-context-management` enables context commands, status, virtual files, and image normalization; without it, image-bearing requests fail explicitly.

The shared `/config` command is optional: include `rcode-config-command` in a custom composition to register it. It can show owner-attested built-in defaults without a configuration loader, but status, editing, saving, and `/config reload` require the Loader; without the command extension there is no `/config` fallback.

If your composition adds `rcode-config-loader`, explicitly select that trusted registered Loader instance as the configuration source coordinator with `EngineBuilder::with_config_source_coordinator("config_loader")` before building the engine.

Only that selected instance receives the private store-bound configuration source authority for startup replacement and full source-mode reload proposals.

All public whole-document `ConfigStore` write entry points are removed, even for hot settings, with no compatibility shim or hot-only fallback. Extension contributions cannot change restart-required configuration.

Choose only the other extensions your binary needs. The unmodified `rcode-minimal` itself still has no built-in agent, terminal interface, daemon, TOML/environment configuration loading, data-root bootstrap, session storage, or data store.

See the [presets overview](/presets/) for the other starting points and the [lifecycle guide](/guide/lifecycle) for graceful-drain behavior.
