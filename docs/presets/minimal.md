---
title: Minimal Preset
description: Use rcode-minimal as a clean starting point for a custom binary.
---

# `rcode-minimal`

`rcode-minimal` is a bare starting point for composing a custom `rcode` binary. Its application composition is limited to `rcode-core` and `rcode-checkpoint-support`; `BuildOptions.excluded_packages` excludes the exact Cargo package name `rcode-checkpoint-support` from auto-discovery so the entry point can register it with the `minimal` namespace.

This explicit registration is the composition's checkpoint backend selection: discovery alone does not authorize registering a backend, and the same role-based rules apply to official, user-authored, and external backend extensions (`CTR-INV-08`, `CTR-INV-11`).

It has no configuration loader, `rcode-config-command` extension, TOML or environment configuration layer, built-in CLI, daemon, or agent runtime.

Because there is no configuration loader, this preset does not read the default `~/.rcode/shared/config.toml`, any other TOML file, or rcode configuration environment variables. Checkpoint settings use the built-in defaults below; they cannot be overridden through a TOML file or environment configuration layer in the unmodified preset.

## Checkpoint defaults

| Setting | Default |
| --- | --- |
| Checkpoint directory | `~/.rcode/local/checkpoints/minimal` |
| Retained complete generations | `3` |
| Checkpoint preparation deadline | `30` seconds |
| Ordinary shutdown task-drain deadline | `5` seconds |

On startup, the preset restores the latest complete checkpoint generation before its normal lifecycle begins. A graceful shutdown commits a new generation. If the checkpoint backend is missing or the newest generation is corrupt or incompatible, startup fails instead of silently continuing with empty state.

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

Discovery registers an extension but does not select a checkpoint backend; a custom composition must still explicitly select exactly one backend.

The shared `/config` command is optional: include `rcode-config-command` in a custom composition to register it. It can show owner-attested built-in defaults without a configuration loader, but status, editing, saving, and `/config reload` require the Loader; without the command extension there is no `/config` fallback.

If your composition adds `rcode-config-loader`, explicitly select that trusted registered Loader instance as the configuration source coordinator with `EngineBuilder::with_config_source_coordinator("config_loader")` before building the engine.

Only that selected instance receives the private store-bound configuration source authority for startup replacement and full source-mode reload proposals.

All public whole-document `ConfigStore` write entry points are removed, even for hot settings, with no compatibility shim or hot-only fallback. Extension contributions cannot change restart-required configuration.

Choose only the other extensions your binary needs. The unmodified `rcode-minimal` itself still has no built-in agent, terminal interface, daemon, or TOML/environment configuration loading.

See the [presets overview](/presets/) for the other starting points and the [lifecycle guide](/guide/lifecycle) for checkpoint startup and shutdown behavior.