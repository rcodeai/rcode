---
title: Development
description: Workspace and preset tests, release builds, and local docs commands.
---

# Development

Run repository-root Cargo aliases from the repository root; they are defined in the repository-root `.cargo/config.toml`. Do not `cd rcode` before using them.

Standalone presets and user extensions remain outside the `rcode/` workspace. Build or test each directly with its own `--manifest-path` and lockfile.

For component boundaries, see the [architecture guide](/developer/architecture); the [configuration overview](/configuration/) covers user-facing settings, and the [minimal template](/presets/minimal) shows the smallest standalone composition to build on.

The chatbot and daemon manifests include `rcode-provider-command`; minimal does not (`PCM-EXC-01`). Account handlers use the independent provider-auth contract and need not be inference providers or sibling extensions. Discovery requires a direct normal dependency; local composition may add handlers independently. See [extension authoring](/developer/extensions) and [provider accounts](/presets/chatbot#provider-accounts).

## Checkout and submodules

Clone the upstream [`rcodeai/rcode`](https://github.com/rcodeai/rcode) repository with `--recurse-submodules` so both pinned vendor forks are checked out: `rcode/vendor/rubash` (with its nested `third_party/bash` submodule) and `rcode/vendor/omp-edit`.

```sh
git clone --recurse-submodules https://github.com/rcodeai/rcode.git
```

If you cloned your own fork without submodules, run `git submodule update --init --recursive` from the repository root. Re-run it after pulling or switching revisions that change a submodule pointer, before any Cargo command.

Source archives such as GitHub zip or tarball downloads omit submodule contents; clone the repository instead.

Builds require a stable Rust toolchain and a C compiler (`clang`, `gcc`, or MSVC build tools) for native build dependencies, including the vendored grammar code in `rcode/vendor/omp-edit`.

## Workspace aliases

From the repository root, `cargo rcode-<command>` aliases target the source workspace (`rcode/Cargo.toml`) and preserve Cargo options:

```sh
cargo rcode-build --release
cargo rcode-check
cargo rcode-test --workspace --lib --tests
cargo rcode-fmt --check
cargo rcode-clippy --workspace --all-targets
cargo rcode-doc
cargo rcode-docs
cargo rcode-docs --check
cargo rcode-tree
cargo rcode-clean
```

## Run tests

From the repository root:

```sh
# Source workspace; real contract crates join through path dependencies
cargo rcode-test --workspace --lib --tests

# Standalone user extensions, including the copyable template
cargo test --locked --manifest-path rcode/user_extensions/starter-template/Cargo.toml
cargo test --locked --manifest-path rcode/user_extensions/rcode-openai-codex/Cargo.toml

# Local composition variants: run against the actual local composition
cargo rcode-preset test minimal
cargo rcode-preset test daemon
cargo rcode-preset test chatbot
cargo rcode-preset test chatbot --features tui

# Direct stock preset tests (authored manifests only, no local composition)
cargo test --manifest-path rcode/presets/minimal/Cargo.toml
cargo test --manifest-path rcode/presets/daemon/Cargo.toml
cargo test --manifest-path rcode/presets/chatbot/Cargo.toml
cargo test --manifest-path rcode/presets/chatbot/Cargo.toml --features tui
```

`cargo rcode-preset test <preset>` preserves explicit and automatically discovered integration test targets and their options. Tests run against the actual local composition; assumptions about stock-only registration may fail and are never silently skipped.

For example, the stock `minimal` test expects an empty generated registry and can fail when local user extensions are present. Use the direct stock `cargo test --manifest-path ...` commands when you need the authored preset's stock-only behavior.

## Build release binaries

`rcode-build` executes `cargo metadata --offline --locked` inside `build.rs`, which requires all lockfile entries (including `[dev-dependencies]`) to exist in Cargo's cache. On a fresh environment, fetch each preset's locked dependencies from the repository root before building:

```sh
cargo fetch --locked --manifest-path rcode/presets/minimal/Cargo.toml
cargo fetch --locked --manifest-path rcode/presets/daemon/Cargo.toml
cargo fetch --locked --manifest-path rcode/presets/chatbot/Cargo.toml
```

Build local composition variants:

```sh
cargo rcode-preset build minimal
cargo rcode-preset build daemon
cargo rcode-preset build chatbot
cargo rcode-preset build chatbot --features tui
```

Direct stock preset builds remain available:

```sh
cargo build --release --manifest-path rcode/presets/minimal/Cargo.toml
cargo build --release --manifest-path rcode/presets/daemon/Cargo.toml
cargo build --release --manifest-path rcode/presets/chatbot/Cargo.toml
cargo build --release --manifest-path rcode/presets/chatbot/Cargo.toml --features tui
```

## Local composition with `cargo rcode-preset`

From the repository root, `cargo rcode-preset <command> <preset> [Cargo options] [-- arguments]` supports `build`, `run`, `check`, `test`, `clippy`, `doc`, `tree`, and `clean` (`BLD-API-03`). For `build` and `run` only, the helper defaults to `--release`.

Pass `--dev` before the `--` program separator to select the dev profile (equivalent to Cargo's standard `--profile dev`; artifacts remain under `target/debug`). For example, `cargo rcode-preset build chatbot --dev` and `cargo rcode-preset build chatbot --profile dev` select that profile.

An explicit Cargo `--release`, `-r`, or `--profile` selection is honored without injecting a second profile, and combining `--dev` with another profile selection is rejected. Arguments after `--` are never profile selectors.

Other `cargo rcode-preset` commands, direct stock Cargo commands, and `cargo rcode-<command>` workspace aliases do not inject a profile and remain unchanged.

The aliases are root-only: invoke them from the repository root, where `.cargo/config.toml` lives. The command forwards the invocation working directory, arguments, diagnostics, and child exit status, so `cargo rcode-preset run <preset>` launches the program with the repository root as its working directory.

`<preset>` is the immediate name of an authored preset under `rcode/presets/`, including a compatible custom standalone preset (`PRE-INV-01`).

Each invocation enumerates direct `user_extensions/` child crates that declare `[package.metadata.rcode]`, excluding `starter-template`, adds them as normal direct path dependencies by package name, and generates the local project under `rcode/presets/.local/<preset>/` (`BLD-INV-05`).

The generated manifest is fixed; `--manifest-path` overrides before the `--` program separator are rejected.

Ambiguous names, colliding or conflicting dependencies, malformed metadata, and unsupported layouts are rejected with diagnostics rather than silently replacing a provider.

Removing a local extension removes it from the next generated manifest. Local extensions are trusted Rust code compiled into the binary, while `starter-template` remains a copyable template.

Each generated variant has its own Cargo lockfile. On first use, a missing local lock is initialized from the source preset lockfile if present; an existing local lock is never refreshed from the source preset lock.

Cargo options after the preset (`--offline`, `--locked`, `--frozen`, features, target) constrain only the inner Cargo invocation and its local lockfile. The outer workspace alias bootstrap always uses `--locked` and fails if `rcode/Cargo.lock` needs updating. Authored presets and their lockfiles are never modified (`PRE-INV-06`).

The root workspace, each standalone user extension, each authored preset, and each generated variant resolve independently. A preset consuming a user extension as a path dependency uses the preset's lockfile, not the extension's lockfile.

Ordinary stock commands are unchanged: `cargo build`, `cargo run`, and `cargo test` with `--manifest-path rcode/presets/<preset>/Cargo.toml` discover only the dependencies declared in that preset's manifest, and the stock preset guarantees (including `minimal`'s empty discovery set) describe those direct builds.

`rcode/presets/.local/` is reserved for generated projects, not authored presets (`PRE-INV-06`).

Custom presets used with `cargo rcode-preset` must follow the compatible standalone single-entry layout (`PRE-INV-01`, `PRE-INV-03`): a standalone binary crate with `[workspace]`, `src/main.rs`, and `build.rs` (not an arbitrary multi-package Cargo workspace), and must tolerate relocation.

Cargo evaluates the build script working directory and `CARGO_MANIFEST_DIR` against the generated project; source-relative Rust paths remain relative to the original source files, and the command does not mirror package assets.

## Run the documentation site

`docs/.vitepress/data/reference.json` is gitignored and generated from `rcode/docs_support/` (`DOC-API-01`). `pnpm -C docs dev` and `build` generate it automatically when missing, and GitHub Actions caches both `reference.json` and the Rust/VitePress build layers.

```sh
# Force-refresh docs/.vitepress/data/reference.json after editing code or doc comments
cargo rcode-docs
pnpm -C docs refresh-data

# Verify an existing local reference.json matches current sources
cargo rcode-docs --check
```

`cargo rcode-doc` remains reserved for Rustdoc (`BLD-API-03`).

From the repository root, use the `docs/` package scripts:

```sh
pnpm -C docs dev
pnpm -C docs build
pnpm -C docs preview
```
