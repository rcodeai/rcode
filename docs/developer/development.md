---
title: Development
description: Workspace and preset tests, release builds, and local docs commands.
---

# Development

Run Cargo and rustup commands from `rcode/` so rustup discovers `rcode/rust-toolchain.toml`. The standalone presets are excluded from the `rcode/` workspace and use `--manifest-path` for their tests and builds.
For component boundaries, see the [architecture guide](/developer/architecture); the [configuration overview](/configuration/) covers user-facing settings, and the [minimal template](/presets/minimal) shows the smallest standalone composition to build on.

## Run tests

```sh
cd rcode

# Workspace (core, build_support, checkpoint_support, extensions/*, user_extensions/*; real contract crates join automatically through native path dependencies (`members=auto`, CTR-INV-05), not a `contracts/*` wildcard or explicit contract member list)
cargo test --workspace --lib --tests

# Standalone presets
cargo test --manifest-path presets/minimal/Cargo.toml
cargo test --manifest-path presets/daemon/Cargo.toml
cargo test --manifest-path presets/chatbot/Cargo.toml
cargo test --manifest-path presets/chatbot/Cargo.toml --features tui
```

## Build release binaries

`rcode-build` executes `cargo metadata --offline --locked` inside `build.rs`, which requires all lockfile entries (including `[dev-dependencies]`) to exist in Cargo's cache. On a fresh environment, fetch each preset's locked dependencies before building:

```sh
cd rcode

cargo fetch --locked --manifest-path presets/minimal/Cargo.toml
cargo fetch --locked --manifest-path presets/daemon/Cargo.toml
cargo fetch --locked --manifest-path presets/chatbot/Cargo.toml

cargo build --release --manifest-path presets/minimal/Cargo.toml
cargo build --release --manifest-path presets/daemon/Cargo.toml
cargo build --release --manifest-path presets/chatbot/Cargo.toml
cargo build --release --manifest-path presets/chatbot/Cargo.toml --features tui
```

## Run the documentation site

From the repository root, use the `docs/` package scripts:

```sh
pnpm -C docs dev
pnpm -C docs build
pnpm -C docs preview
```
