# Minimal Preset (`rcode-minimal`)

`rcode-minimal` is a standalone bare-bones binary template composed of `rcode-core` and the shared `rcode-checkpoint-support` backend. It has no auto-discovered extensions by default and is intended as a starting point for a custom binary.

## Checkpoint behavior

The entry point explicitly registers `CheckpointSupport` with the `minimal` namespace before building the engine. Root checkpoint participation is `Stateless`. A missing backend is a terminal startup error (`CoreError::ServiceMissing`); startup also fails closed if the newest checkpoint generation is corrupt or incompatible.

Without `rcode-config-loader`, this preset reads no TOML file or environment configuration layer. The checkpoint backend therefore uses its built-in defaults:

- Directory: `~/.rcode/local/checkpoints/minimal` (under the current user's home directory).
- Retention: 3 complete generations.
- Checkpoint preparation timeout: 30,000 ms.
- Ordinary run-task shutdown timeout: 5,000 ms.

A clean natural or graceful shutdown commits one checkpoint generation, and startup restores the newest complete generation before `run` begins.

## Adding extensions

Add an auto-discoverable extension crate under `[dependencies]` in `Cargo.toml`. `rcode-build` discovers it when generating the registry, so composing extensions does not require Rust source edits in `src/main.rs`.

## Build

From the repository root, run the standalone release build in `rcode/presets/minimal/`:

```sh
cargo build --release
```
