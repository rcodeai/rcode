# Build-Time Static Discovery Tasks (`rcode-build`)

- [x] Crate scaffolding at `build_support/Cargo.toml` and `build_support/src/lib.rs` (`cargo_metadata`, `serde`, `serde_json`; the optional `compose` feature enables workspace `toml_edit` 0.22.27 for the `cargo-rcode` binary only) (`BLD-EXC-01..03`)
- [x] `[package.metadata.rcode]` parser and `entry` path validator (`BLD-API-01`, `BLD-INV-04`)
- [x] Offline/locked `cargo_metadata` resolver reconstructing active `CARGO_FEATURE_*` flags + `--filter-platform <TARGET>`, handling optional dependencies, Cargo package renames, and `-` → `_` crate identifier normalization (`BLD-INV-01`, `BLD-INV-02`)
- [x] Deterministic `generated_registry.rs` emitter handling 0..N extensions and `cargo:rerun-if-changed` directives for preset `Cargo.toml`, `Cargo.lock`, and every inspected direct dependency's `manifest_path` (`BLD-API-02`, `BLD-INV-03`, `BLD-INV-04`)
- [x] `BuildOptions.excluded_packages` omits exact Cargo package names while preserving excluded manifest rerun tracking; defaults to empty and covers renamed, alias, absent, empty, and zero-discovery cases (`BLD-API-02`, `BLD-INV-02`, `BLD-INV-03`, `BLD-INV-04`)
- [x] Fast pure-function unit tests (fixture JSON + feature maps) and thin offline temp-dir integration tests covering `BLD-ACC-01..03` (`CTR-INV-07`)
- [x] Isolated fixtures exercise addition and removal, starter and non-extension exclusion, conflicts, deterministic paths, stock and custom entrypoints, release defaults, explicit dev and Cargo profiles, option and program argument forwarding, test target discovery, independent lock initialization and reuse and unchanged source presets (`BLD-ACC-04`)
