# Documentation Reference Generator Specification (`rcode-docs-support`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `DOC`

## Purpose

The `rcode-docs-support` package (`docs_support/`) is a non-runtime workspace binary invoked via `cargo rcode-docs`. It generates deterministic structured reference data (`docs/.vitepress/data/reference.json`) by combining isolated runtime introspection of `BindingRegistry`, `CONFIG_CONTRACT_PRESENTATION`, `CommandRegistry`, and status-bar declarations with static `syn` AST and `///` doc-comment extraction from official extensions and presets. This keeps VitePress reference tables synchronized with code without coupling `rcode-build` to runtime crates (`ARCH-INV-02`, `CTR-INV-06`).

## Responsibilities

- Initialize an ephemeral `Engine` containing the composed official extension set — including `data_store` and `context_management` — using a temporary `DataRoot` registered before configuration source preparation (`PROTO-API-15`), in-memory session storage, and ephemeral configuration so no user files, ports, network endpoints, or keychains are touched. No global lifecycle restore is involved.
- Collect verified `BindingGraph` metadata, presentation defaults, effective projections, static recursive `InputSyntax` definitions and constraints (including `MapKeyCompletion::ConfiguredIds` flags), `ApplyTiming`, `RestartDeclaration`, `PersistenceSensitivity`, protected-name entries, registered shared commands, status placeholders, and `operation_message_kinds`. Emit each verified public presentation's complete recursive kind-discriminated syntax tree (fields, map keys/rules, items, alternatives, bounds, unknown-fields policy, rule text, and completion flags) without flattening it to a label and enum-value list; retain `null` when an owner omits a syntax hint.
- Parse official extension Rust sources (`syn`) for config struct/enum fields, `#[serde(...)]` renames, `///` doc comments, `OwnerDeclaration` section policies, fallback `FieldDeclaration` timings, extension manifests, and preset `PresetDefaults` overrides.
- Emit deterministic sorted pretty-printed JSON with a trailing newline, and support drift verification via `--check`.

## Public Contract

### `DOC-API-01`: CLI Contract

Invoked from the repository root as `cargo rcode-docs [--check] [--out <path>]` (binary `cargo-rcode-docs` in package `rcode-docs-support`):

- Default `--out` path is `<repo-root>/docs/.vitepress/data/reference.json`.
- Without `--check`, atomically writes the generated JSON file (creating parent directories as needed).
- With `--check`, compares the generated output byte-for-byte against the existing file at `--out`; exits `0` on exact match and exits non-zero with an actionable message on missing or drifted content.
- Existing `cargo rcode-doc` remains reserved for Rustdoc (`BLD-API-03`).

### Invariants

- **`DOC-INV-01` (Deterministic, Host-Independent Output)**: Output collections use stable canonical or lexicographic ordering, contain zero timestamps or random identifiers, strip `RCODE_CONFIG` and `RCODE__*` environment variables before runtime construction, and normalize temporary/home directory paths to `~` or `~/...` with `/` separators.
- **`DOC-INV-02` (Zero Persistent Side Effects)**: Runtime introspection uses exclusively per-invocation `tempfile::TempDir` storage (including the isolated `DataRoot` and both derived subtrees, independent of host `RCODE_DATA_DIR`), `memory` session backend, `stdio_ndjson` daemon config, and `VaultExtension::new(Some(temp_home))` with no network calls, port binds, keychain operations, or writes outside `--out`.

## What It MUST NOT Do

- **`DOC-EXC-01`**: MUST NOT be added as a dependency or build-dependency of `rcode-core`, `rcode-build`, `contracts/*`, `extensions/*`, `user_extensions/*`, or `presets/*` (`ARCH-INV-02`).
- **`DOC-EXC-02`**: MUST NOT modify `rcode/build_support/` or replace the `cargo rcode-doc` Rustdoc alias.
- **`DOC-EXC-03`**: MUST NOT include host-specific absolute paths, secrets, environment values, or timestamps in generated output.

## Dependencies & Configuration

- **Workspace dependencies**: `rcode-core`, `rcode-protocol`, `rcode-config-contract`, `rcode-command-contract`, the official extension set including `data_store` and `context_management` (`rcode-frontend-cli` with `features = ["tui"]`), `tokio`, `serde`, `serde_json`, `toml`, `syn`, and `tempfile`.
- **Environment hygiene**: Strips `RCODE_CONFIG` and `RCODE__*` prior to constructing the Tokio runtime.

## Acceptance / Verification

- **`DOC-ACC-01`**: Unit and integration tests verify path normalization, `syn` doc/enum/rename extraction, full official-composition introspection (including `data_store` and `context_management`) with `BindingGraph::verify()`, expected restart-required fields, nested `llm_providers.providers` / `llm_balancer.providers` schemas including static recursive `InputSyntax` definitions, constraints, and configured-ID map-key completion flags, and `--check` pass/drift exit codes. Full official-composition acceptance requires every verified public main-project presentation — including TUI/frontend public presentations — to carry a non-null recursive `InputSyntax` definition without pinning an exact count or key list; `null` remains valid only for external/user-owner presentations that omit hints. The generated reference data preserves each definition's complete recursive kind-discriminated syntax tree (object fields, map keys/rules, array items, one-of alternatives, bounds, unknown-fields policy, rule text, and key-completion flags) rather than flattening it to a label and enum-value list.
- **`DOC-ACC-02`**: `cargo rcode-docs --check` exits `0` against the generated `docs/.vitepress/data/reference.json`, and the file contains zero `/Users/`, `/home/`, or `C:\Users` host path leaks.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `DOC-DEC-01` | Standalone workspace crate `rcode/docs_support/` (`rcode-docs-support`) with `cargo rcode-docs` alias | Placing doc generator inside `rcode/build_support/` (`rcode-build`) | Keeps `rcode-build` pure with zero `core`/extension dependencies (`ARCH-INV-02`) and preserves `cargo rcode-doc` for Rustdoc (`BLD-API-03`). |
| `DOC-DEC-02` | Hybrid runtime introspection (`BindingRegistry` + `CONFIG_CONTRACT_PRESENTATION` + `CommandRegistry`) plus `syn` AST doc extraction | Pure regex/AST scraping; manual Markdown tables | Runtime registries are the SSOT for defaults, restart metadata, protections, and commands, while `syn` supplies Rust `///` prose, enum variants, and section policies not exposed at runtime. |
