# Config Loader Extension Specification (`rcode-config-loader`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `CFG`

## Purpose

Loads layered configuration files (TOML) and environment variable overrides into `rcode-core`'s `ConfigStore` (`CORE-API-07`) and drives zero-downtime, two-phase atomic hot reload via native OS filesystem watching, `SIGHUP` (Unix), or programmatic reload requests (`DIR-INV-03`, `DIR-INV-04`, `CTR-INV-04`).

## Responsibilities

- Discover and parse TOML configuration files at startup (respecting `RCODE_CONFIG` env var, configured path, or default `./rcode.toml` if present) and merge environment variable overrides (`RCODE__<SECTION>__<KEY>`).
- Merge TOML file, preset initial `ConfigDocument` overrides (read from `scope.config().document()`), and `RCODE__*` environment overrides strictly in precedence order (`TOML < Preset Initial < Env`) and install the merged initial snapshot via `scope.config_store().replace_initial(merged)` during `init` (before downstream extensions read their sections via `after() -> &["config_loader"]`; `Engine::init` then runs one uniform `HOOK_CONFIG_VALIDATE` pass across all registered validators once all extensions finish `init`).
- Watch the active config file (and its parent directory to handle atomic editor save-and-rename patterns) with configurable debounce in `run`, calling `scope.config_store().propose_reload(&scope, candidate)` on changes.
- Support manual reload triggers via `dyn rcode_core::ConfigReloader` (`CORE-API-07`, used by CLI `/reload` or daemon RPC) and `SIGHUP` on Unix targets, keeping the system alive and rolled back if a candidate file has TOML syntax errors or fails any extension's `HOOK_CONFIG_VALIDATE`.

## Public Contract

### `CFG-API-01`: Extension Identity, Ordering, & Factory

```rust
// Spec: CFG-API-01
pub fn create_extension() -> rcode_core::CoreResult<std::sync::Arc<dyn rcode_core::Extension>>;
```

`ConfigLoaderExtension` implements `rcode_core::Extension`:
- `name() -> "config_loader"`
- `depends_on() -> &[]`
- `after() -> &[]` (initializes earliest so downstream extensions receive loaded config during their `init`)
- `init(&self, scope: &Scope)`:
  - Resolves config path (`RCODE_CONFIG` env var → `config_loader.path` in initial preset config → `./rcode.toml` if exists).
  - Parses TOML, merges layers in precedence order (`TOML < existing scope.config().document() preset overrides < RCODE__<NAMESPACE>__<KEY> env overrides`), and installs the merged initial `ConfigDocument` via `scope.config_store().replace_initial(merged)` (`CORE-API-07`) without spuriously emitting `config.reloaded`. Startup validation is then executed uniformly by `Engine::init` after all extensions register their `HOOK_CONFIG_VALIDATE` handlers (`CTR-INV-02`).
  - Registers `HOOK_CONFIG_VALIDATE` for `"config_loader"` and registers `Arc<dyn rcode_core::ConfigReloader>` in root `Services` (`CTR-API-02`).
- `run(&self, scope: Scope)`: Runs debounced file watcher + manual reload channel + Unix `SIGHUP` listener until root cancellation.
- `shutdown(&self, scope: &Scope)`: Drops file watcher handles cleanly.

### `CFG-API-02`: Configuration (`"config_loader"`) & Layered Precedence

```rust
// Spec: CFG-API-02
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ConfigLoaderConfig {
    pub path: Option<std::path::PathBuf>,
    pub watch_enabled: bool,
    pub debounce_ms: u64,
    /// Env variable prefix for structured overrides. Defaults to "RCODE__".
    pub env_prefix: String,
}
```

Precedence order (highest wins, `CTR-INV-04`):
1. Runtime session/agent overrides (owned by `agent_runtime` child scopes)
2. Environment variable overrides (`RCODE__<NAMESPACE>__<KEY>`, supporting nested `__` segments and JSON/scalar parsing)
3. Preset initial `ConfigDocument` overrides (when supplied)
4. TOML configuration file
5. Each extension's built-in Rust `Default`

Note: Plaintext secret environment variables (such as `OPENAI_API_KEY`, `ANTHROPIC_API_KEY`) MUST NOT be copied into `ConfigDocument` snapshots; only `RCODE__*` configuration overrides are merged (`CTR-INV-06`).

### `CFG-API-03`: Programmatic Reload Service (`dyn ConfigReloader`)

Implements `rcode_core::ConfigReloader` (`CORE-API-07`) and registers `Arc<dyn ConfigReloader>` in root `Services` so frontends and user extensions can trigger `reload_now()` on demand without depending on `rcode-config-loader` (`ARCH-INV-02`).

### `CFG-API-04`: Atomic Save Resilience & Error Handling

- Watches the config file's parent directory (not only the file inode) so editors using temp-file + `rename` atomic saves reliably trigger reloads on Linux, macOS, and Windows.
- Coalesces burst filesystem events over `debounce_ms` (default 200ms) into a single `propose_reload`.
- On malformed TOML or I/O read errors, logs via `tracing::warn!`, emits `TOPIC_CONFIG_RELOAD_FAILED` (without crashing the watcher task), and retains the active snapshot.

## What It MUST NOT Do

- **`CFG-EXC-01`**: MUST NOT know about or hardcode domain schemas for `agent_runtime`, `llm_providers`, `tool_runtime`, or any user extension (`DIR-INV-04`).
- **`CFG-EXC-02`**: MUST NOT depend on any sibling extension crate (`ARCH-INV-02`).
- **`CFG-EXC-03`**: MUST NOT crash active sessions when a watched file is temporarily unreadable or contains invalid TOML.
- **`CFG-EXC-04`**: MUST NOT scrape or persist secret API key env vars into `ConfigDocument` (`CTR-INV-06`).

## Extension Points

- **Services Registered**: `dyn rcode_core::ConfigReloader` (allows frontends or user extensions to invoke `/reload` on demand).
- **Hooks Registered**: `config.validate` (`"config_loader"` section: `debounce_ms >= 20`).
- **Events Triggered (via `ConfigStore`)**: `config.reloaded`, `config.reload.failed`.

## Dependencies & Configuration

- **Crate Dependencies**: `rcode-core`, `tokio` (`fs`, `sync`, `time`, `signal`), `toml`, `serde`, `serde_json`, `notify` (pure-Rust native OS watcher backend, zero external runtime), `async-trait`, `tracing`.
- **Cargo Metadata**: Declares `[package.metadata.rcode] entry = "create_extension"` (`BLD-API-01`).
- **Configuration Namespace**: `"config_loader"`.

## Acceptance / Verification

- **`CFG-ACC-01`**: Startup merges TOML file + Preset Initial `ConfigDocument` + `RCODE__<SECTION>__<KEY>` env overrides (tested via an injectable env map per `CTR-INV-07`, with zero process-global `std::env::set_var`) into `ConfigStore` via `replace_initial` so arbitrary user extension namespaces are readable via `scope.config().section(...)`.
- **`CFG-ACC-02`**: Editing (or atomically replacing via rename) the watched TOML file with valid changes triggers debounced `propose_reload`, increments `ConfigSnapshot::version`, and emits `config.reloaded`.
- **`CFG-ACC-03`**: Writing invalid TOML syntax or a value rejected by another extension's `HOOK_CONFIG_VALIDATE` emits `config.reload.failed`, preserves the previous `ConfigSnapshot`, and keeps the watcher alive for subsequent valid edits.
- **`CFG-ACC-04`**: Calling `ConfigReloader::reload_now()` via root `Services` reloads immediately and returns the new version or structured `CoreError::ConfigReloadRejected`.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `CFG-DEC-01` | Schema-agnostic TOML → `serde_json::Map` conversion + `RCODE__<NS>__<KEY>` env merging | Central strongly-typed `AppConfig` struct | Lets user extensions define arbitrary config namespaces and gain instant hot reload with zero modifications to `config_loader` or `core` (`DIR-INV-04`). |
| `CFG-DEC-02` | Watch parent directory + debounce via pure-Rust `notify` | Poll loop only; watch file inode only | Handles atomic editor rename saves across Linux/macOS/Windows while staying 100% static native Rust (`DIR-INV-03`). |
