# Daemon Preset Specification (`rcode-daemon`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `PDMN`

## Purpose

Pre-composed headless multi-session background agent service binary (`presets/daemon/`) assembling the core microkernel with official runtime, storage, LLM provider, tool execution, live config reload, headless RPC/scheduled daemon frontend, observability extensions, and the shared `rcode-data-store` extension providing the root `DataStore` service over the process-wide immutable `DataRoot` registered by the preset bootstrap (`DIR-INV-03`, `PRE-INV-01..05`).

## Responsibilities

- Compose the headless daemon extension set in `Cargo.toml` (excluding interactive terminal crates), auto-discover them via `rcode-build` (`build.rs`), including `rcode-data-store` (`PROTO-API-15`).
- Resolve and register the process-wide immutable `rcode_data_store::DataRoot` root service from the standard `--data-dir` / `RCODE_DATA_DIR` bootstrap selectors before configuration source preparation (`PROTO-API-15`); `rcode-data-store` consumes that root and owns all root/shared/local directory layout and namespaces.
- Wire `SIGTERM` and `SIGINT` centrally (`SIGTERM` → graceful shutdown intent; `SIGINT` → `HOOK_SIGNAL_INTERRUPT` → graceful shutdown when unhandled, `PRE-INV-03`, `CORE-API-08`, `CORE-API-03`).
- Supply the lower-priority preset-defaults configuration layer through the `rcode-config-loader`-owned `PresetDefaults` startup service (`CFG-API-06`): `session_store` JSONL with `fsync_on_append = true` and omitted `data_dir`, leaving user TOML/environment overrides authoritative (`CFG-API-02`, `STR-API-02`). The preset adds no `data_store` override or root path setting; `rcode-data-store` consumes the bootstrap-registered `DataRoot`.
- Run the full `Engine` lifecycle (`init` → `run` → guaranteed `shutdown`, `CTR-INV-02`) with graceful drain configured by a 30,000ms `with_drain_timeout` and a separate 5,000ms `with_shutdown_timeout` (`CORE-API-02`, `CORE-API-09`), cleanly under supervisors, containers, or IDE stdio pipes. There is no global lifecycle capture, startup restore, or automatic replay.
- Delegate daemon action-result, operation-correlation/activity, and event-subscription behavior to `DMN-API-03`, `PROTO-API-12`, and `CTR-EVT-03`; the preset adds no receipt-based or implicit event-delivery semantics.

## Public Contract

### `PDMN-API-01`: Composed Extensions & Features

- **Core**: `rcode-core`
- **Build Dependency**: `rcode-build`
- **Data Store**: `rcode-data-store` (discovered), owning the single root `Arc<dyn DataStore>` service and exposing its activated immutable root through `data_root()`; the preset bootstrap registers the root `DataRoot` service (`--data-dir` > `RCODE_DATA_DIR` > injected `DataRoot` > home `~/.rcode`), and there is no `data_store.shared_dir` or `data_store.local_dir` configuration (`PROTO-API-15`, `extensions/data_store/spec.md`).
- **Default Composed Extensions (auto-discovered)**:
  - `rcode-agent-runtime`
  - `rcode-session-store`
  - `rcode-data-store`
  - `rcode-llm-providers`
  - `rcode-llm-balancer`
  - `rcode-tool-runtime`
  - `rcode-mcp`
  - `rcode-skills` (draft contract: `../../extensions/skills/spec.md`, `SKL-API-01`)
  - `rcode-config-loader`
  - `rcode-config-command`
  - `rcode-context-management` (`CTX-API-01`)
  - `rcode-provider-command`
  - `rcode-frontend-daemon`
  - `rcode-observability`
  - `rcode-vault` (replace after discovery with the preset's injected home before `build`, `VEX-API-01`; first access only, no startup storage probe). On macOS allow the OS to request Keychain access for this executable; refusal must not change custody.
- **MCP Composition**: `rcode-mcp` is a direct dependency auto-discovered from Default Composed Extensions; its configuration, invocation/selection behavior and `/mcp` admission are owned by `MCP-API-01`–`MCP-API-06` and existing `DMN-API-03` trust rules, with native append capability and continuation owned by `PROTO-API-05`. `minimal` never links `rcode-mcp`.
- **Cargo Features**:
  - `default = []`

### `PDMN-API-02`: Configuration & Entry/Exit Behavior

- **Config Lookup**: Delegated to `rcode-config-loader` (`CFG-API-01`, `CFG-API-02`): `RCODE_CONFIG` selects the active file (falling back to `<DataRoot>/shared/config.toml`, `~/.rcode/shared/config.toml` under the default root, auto-created with a comment-only template on startup if absent), and layers merge as built-in extension defaults < preset defaults < TOML file < preset overrides < `RCODE__*` environment overrides < runtime session/agent overrides. Default transport is `TcpLoopback { port: 7878 }` (`DMN-API-02`); `StdioNdjson` or `UnixSocket` is selected explicitly via config/env. Config path selectors remain independent of the DataRoot selector.
- **Data Root**: Before configuration source preparation (`prepare_source_inputs`), the bootstrap resolves and registers exactly one immutable `rcode_data_store::DataRoot` service on root `Services` through the Protocol-owned pure selector `DataRoot::resolve(argument, environment, injected, home)` (`PROTO-API-15`). Inputs follow the standard CLI forms `--data-dir <path>` and `--data-dir=<path>` > `RCODE_DATA_DIR` > an already-registered injected `DataRoot` > actual home `~/.rcode`; `~` expands the actual home. An empty `RCODE_DATA_DIR` is treated as absent; a missing value for `--data-dir`, or any explicit CLI or non-empty environment path that is empty, relative, or otherwise cannot form an absolute root, fails startup before registration or lifecycle with no current-directory fallback and no automatic data migration. Registration never overwrites an existing root service; the resolved root is immutable for the process lifetime and changing it requires restart. `RCODE_DATA_DIR` and `--data-dir` are bootstrap-only selectors, not configuration overrides and not new TOML keys; `RCODE_CONFIG`/`RCODE__CONFIG_LOADER__PATH` remain config path selectors and never select the DataRoot. `rcode-data-store` consumes the registered root (`data_root()`) and exclusively owns root/shared/local directory layout and namespaces; session small data remains solely on the session's `SessionStore`/`SessionLease` (`PROTO-API-06`, `extensions/session_store/spec.md`).
- **Preset Defaults**: Immediately after `build()` and before `Engine::init`, registers exactly one `rcode-config-loader`-owned `PresetDefaults` service (`CFG-API-06`) on `engine.root_scope()` whose document supplies only `{"session_store":{"backend":"jsonl","fsync_on_append":true}}`. `data_dir` remains absent, so `rcode-session-store` resolves each JSONL session under the `STR-API-02` default `<DataRoot>/local/sessions/{id}/data/` (`~/.rcode/local/sessions/{id}/data/` under the default root; `STR-ACC-04`). The preset does not use the higher-priority `with_initial_config` preset-overrides layer for these values, so a user TOML file or `RCODE__*` override wins (`CFG-API-02`).
- **Operation Identity**: Before any trusted frontend admits operations, the preset MUST register exactly one `OperationIdIssuer` in root `Services`. Every trusted frontend issues operation IDs through this shared process-wide issuer before action admission; operation owners propagate the received identity (`CTR-API-02`, `PROTO-API-12`).
- Caller-bound `/config` uses the same issuer from Loader, not the frontend, and returns the exact owner ID only for admitted mutations (`PROTO-API-12`).
- **Entry**: Dispatch the private managed shell worker entry (`TOOL-API-04`) before runtime, signals, configuration, or Engine initialization. Normal startup initializes the Tokio multi-thread runtime, parses the standard `--data-dir` forms, builds `EngineBuilder::new().with_registry(build_generated_registry()?)?` (propagating the generated registry `CoreResult` before `with_registry`, `BLD-API-02`, `CORE-API-02`), applies `.with_drain_timeout(Duration::from_secs(30))` and `.with_shutdown_timeout(Duration::from_secs(5))`, calls `.build()?`, registers the resolved `DataRoot` service on `engine.root_scope()` before `PresetDefaults` and before configuration source preparation (`PROTO-API-15`, `CFG-API-01`), registers the `PresetDefaults` service on `engine.root_scope()` (`CFG-API-06`), wires the signal handlers, and runs `engine.run_lifecycle()`. Explicitly select the registered configuration Loader as the source coordinator before build (`CORE-API-02`). `Engine::init` performs no global lifecycle load or restore; `Initialized` follows `post_init`, and `run` and public RPC admission start only after successful initialization (`CORE-API-09`). A listener MAY bind before `init` returns, but no RPC frame may be read or admitted, and a startup failure MUST tear the listener down without serving a request. Discovery of `rcode-data-store` registers its root `DataStore` service during `init` and activates its root-owned directories in `post_init` from the registered immutable `DataRoot`; no preset seed service is required.
- **Logging Discipline**: All logs target `stderr` or `observability.log_file` (`OBS-EXC-02`), keeping `stdout` strictly clean for optional `StdioNdjson` framing.
- **Exit**: Graceful `SIGTERM`/`SIGINT` requests shutdown intent (`request_shutdown`), not immediate work cancellation. Shutdown first samples the 30,000ms drain deadline and runs `StopIngress` → `DrainProducers` → `DrainObservers` once in core order, allowing extensions to perform owner-local persistence in `quiesce` after their ordering obligations; it does not capture or commit global lifecycle state. The engine then force-cancels the root work token, drains remaining `run` tasks under the separate 5,000ms shutdown timeout, and runs reverse-topological `shutdown` (closing listeners, unlinking a created Unix socket, releasing extension resources). Exits with code `0` only when graceful drain and reverse shutdown succeed; exits non-zero with a concise error on startup/config/drain/shutdown failure. If drain expires, remaining phases are skipped, the run-phase error is `CoreError::Timeout { operation: "graceful drain" }`, and work is force-cancelled before the 5,000ms post-cancel run-task drain; a `quiesce` error aborts remaining drain and is reported. A fatal run error/panic or forced work cancellation skips graceful drain (`CORE-API-09`).

## What It MUST NOT Do

- **`PDMN-EXC-01`**: MUST NOT link `rcode-frontend-cli` or TUI dependencies by default (`PRE-DEC-01`).
- **`PDMN-EXC-02`**: MUST NOT contain reusable domain, RPC transport, storage, directory, or persistence logic (`PRE-EXC-02`). The preset only selects composed extensions, shared timeouts, and the bootstrap `DataRoot` selector inputs/registration; `rcode-data-store` owns the `DataStore` implementation, layout, namespaces, and CAS.
- **`PDMN-EXC-03`**: MUST NOT belong to root `[workspace] members` (`PRE-EXC-01`) or link OpenSSL/dynamic plugins (`DIR-EXC-03`).

## Dependencies & Configuration

- **Dependencies**: Listed in `PDMN-API-01` plus `tokio` (`rt-multi-thread`, `macros`, `signal`).
- **Configuration**: Standard config namespaces (`agent_runtime`, `session_store`, `vault` (`VEX-API-03`), `llm_providers`, `tool_runtime`, `shell`, `skills` (`SKL-API-02`), `config_loader`, `frontend` for shared status templates (`PROTO-API-09`), `frontend.daemon` for daemon-specific settings (`DMN-API-02`), `observability`, plus any user extension namespaces) in `<DataRoot>/shared/config.toml` (`~/.rcode/shared/config.toml` under the default root, or the file selected by `RCODE_CONFIG`/`RCODE__CONFIG_LOADER__PATH`). No `data_store` directory settings and no new TOML key exist. No global lifecycle state store exists.
- **MCP Namespace**: The optional `mcp` configuration namespace and its field defaults, validation and reload policy are owned solely by `MCP-API-01`; the preset supplies no servers or MCP field overrides and stores no MCP enablement state in TOML.
- **Status**: The data-store component's own status is owned by `extensions/data_store/spec.md`; this preset specification defines composition only and does not approve that component.

## Acceptance / Verification

- **`PDMN-ACC-01`**: `cargo build --release` inside `presets/daemon/` produces a single static headless binary with zero CLI/TUI/OpenSSL dependencies.
- **`PDMN-ACC-02`**: Daemon starts, answers `health` and multi-session `session.create` / `turn.submit` JSON-RPC calls, and shuts down cleanly on `SIGTERM` / `SIGINT` after graceful drain and listener teardown.
- **`PDMN-ACC-03`**: Adding a user extension crate to `Cargo.toml` auto-registers it with zero changes to `src/main.rs` or upstream crates (`DIR-INV-04`). The discovered `rcode-data-store` remains the single root `DataStore` owner, and adding a user extension neither requires preset changes nor replaces that service (`PROTO-API-15`).
- **`PDMN-ACC-04`**: With `RCODE_CONFIG` unset, an empty/absent `<DataRoot>/shared/config.toml` (`~/.rcode/shared/config.toml` under the default root; auto-created with a comment-only template on startup when missing), and no `RCODE__*` override, startup succeeds and the effective `session_store` is exactly `backend = "jsonl"`, `fsync_on_append = true`, with `data_dir` absent, so JSONL sessions resolve under `<DataRoot>/local/sessions/{id}/data/` (`~/.rcode/local/sessions/{id}/data/` under the default root; `STR-API-02`, `STR-ACC-04`, `CTR-INV-07`). The `data_store` extension has no `shared_dir`/`local_dir` configuration fields and consumes the registered `DataRoot`. A user TOML file setting `session_store.backend = "memory"` and/or `fsync_on_append = false` overrides the preset defaults while omitted fields retain them, and a TOML-supplied `session_store.data_dir` is honored because the preset layer omits it; `RCODE__SESSION_STORE__BACKEND` / `RCODE__SESSION_STORE__FSYNC_ON_APPEND` environment overrides (default `RCODE__` prefix) win over both preset defaults and TOML (`CFG-API-02`, `CFG-ACC-08`). No `data_store.*` directory override exists; user TOML or `RCODE__*` cannot configure roots, which are selected only by the bootstrap `DataRoot` selector (`PROTO-API-15`).
- **`PDMN-ACC-05`**: The bootstrap passes exactly `Duration::from_secs(30)` to `EngineBuilder::with_drain_timeout` and exactly `Duration::from_secs(5)` to `EngineBuilder::with_shutdown_timeout` (`CORE-API-02`, `CTR-INV-02`). The 30,000ms drain timeout is a dedicated absolute deadline sampled once before `StopIngress` and bounds all three `quiesce` phases plus owner-local finalization inside them; the 5,000ms shutdown timeout bounds only the post-cancel ordinary `run`-task drain. If drain expires, remaining phases are skipped, the run-phase error is `CoreError::Timeout { operation: "graceful drain" }`, and the 5,000ms post-cancel run-task drain applies; no global lifecycle commit occurs (`CORE-API-09`).
- **`PDMN-ACC-06`**: Startup performs no global lifecycle load or restore; no RPC request is admitted before `init`/`post_init` completes. A graceful clean exit runs exactly one `quiesce` pass (`StopIngress` → `DrainProducers` → `DrainObservers`), performs owner-local persistence inside `quiesce`, and exits after reverse-topological `shutdown` and listener cleanup. A fatal run error/panic or forced cancellation skips graceful drain; a drain timeout or `quiesce` error aborts remaining drain and is reported; a startup failure tears down any bound listener. No global lifecycle generation is read, created, or published, and interrupted turns or children are not automatically replayed (`CORE-API-09`, `CORE-API-02`).
- **`PDMN-ACC-07`**: Bootstrap `DataRoot` tests cover both standard CLI forms (`--data-dir <path>` and `--data-dir=<path>`), priority `--data-dir` > `RCODE_DATA_DIR` > injected root service > home `~/.rcode`, `~` expansion using the actual home, empty `RCODE_DATA_DIR` as absent, relative or empty explicit input failure with no cwd fallback, registration on root `Services` before `prepare_source_inputs` and without overwriting an existing injected root, restart-lifetime immutability, and selector isolation: `RCODE_CONFIG`/`RCODE__CONFIG_LOADER__PATH` still select the config file independently, `RCODE_DATA_DIR` is never merged as a config override, no new TOML key selects the root, the default config file is `<DataRoot>/shared/config.toml`, and `rcode-data-store` exposes the same root through `data_root()` with no `shared_dir`/`local_dir` settings (`PROTO-API-15`, `CFG-API-01`).

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `PDMN-DEC-01` | Default `[frontend.daemon]` transport to `TcpLoopback` rather than `StdioNdjson` | Default `StdioNdjson` | Safe by default in interactive shells, background supervisors, and hybrid CLI+daemon compositions without accidentally seizing `stdin`/`stdout`. |
