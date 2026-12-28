# Daemon Preset Specification (`rcode-daemon`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `PDMN`

## Purpose

Pre-composed headless multi-session background agent service binary (`presets/daemon/`) assembling the core microkernel with official runtime, storage, LLM provider, tool execution, live config reload, headless RPC/scheduled daemon frontend, observability extensions, and the shared file-backed checkpoint backend (`DIR-INV-03`, `PRE-INV-01..05`).

## Responsibilities

- Compose the headless daemon extension set in `Cargo.toml` (excluding interactive terminal crates), auto-discover them via `rcode-build` (`build.rs`), including the `CheckpointSupport` extension that installs the single file backend.
- Wire `SIGTERM` and `SIGINT` centrally (`SIGTERM` → graceful shutdown intent; `SIGINT` → `HOOK_SIGNAL_INTERRUPT` → graceful shutdown when unhandled, `PRE-INV-03`, `CORE-API-08`, `CORE-API-03`).
- Supply the lower-priority preset-defaults configuration layer through the `rcode-config-loader`-owned `PresetDefaults` startup service (`CFG-API-06`): `session_store` JSONL with `fsync_on_append = true` and omitted `data_dir`, leaving user TOML/environment overrides authoritative (`CFG-API-02`, `STR-API-02`).
- Register the `daemon` checkpoint namespace, declare `CheckpointParticipation::Stateless` root participation, and keep checkpoint preparation (30,000ms) separate from ordinary run-task drain (5,000ms) (`CORE-API-02`, `CORE-API-09`).
- Restore the newest complete checkpoint after `post_init` and before admitting any RPC request, and run the full `Engine` lifecycle (`init` → `run` → guaranteed `shutdown`, `CTR-INV-02`, `CORE-INV-09`) cleanly under supervisors, containers, or IDE stdio pipes.
- Delegate daemon action-result, operation-correlation/activity, and event-subscription behavior to `DMN-API-03`, `PROTO-API-12`, and `CTR-EVT-03`; the preset adds no receipt-based or implicit event-delivery semantics.

## Public Contract

### `PDMN-API-01`: Composed Extensions & Features

- **Core**: `rcode-core`
- **Build Dependency**: `rcode-build`
- **Checkpoint Namespace**: `daemon` (validated root service supplied before `init`, `CSP-API-01`).
- **Default Composed Extensions (auto-discovered)**:
  - `rcode-agent-runtime`
  - `rcode-session-store`
  - `rcode-llm-providers`
  - `rcode-llm-balancer`
  - `rcode-tool-runtime`
  - `rcode-config-loader`
  - `rcode-config-command`
  - `rcode-provider-command`
  - `rcode-checkpoint-support`
  - `rcode-frontend-daemon`
  - `rcode-observability`
  - `rcode-vault` (replace after discovery with the preset's injected home before `build`, `VEX-API-01`; first access only, no startup storage probe). On macOS allow the OS to request Keychain access for this executable; refusal must not change custody.
- **Cargo Features**:
  - `default = []`

### `PDMN-API-02`: Configuration & Entry/Exit Behavior

- **Config Lookup**: Delegated to `rcode-config-loader` (`CFG-API-01`, `CFG-API-02`): `RCODE_CONFIG` selects the active file (falling back to `~/.rcode/shared/config.toml`, auto-created with a comment-only template on startup if absent), and layers merge as built-in extension defaults < preset defaults < TOML file < preset overrides < `RCODE__*` environment overrides < runtime session/agent overrides. Default transport is `TcpLoopback { port: 7878 }` (`DMN-API-02`); `StdioNdjson` or `UnixSocket` is selected explicitly via config/env.
- **Checkpoint Config**: The optional `"checkpoint"` section is read by `rcode-checkpoint-support` (`CSP-API-02`). An absent section or absent field uses the built-in defaults: `directory` omitted (default `~/.rcode/local/checkpoints`, namespace root `~/.rcode/local/checkpoints/daemon`) and `retention = 3`. `checkpoint.directory` is restart-required and `retention` applies to the next commit; user TOML and `RCODE__*` overrides follow the normal layer order. The namespace is supplied by the explicit `CheckpointSupport` registration; a `checkpoint.namespace` TOML key is not part of the schema and is ignored. Restore always uses the current effective configuration and never applies a checkpointed configuration document; external data observed outside its participant's declared acceptance predicate at restore preflight fails closed rather than being overwritten (`CORE-INV-09`, `CSP-INV-07`, `CSP-API-06`).
- **Preset Defaults**: Immediately after `build()` and before `Engine::init`, registers exactly one `rcode-config-loader`-owned `PresetDefaults` service (`CFG-API-06`) on `engine.root_scope()` whose document supplies only `{"session_store":{"backend":"jsonl","fsync_on_append":true}}`. `data_dir` remains absent, so `rcode-session-store` resolves each JSONL session under the `STR-API-02` injected-home default `~/.rcode/local/sessions/{id}/data/` (`STR-ACC-04`). The preset does not use the higher-priority `with_initial_config` preset-overrides layer for these values, so a user TOML file or `RCODE__*` override wins (`CFG-API-02`).
- **Operation Identity**: Before any trusted frontend admits operations, the preset MUST register exactly one `OperationIdIssuer` in root `Services`. Every trusted frontend issues operation IDs through this shared process-wide issuer before action admission; operation owners propagate the received identity (`CTR-API-02`, `PROTO-API-12`).
- Caller-bound `/config` uses the same issuer from Loader, not the frontend, and returns the exact owner ID only for admitted mutations (`PROTO-API-12`).
- **Entry**: Dispatch the private managed shell worker entry (`TOOL-API-04`) before runtime, signals, configuration, or Engine initialization. Normal startup initializes the Tokio multi-thread runtime, builds `EngineBuilder::new().with_registry(build_generated_registry()?)?` (propagating the generated registry `CoreResult` before `with_registry`, `BLD-API-02`, `CORE-API-02`), applies `.with_root_checkpoint_participation(CheckpointParticipation::Stateless)` (mandatory; omitting it fails `build()`), `.with_checkpoint_preparation_timeout(Duration::from_secs(30))`, and `.with_shutdown_timeout(Duration::from_secs(5))`, calls `.build()?`, registers `CheckpointNamespace::new("daemon")?` on `engine.root_scope()` (`CSP-API-01`), registers the `PresetDefaults` service on `engine.root_scope()` (`CFG-API-06`), wires the signal handlers, and runs `engine.run_lifecycle()`. `Engine::init` performs the mandatory backend check, validates the newest complete generation, and prepares/applies restore after `post_init` and before `Initialized`; `run` and public RPC admission start only after a successful restore (`CORE-INV-09`). A listener MAY bind before `init` returns, but no RPC frame may be read or admitted, and a restore failure MUST tear the listener down without serving a request. A missing backend (`CoreError::ServiceMissing`), corrupt/incompatible newest generation, participant-set mismatch, or namespace-lock conflict is a terminal startup failure. Explicitly select the registered configuration Loader as the source coordinator before build (`CORE-API-02`).
- **Logging Discipline**: All logs target `stderr` or `observability.log_file` (`OBS-EXC-02`), keeping `stdout` strictly clean for optional `StdioNdjson` framing.
- **Exit**: Graceful `SIGTERM`/`SIGINT` requests shutdown intent (`request_shutdown`), not immediate work cancellation. Shutdown first stops ingress and drains in-flight responses/turns under the 30,000ms checkpoint preparation window, captures and stages one checkpoint, and awaits the atomic commit; only then is work cancelled, remaining run tasks drained under the separate 5,000ms shutdown timeout, and reverse-topological `shutdown` run (closing listeners, unlinking a created Unix socket, flushing `session_store`). Exits with code `0` only when checkpoint preparation/commit and reverse shutdown succeed; exits non-zero with a concise error on startup/config/restore/checkpoint failure. If preparation fails or expires before commit starts, no commit starts, the previous complete checkpoint remains authoritative, and the failure is reported; work is then force-cancelled and remaining run tasks drain under the separate 5,000ms shutdown timeout before reverse shutdown. Once commit starts, it is awaited to its real result even if an OS stall makes total shutdown exceed 30,000ms, and a partial checkpoint is never published (`CSP-INV-04`).

## What It MUST NOT Do

- **`PDMN-EXC-01`**: MUST NOT link `rcode-frontend-cli` or TUI dependencies by default (`PRE-DEC-01`).
- **`PDMN-EXC-02`**: MUST NOT contain reusable domain or RPC transport logic, or checkpoint storage/restore-ordering logic (`PRE-EXC-02`). The preset only selects the checkpoint namespace and timeouts and registers the shared backend.
- **`PDMN-EXC-03`**: MUST NOT belong to root `[workspace] members` (`PRE-EXC-01`) or link OpenSSL/dynamic plugins (`DIR-EXC-03`).

## Dependencies & Configuration

- **Dependencies**: Listed in `PDMN-API-01` plus `tokio` (`rt-multi-thread`, `macros`, `signal`).
- **Configuration**: Standard config namespaces (`agent_runtime`, `session_store`, `vault` (`VEX-API-03`), `llm_providers`, `tool_runtime`, `shell`, `config_loader`, `frontend` for shared status templates (`PROTO-API-09`), `frontend.daemon` for daemon-specific settings (`DMN-API-02`), `observability`, `checkpoint`, plus any user extension namespaces) in `~/.rcode/shared/config.toml` (or the file selected by `RCODE_CONFIG`). The `checkpoint` section is optional and defaults to `directory = ~/.rcode/local/checkpoints` with namespace root `~/.rcode/local/checkpoints/daemon` and `retention = 3` (`CSP-API-02`).
- **Status**: The checkpoint backend component's own status is owned by `extensions/checkpoint_support/spec.md`; this preset specification defines composition only and does not approve that component.

## Acceptance / Verification

- **`PDMN-ACC-01`**: `cargo build --release` inside `presets/daemon/` produces a single static headless binary with zero CLI/TUI/OpenSSL dependencies.
- **`PDMN-ACC-02`**: Daemon starts, answers `health` and multi-session `session.create` / `turn.submit` JSON-RPC calls, and shuts down cleanly on `SIGTERM` / `SIGINT` after committing the checkpoint and tearing down its listeners.
- **`PDMN-ACC-03`**: Adding a user extension crate to `Cargo.toml` auto-registers it with zero changes to `src/main.rs` or upstream crates (`DIR-INV-04`). The test starts from a fresh checkpoint namespace; adding or removing a `Participant` extension changes the declared participant set and makes an existing newest generation incompatible, so restore fails closed rather than skipping the new participant (`CORE-API-09`).
- **`PDMN-ACC-04`**: With `RCODE_CONFIG` unset, an empty/absent `~/.rcode/shared/config.toml` (auto-created with a comment-only template on startup when missing), and no `RCODE__*` override, startup succeeds and the effective `session_store` is exactly `backend = "jsonl"`, `fsync_on_append = true`, with `data_dir` absent, so JSONL sessions resolve under `~/.rcode/local/sessions/{id}/data/` through the injected home reader (`STR-API-02`, `STR-ACC-04`, `CTR-INV-07`). A user TOML file setting `session_store.backend = "memory"` and/or `fsync_on_append = false` overrides the preset defaults while omitted fields retain them, and a TOML-supplied `session_store.data_dir` is honored because the preset layer omits it; `RCODE__SESSION_STORE__BACKEND` / `RCODE__SESSION_STORE__FSYNC_ON_APPEND` environment overrides (default `RCODE__` prefix) win over both preset defaults and TOML (`CFG-API-02`, `CFG-ACC-08`).
- **`PDMN-ACC-05`**: The bootstrap passes exactly `Duration::from_secs(30)` to `EngineBuilder::with_checkpoint_preparation_timeout` and exactly `Duration::from_secs(5)` to `EngineBuilder::with_shutdown_timeout` (`CORE-API-02`, `CTR-INV-02`). The 30,000ms preparation window bounds admission stop, producer/observer drain, checkpoint capture, and staging, with one final pre-commit deadline check; the 5,000ms shutdown timeout bounds only the post-cancel ordinary run-task drain. If preparation expires before commit starts, no commit starts, the previous complete checkpoint remains authoritative, the failure is reported, and the 5,000ms post-cancel run-task drain applies. Once the atomic commit starts, the preset awaits its actual success or failure without timeout/cancellation even if total shutdown exceeds 30,000ms, and never publishes a partial checkpoint (`CSP-INV-04`).
- **`PDMN-ACC-06`**: With an empty checkpoint namespace, startup succeeds and a graceful clean exit commits one complete generation; the next start validates and applies the newest generation before `run`, and no RPC request is admitted before `init` returns. A second process using the same namespace and `checkpoint.directory` root fails startup with the namespace-lock error, while instances with distinct roots coexist. A missing backend, omitted root participation, corrupt/incompatible newest generation, or participant-set mismatch fails before `run` (build or startup) and tears down any bound listener; a fatal run error/panic or forced cancellation skips checkpoint creation and leaves the previous generation authoritative (`CORE-INV-09`, `CSP-ACC-02`, `CSP-ACC-06`).

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `PDMN-DEC-01` | Default `[frontend.daemon]` transport to `TcpLoopback` rather than `StdioNdjson` | Default `StdioNdjson` | Safe by default in interactive shells, background supervisors, and hybrid CLI+daemon compositions without accidentally seizing `stdin`/`stdout`. |
