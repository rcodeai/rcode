# Chatbot Preset Specification (`rcode-chatbot`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `PBOT`

## Purpose

Pre-composed interactive multi-session CLI/TUI agent binary (`presets/chatbot/`) assembling the core microkernel with official runtime, storage, LLM provider, tool execution, live config reload, interactive CLI frontend, observability extensions, and the shared `rcode-data-store` extension providing shared/local global data roots and the root `DataStore` service into a single static native binary (`DIR-INV-03`, `PRE-INV-01..05`).

## Responsibilities

- Compose the interactive agent extension set in `Cargo.toml` and auto-discover them at build time via `rcode-build` (`build.rs`), including `rcode-data-store` (`PROTO-API-15`).
- Configure cooperative OS signal handling (`SIGTERM` → graceful shutdown intent; `SIGINT` → `HOOK_SIGNAL_INTERRUPT` before falling back to graceful shutdown, `PRE-INV-03`, `CORE-API-08`, `CORE-API-03`).
- Expose an opt-in `tui` feature forwarding to `rcode-frontend-cli/tui` (`default = []`).
- Supply the lower-priority preset-defaults configuration layer through the `rcode-config-loader`-owned `PresetDefaults` startup service (`CFG-API-06`): `session_store` JSONL with `fsync_on_append = true` and omitted `data_dir`, leaving user TOML/environment overrides authoritative (`CFG-API-02`, `STR-API-02`). The preset adds no `data_store` override; `rcode-data-store` owns its defaults and restart-required directory settings.
- Run the full `Engine` lifecycle (`init` → `run` → guaranteed `shutdown`, `CTR-INV-02`) with graceful drain configured by a 30,000ms `with_drain_timeout` and a separate 5,000ms `with_shutdown_timeout` (`CORE-API-02`, `CORE-API-09`). There is no global lifecycle capture, startup restore, or automatic replay.

## Public Contract

### `PBOT-API-01`: Composed Extensions & Features

- **Core**: `rcode-core`
- **Build Dependency**: `rcode-build`
- **Data Store**: `rcode-data-store` (discovered), owning the single root `Arc<dyn DataStore>` service and the `data_store` configuration (`shared_dir` default `~/.rcode/shared`, `local_dir` default `~/.rcode/local`, restart-required; `PROTO-API-15`, `extensions/data_store/spec.md`).
- **Default Composed Extensions (auto-discovered)**:
  - `rcode-agent-runtime`
  - `rcode-session-store`
  - `rcode-data-store`
  - `rcode-llm-providers` (default providers: `openai`, `anthropic`, `openai-compat`)
  - `rcode-llm-balancer`
  - `rcode-tool-runtime`
  - `rcode-config-loader`
  - `rcode-config-command`
  - `rcode-context-management` (`CTX-API-01`)
  - `rcode-provider-command`
  - `rcode-frontend-cli` (default CLI mode; TUI gated behind `tui` feature)
  - `rcode-observability`
  - `rcode-vault` (replace after discovery with the preset's injected home before `build`, `VEX-API-01`; first access only, no startup storage probe)
- **Cargo Features**:
  - `default = []`
  - `tui = ["rcode-frontend-cli/tui"]`

### `PBOT-API-02`: Configuration & Entry/Exit Behavior

- **Config Lookup**: Delegated to `rcode-config-loader` (`CFG-API-01`, `CFG-API-02`): `RCODE_CONFIG` selects the active file (falling back to `~/.rcode/shared/config.toml`, auto-created with a comment-only template on startup if absent), and layers merge as built-in extension defaults < preset defaults < TOML file < preset overrides < `RCODE__*` environment overrides < runtime session/agent overrides. Under the default `RCODE__` prefix, a matching `RCODE__SESSION_STORE__*` override wins over the preset- and file-supplied values (`CFG-API-02`).
- **Data Store Config**: The `"data_store"` section is read by `rcode-data-store` (`extensions/data_store/spec.md`, `PROTO-API-15`). `shared_dir` defaults to `~/.rcode/shared` and `local_dir` defaults to `~/.rcode/local`, resolved through the injected home and core `Path`/`ExpandHome` rules (`CTR-API-05`); both are restart-required. User TOML and `RCODE__*` overrides follow the normal layer order. Shared/local global namespace data and extension data roots belong exclusively to `rcode-data-store`; session small data belongs exclusively to the session's `SessionStore`/`SessionLease` (`PROTO-API-06`, `extensions/session_store/spec.md`). The preset supplies no `data_store` preset-default value and does not migrate data between directories (`CORE-API-07`).
- **Preset Defaults**: Immediately after `build()` and before `Engine::init`, registers exactly one `rcode-config-loader`-owned `PresetDefaults` service (`CFG-API-06`) on `engine.root_scope()` whose document supplies only `{"session_store":{"backend":"jsonl","fsync_on_append":true}}`. `data_dir` remains absent, so `rcode-session-store` resolves each JSONL session under the `STR-API-02` injected-home default `~/.rcode/local/sessions/{id}/data/` (`STR-ACC-04`). The preset does not use the higher-priority `with_initial_config` preset-overrides layer for these values, so a user TOML file or `RCODE__*` override wins (`CFG-API-02`).
- **Operation Identity**: Before any trusted frontend admits operations, the preset MUST register exactly one `OperationIdIssuer` in root `Services`. Every trusted frontend issues operation IDs through this shared process-wide issuer before action admission; operation owners propagate the received identity (`CTR-API-02`, `PROTO-API-12`).
- Caller-bound `/config` uses the same issuer from Loader, not the frontend, and returns the exact owner ID only for admitted mutations (`PROTO-API-12`).
- **Entry**: Dispatch the private managed shell worker entry (`TOOL-API-04`) before runtime, signals, configuration, or Engine initialization. Normal startup initializes the Tokio multi-thread runtime, builds `EngineBuilder::new().with_registry(build_generated_registry()?)?` (propagating the generated registry `CoreResult` before `with_registry`, `BLD-API-02`, `CORE-API-02`), applies `.with_drain_timeout(Duration::from_secs(30))` and `.with_shutdown_timeout(Duration::from_secs(5))`, calls `.build()?`, registers the `PresetDefaults` service on `engine.root_scope()` (`CFG-API-06`), attaches the signal handler task (`SIGTERM` / `SIGINT` via `HOOK_SIGNAL_INTERRUPT`), and runs `engine.run_lifecycle()`. Explicitly select the registered configuration Loader as the source coordinator before build (`CORE-API-02`). `Engine::init` performs no global lifecycle load or restore; `Initialized` follows `post_init`, and `run` and CLI admission start only after successful initialization (`CORE-API-09`). Discovery of `rcode-data-store` registers its root service during `init` and activates its configured directories in `post_init`; no preset seed service is required.
- **Exit**: Graceful `/exit`, EOF, `SIGTERM`, or idle `Ctrl+C` requests graceful shutdown intent (`request_shutdown`), not immediate work cancellation. Shutdown first samples the 30,000ms drain deadline and runs `StopIngress` → `DrainProducers` → `DrainObservers` once in core order, allowing extensions to perform owner-local persistence in `quiesce` after their ordering obligations; it does not capture or commit global lifecycle state. The engine then force-cancels the root work token, drains remaining `run` tasks under the separate 5,000ms shutdown timeout, and runs reverse-topological `shutdown`. A natural clean exit of all run tasks follows the same graceful path. Exits with code `0` only when graceful drain and reverse shutdown succeed; exits non-zero with a concise error on startup/config/drain/shutdown failure. If drain expires, remaining phases are skipped, the run-phase error is `CoreError::Timeout { operation: "graceful drain" }`, and work is force-cancelled before the 5,000ms post-cancel run-task drain; a `quiesce` error aborts remaining drain and is reported. A fatal run error/panic or forced work cancellation skips graceful drain (`CORE-API-09`).

## What It MUST NOT Do

- **`PBOT-EXC-01`**: MUST NOT contain reusable domain, LLM, tool, UI, storage, directory, or persistence logic (`PRE-EXC-02`). The preset only selects composed extensions and shared timeouts; `rcode-data-store` owns the `DataStore` implementation and its configuration.
- **`PBOT-EXC-02`**: MUST NOT belong to root `[workspace] members` (`PRE-EXC-01`).
- **`PBOT-EXC-03`**: MUST NOT link native OpenSSL or dynamic plugins (`DIR-EXC-03`, `PRE-INV-05`).

## Dependencies & Configuration

- **Dependencies**: Listed in `PBOT-API-01` plus `tokio` (`rt-multi-thread`, `macros`, `signal`).
- **Test-Only Dependencies** (`[dev-dependencies]`): `rcode-protocol` and `tempfile` 3 (`CTR-INV-07`) declared directly and used only by the preset's integration tests (never by `src/main.rs` or the release build; the tests reference `LlmProvider`, `ProviderRegistry`, `SessionStore`/`SessionLease`, `DataStore`, and event topics/payloads directly). These MUST NOT appear under `[dependencies]` beyond the production composition, MUST NOT change production features or composition, and use the already-declared production `tokio` runtime and features.
- **Configuration**: Standard config namespaces (`agent_runtime`, `session_store`, `data_store`, `vault` (`VEX-API-03`), `llm_providers`, `tool_runtime`, `shell`, `config_loader`, `frontend` for shared status templates (`PROTO-API-09`), `frontend.cli` for CLI-specific settings (`CLI-API-02`), `observability`, plus any user extension namespaces) in `~/.rcode/shared/config.toml` (or the file selected by `RCODE_CONFIG`). No global lifecycle state store exists.
- **Status**: The data-store component's own status is owned by `extensions/data_store/spec.md`; this preset specification defines composition only and does not approve that component.

## Acceptance / Verification

- **`PBOT-ACC-01`**: `cargo build --release` inside `presets/chatbot/` produces a single static binary with zero OpenSSL/dynamic-plugin dependencies (`cargo tree` check).
- **`PBOT-ACC-02`**: Adding a user extension crate to `Cargo.toml` auto-registers it via `build.rs` with zero changes to `src/main.rs` or any other crate (`DIR-INV-04`). The discovered `rcode-data-store` remains the single root `DataStore` owner, and adding a user extension neither requires preset changes nor replaces that service (`PROTO-API-15`).
- **`PBOT-ACC-03`**: `--features tui` compiles cleanly with TUI support while default build excludes TUI crates; `SIGINT` during an active turn cancels only the turn via `HOOK_SIGNAL_INTERRUPT`, and `SIGINT` while idle shuts down cleanly.
- **`PBOT-ACC-04`**: With `RCODE_CONFIG` unset, an empty/absent `~/.rcode/shared/config.toml` (auto-created with a comment-only template on startup when missing), and no `RCODE__*` override, startup succeeds and the effective `session_store` is exactly `backend = "jsonl"`, `fsync_on_append = true`, with `data_dir` absent, so JSONL sessions resolve under `~/.rcode/local/sessions/{id}/data/` through the injected home reader (`STR-API-02`, `STR-ACC-04`, `CTR-INV-07`). The effective `data_store` uses its component defaults `shared_dir = ~/.rcode/shared` and `local_dir = ~/.rcode/local`. A user TOML file setting `session_store.backend = "memory"` and/or `fsync_on_append = false` overrides the preset defaults while omitted fields retain them, and a TOML-supplied `session_store.data_dir` is honored because the preset layer omits it; `RCODE__SESSION_STORE__BACKEND` / `RCODE__SESSION_STORE__FSYNC_ON_APPEND` environment overrides (default `RCODE__` prefix) win over both preset defaults and TOML (`CFG-API-02`, `CFG-ACC-08`). A user TOML or `RCODE__*` `data_store` directory override is validated and reported restart-required rather than applied live (`CORE-API-07`, `PROTO-API-15`).
- **`PBOT-ACC-05`**: The bootstrap passes exactly `Duration::from_secs(30)` to `EngineBuilder::with_drain_timeout` and exactly `Duration::from_secs(5)` to `EngineBuilder::with_shutdown_timeout` (`CORE-API-02`, `CTR-INV-02`). The 30,000ms drain timeout is a dedicated absolute deadline sampled once before `StopIngress` and bounds all three `quiesce` phases plus owner-local finalization inside them; the 5,000ms shutdown timeout bounds only the post-cancel ordinary `run`-task drain. If drain expires, remaining phases are skipped, the run-phase error is `CoreError::Timeout { operation: "graceful drain" }`, and the 5,000ms post-cancel run-task drain applies; no global lifecycle commit occurs (`CORE-API-09`).
- **`PBOT-ACC-06`**: Startup performs no global lifecycle load or restore; `run` and CLI admission start after successful `init`/`post_init`. A graceful clean exit runs exactly one `quiesce` pass (`StopIngress` → `DrainProducers` → `DrainObservers`), performs owner-local persistence inside `quiesce`, and exits after reverse-topological `shutdown`. A fatal run error/panic or forced cancellation skips graceful drain; a drain timeout or `quiesce` error aborts remaining drain and is reported. No global lifecycle generation is read, created, or published, and interrupted turns or children are not automatically replayed (`CORE-API-09`, `CORE-API-02`).
- **`PBOT-ACC-07`**: Integration test 1 under `presets/chatbot/tests/` (one `#[tokio::test]` scenario) composes the real `rcode-agent-runtime` and `rcode-session-store` extensions and drives one `rcode-agent-runtime` turn end to end through the real JSONL `SessionStore` and the turn's real `SessionLease` (`AGT-API-07`, `PROTO-API-06`, `STR-API-05`). The test registers `ProviderRegistry` with a test-local mock `rcode_protocol::LlmProvider` returning canned content (no real network); it supplies the complete `agent_runtime` document and the required `session_store` document (`backend = "jsonl"`, `fsync_on_append = true`, explicit `data_dir` = one unique `tempfile::TempDir`) only through `EngineBuilder::with_initial_config`, so no `rcode-config-loader`, `RCODE_CONFIG`, `~/.rcode/shared/config.toml`, `RCODE__*`, or home-directory lookup participates, and the production bootstrap (`PBOT-API-02`) is unchanged. It publishes one `session.turn.submitted` for a pre-chosen valid `SessionId` with `auto_create_session = true`, synchronizes on the `session.turn.completed` envelope and non-timer channels/notifications rather than arbitrary sleeps (`CTR-INV-07`), and asserts the turn completes with `TurnCompletionStatus::Completed` and the canned content, exactly one user and one assistant message are appended as complete newline-terminated JSONL records under the temp root's `sessions/<session_id>/agents/<session_id>.agent-0.jsonl` (`STR-API-02`), and a real `SessionLease` acquired from the same `dyn SessionStore` after completion reads both messages, proving the turn released its lease; the test releases that lease before shutting the engine down through the normal lifecycle.
- **`PBOT-ACC-08`**: Integration test 2 under `presets/chatbot/tests/` (one `#[tokio::test]` scenario) verifies real CLI rendered-output/transcript exclusion and config/credential provenance against graceful-close persistence (`CLI-API-05`, `CTR-INV-06`, `PROTO-API-15`): it composes `FrontendCliExtension::with_io(...)` (injectable streams, no global stdio/env/cwd mutation, `CTR-INV-07`), `rcode-agent-runtime`, `rcode-session-store` (JSONL under a temp dir), `rcode-data-store` (`shared_dir` and `local_dir` under temp dirs), `rcode-observability`, and `rcode-config-loader`; registers a mock `LlmProvider` emitting a distinct rendered-output sentinel in streamed assistant output (plus optional `frontend.output.display` output); places an application-managed credential sentinel and raw config sentinel in the initial config; submits a user prompt (with optional secret-shaped permitted user input when enabled CLI file-backed history is exercised); drives graceful shutdown so extensions complete their own `quiesce` persistence; and inspects the persisted session directory and `data_store` roots to verify the rendered-output sentinel, application-managed credential sentinel, and raw config sentinel are absent from persisted state while user-authored messages remain verbatim in session history and only permitted local observability state uses `DataStore` (`PROTO-API-06`, `PROTO-API-15`).

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `PBOT-DEC-01` | Keep `tui` opt-in (`default = []`) | Enable TUI by default | Keeps default binary lean, fast-compiling, and friendly to minimal terminals and CI environments. |
