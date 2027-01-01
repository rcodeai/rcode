# Presets Directory Specification

- **Status**: `Approved`
- **Tier**: `Container`
- **ID Prefix**: `PRE`

## Purpose

Pre-composed, ready-to-run standalone binary templates under `presets/`. Users build them directly or copy a preset to compose custom extension subsets (including `user_extensions/*` or external crates.io extensions) into a single cross-platform static binary (`DIR-INV-03`, `DIR-INV-04`). Standard presets run the core graceful drain lifecycle.

## Structure & Naming Conventions

Each preset is a standalone, compilable Cargo project outside the root `[workspace]` (`CTR-INV-05`, `ARCH-DEC-03`):

```text
presets/
├── spec.md                   # This container specification
├── chatbot/                  # Interactive multi-session CLI/TUI agent
│   ├── Cargo.toml            # [build-dependencies] rcode-build; selected extensions per PBOT-API-01
│   ├── build.rs              # Calls rcode_build::generate_registry()
│   ├── spec.md
│   ├── README.md
│   ├── src/main.rs
│   └── tests/                # Optional composition-level integration tests (CTR-INV-07)
├── daemon/                   # Headless multi-session background agent service
│   ├── Cargo.toml            # [build-dependencies] rcode-build; selected extensions per PDMN-API-01
│   ├── build.rs
│   ├── spec.md
│   ├── README.md
│   └── src/main.rs
└── minimal/                  # Bare-bones template (rcode-core only; zero extensions)
    ├── Cargo.toml            # rcode-core; zero auto-discovered extensions
    ├── build.rs
    ├── spec.md
    ├── README.md
    └── src/main.rs
```

### Standard Presets

- **`chatbot`**: Composes `rcode-core` plus the active direct extension dependencies specified by `PBOT-API-01` (`presets/chatbot/spec.md`) for interactive multi-session terminal/TUI work with subagents and hot config reload.
- **`daemon`**: Composes `rcode-core` plus the active direct extension dependencies specified by `PDMN-API-01` (`presets/daemon/spec.md`) for headless multi-session RPC/IPC/scheduled automation.
- **`minimal`**: Composes `rcode-core` only (zero auto-discovered extensions; `PMIN-API-01`, `presets/minimal/spec.md`) as a lean starting template for custom static binaries.

### User Presets

Users MAY create custom presets under `presets/<name>/` (or anywhere outside this repository) following the exact same standalone Cargo project layout — achieving 100% zero edits to upstream files when composing custom extensions (`DIR-INV-04`). User presets follow the same graceful drain and publisher-ownership discipline, the 30,000ms drain / 5,000ms shutdown timeout separation, and the `PRE-INV-03` quiescence rules (external-first ingress stop, trusted internal producer drain, final internal seal, and root-owned publisher stop/join or encapsulation). They compose `rcode-data-store` (or their own storage extensions) explicitly when they need shared global data or data roots; no composition configures global lifecycle capture or restore. Multiple frontends (e.g., `frontend_cli` + `frontend_daemon`) MAY coexist in a single preset (when combined, `frontend_daemon` MUST use a non-stdio transport such as `TcpLoopback` or `UnixSocket` so it does not compete with `frontend_cli` for `stdin`/`stdout`).
When a preset composes `frontend_daemon`, its event-delivery and notification-subscription behavior is governed by `DMN-API-03`; composition or action initiation alone grants no event entitlement.

## Child Entry Requirements

- **`PRE-INV-01` (Standalone Project Layout)**: Each authored preset MUST be a standalone Cargo project at `presets/<name>/` containing `Cargo.toml`, `build.rs`, `src/main.rs`, `spec.md`, and `README.md`. A preset MAY additionally contain a `tests/` directory for composition-level integration tests. Test-only crates MUST be declared directly under `[dev-dependencies]`, MUST NOT be linked into the release binary, and MUST NOT change the production dependency, feature, or graceful-drain composition. Such tests MUST follow `CTR-INV-07`: unique per-test temporary directories, no process-global environment or working-directory mutation, and event/channel/`CancellationToken` synchronization instead of arbitrary sleeps.
- **`PRE-INV-02` (Dependency Declaration)**: `Cargo.toml` MUST declare `rcode-core` under `[dependencies]`, `rcode-build` under `[build-dependencies]`, and zero or more auto-discovered extension crates (by path or registry). Each standard preset's active direct extension dependencies MUST match the composition list owned by its child spec exactly (`PBOT-API-01` for `chatbot`, `PDMN-API-01` for `daemon`, and `PMIN-API-01` for `minimal`); `minimal` declares no extension dependency. No global lifecycle storage provider, namespace, or mandatory recovery service is selected. Presets MUST NOT implement shared data storage, directory resolution, session storage, or lifecycle drain logic inside the preset crate.
- **`PRE-INV-03` (Runtime Entry & Cooperative Signal Handling)**: `src/main.rs` MUST:
  1. Initialize the `tokio` runtime.
  2. Build `ExtensionRegistry` via `include!(concat!(env!("OUT_DIR"), "/generated_registry.rs"))` (optionally adding or overriding extensions programmatically via `EngineBuilder::register` / `EngineBuilder::replace`). Presets using the Loader select that trusted registered instance with `with_config_source_coordinator` before build.
  3. Configure the engine with `.with_drain_timeout(Duration::from_secs(30))` and `.with_shutdown_timeout(Duration::from_secs(5))` (`CORE-API-02`, `CORE-API-09`). No preset registers or seeds global lifecycle storage state. For `chatbot` and `daemon` only, after `.build()` and before `PresetDefaults` registration and `Engine::init`/`run_lifecycle`, bootstrap calls `rcode_data_store::bootstrap_data_root` (`DST-API-05`) with the CLI, `RCODE_DATA_DIR`, pre-registered root and home facts. This resolves through the unchanged pure `PROTO-API-15` selector without overwriting an injected root, acquires exclusive lifetime ownership of the physical `DataRoot` before any root or config I/O, and registers `Arc<DataRoot>` when needed. Lock contention or acquisition failure fails startup immediately (non-zero exit, never warning-and-continue). Synchronous `main` owns the returned `Option<DataRootOwnership>` guard outside the Tokio runtime (passing a host-owned slot into async `run` if bootstrap runs there) and drops it only after reverse `shutdown`, signal-task completion and runtime shutdown/worker-thread join complete (`DST-API-05`). Stock `minimal` performs no bootstrap, acquires no root lock and performs no root I/O. `chatbot` and `daemon` rely on ordinary discovery to expose the root services of their selected extensions.
  4. Wire OS termination signals centrally without racing with extensions:
     - `SIGTERM` (Unix) requests graceful shutdown intent via `root_scope.request_shutdown()`; it MUST NOT be treated as immediate work cancellation. Forced work cancellation is a distinct path and never replaces graceful drain (`CORE-API-03`, `CTR-INV-01`).
     - `SIGINT` (`Ctrl+C`) triggers `rcode_core::HOOK_SIGNAL_INTERRUPT` on `root_scope` (`CORE-API-08`); if hooks return `HookOutcome::Continue` (no extension consumed the interrupt), `main.rs` calls `root_scope.request_shutdown()`.
  5. Execute the full `Engine` lifecycle (`init` → `run` → guaranteed `shutdown`, `CTR-INV-02`). Phase 1 ends at `Initialized` after `post_init`; there is no global lifecycle load or restore. `run` and all public admission start only after successful initialization (`CORE-API-02`, `CORE-API-09`), and no automatic replay occurs.
  6. A graceful signal or natural all-`Ok` run starts one graceful drain before destructive cancellation. The engine samples the 30,000ms `with_drain_timeout` deadline once and runs `StopIngress` → `DrainProducers` → `DrainObservers` in core order under that dedicated window; extensions perform any owner-local persistence inside `quiesce` after their ordering obligations, with no global lifecycle capture or cross-extension commit. The engine then force-cancels the root work token, drains remaining `run` tasks under the separate 5,000ms `with_shutdown_timeout`, and runs reverse-topological `shutdown`. A fatal run error/panic or forced work cancellation skips graceful drain. If the drain deadline expires, remaining phases are skipped and the run-phase error is `CoreError::Timeout { operation: "graceful drain" }`; a `quiesce` error aborts remaining drain and becomes the run-phase error. No global lifecycle state is captured, staged, or committed (`CORE-API-09`).
  7. Use only the existing `CORE-API-09` quiescence phases; no preset adds a phase, an `EventBus` admission API, or an admission capability token. `StopIngress` closes external ingress first (listeners, terminal/TUI input, watchers, scheduler triggers) without waiting for already-admitted work. Trusted internal calls (turn submission, mailbox messages, controller/lifecycle calls, and manual config reloads) remain admitted throughout `DrainProducers`; each extension seals its final internal admission at the start of `DrainObservers` and drains owned observers to empty. A publisher/caller during the drain window MUST be ordered before its consumer with an existing `after(consumer)` or `depends_on` edge and MUST join its producers and publication futures before returning from `DrainProducers` (`CTR-INV-02`). A preset whose own `src/main.rs` wiring owns event producers or publishers outside a registered extension MUST stop and join them before requesting graceful shutdown, or encapsulate them in a registered extension that declares the existing `after(consumer)` ordering and joins all producer/publish futures before returning from `DrainProducers`, because the root has no `quiesce` hook. The bus does not mechanically enforce this; a violating publisher can silently lose events even when `publish` returned `Ok`. The three standard presets own no such publishers.
- **`PRE-INV-04` (Composition Spec)**: Each preset's `spec.md` MUST document its composed extensions, default feature flags, configuration file lookup path, `data_store` composition when present (including the bootstrap-registered immutable `DataRoot` and fixed `shared`/`local` subtrees under `PROTO-API-15`, with no `data_store` configuration section or restart-required directory fields), its drain and shutdown timeout values, drain ordering and entry/exit behavior, and its no-global-lifecycle-restore behavior.
- **`PRE-INV-05` (Single-Binary Release)**: `cargo build --release` inside `presets/<name>/` MUST produce a single static native binary requiring zero external runtimes and zero system OpenSSL (`DIR-INV-03`, `CTR-INV-06`).

- **`PRE-INV-06` (Local composition)**: `presets/.local/` is reserved for generated projects (`BLD-API-03`), not authored presets subject to `PRE-INV-01`. Each variant reuses its source entrypoint, build script, and extension selection. Stock preset guarantees, including minimal’s empty discovery set, describe direct builds; local variants additionally compose user extensions.

- **Optional workspace trust composition**: Standard `chatbot` and `daemon` compose `rcode-workspace-trust` per `PBOT-API-01`/`PDMN-API-01`; `minimal` and custom minimal user presets MAY omit it (`WTR-API-01`, `WTC-API-01`, `DIR-INV-09`). `rcode-workspace-trust` (WTR) is the ONLY registrar of root `Arc<dyn WorkspaceTrustGate>` (`WTC-API-01`), `/trust` (`WTR-API-01`), and the `workspace_trust.instructions` provider (`WTR-API-02`); presets never register or emulate these services, and `config_loader` (present in both standard presets) supplies the workspace projections (`CFG-API-13`) gated by WTC. A host omitting WTR has no registered `WorkspaceTrustGate`: consumers treat workspace trust as disabled with NO project config overlays, project skills, project MCP servers, project instructions, or WTC-based effects — while global behavior, `/trust` unknown-command handling, and the Runtime's gate-absent `"none"` creation trust summary remain well-defined (`AGT-API-03`, `MCP-API-01`, `SKL-API-03`). Composition itself grants no trust permission; grants live only in WTR's DataStore-backed store (`WTR-API-01`).

## Exclusions (`MUST NOT`)

- **`PRE-EXC-01`**: Presets MUST NOT be listed in the root `Cargo.toml` `[workspace] members`.
- **`PRE-EXC-02`**: Presets MUST NOT contain reusable domain logic that belongs in `extensions/` or `user_extensions/`. Data storage, data-root and directory-layout resolution, session persistence, drain orchestration, and lifecycle behavior are not preset logic; the `chatbot` and `daemon` presets only select composed extensions, configure the shared timeouts, and pass bootstrap `DataRoot` selector inputs to `rcode-data-store`'s `bootstrap_data_root` helper (`DST-API-05`, `PROTO-API-15`) and retain the returned guard per `DST-API-05` host duty (`minimal` performs no bootstrap or root I/O); lock-file and OS-lock mechanics stay in `rcode-data-store`.
- **`PRE-EXC-03`**: Presets MUST NOT rely on dynamic plugin loading or external runtime interpreters (`DIR-EXC-03`).

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `PRE-DEC-01` | Allow zero or more auto-discovered frontends/extensions per preset, orchestrated by `Engine` (`PRE-INV-02`) | Require exactly one entry extension; give every preset a storage extension; require mandatory global recovery | Supports lean `minimal`, headless `daemon`, interactive `chatbot`, and hybrid binaries combining CLI + daemon + custom hooks simultaneously. |
| `PRE-DEC-02` | Each preset runs a minimal `build.rs` delegating to `rcode-build` | Copy-pasting build codegen scripts per preset; putting `build.rs` in `rcode-core` | Keeps preset boilerplate to ~3 lines while preserving clean downward Cargo dependencies (`ARCH-INV-02`). |
| `PRE-DEC-03` | Route `SIGINT` through `rcode_core::HOOK_SIGNAL_INTERRUPT` from `main.rs` while mapping `SIGTERM` directly to `root_scope.request_shutdown()` (graceful shutdown intent, not work cancellation) | Let `main.rs` and `frontend_cli` independently install `tokio::signal::ctrl_c()` listeners; treat `request_shutdown()` as immediate work cancellation | Prevents process-wide `Ctrl+C` races between presets and interactive frontends while preserving two-tier turn-cancel vs. exit UX and keeping shutdown intent separate from work cancellation (`CTR-DEC-09`, `CORE-API-03`). |
| `PRE-DEC-04` | `chatbot` and `daemon` follow `PRE-INV-02`; their composition bootstrap acquires exclusive lifetime physical `DataRoot` ownership and registers the immutable `DataRoot` (`PROTO-API-15`, `DST-API-05`) via `rcode-data-store` before `Engine::init` and retains the guard outside the Tokio runtime until after shutdown, surviving root work and runtime worker-thread join (`DST-API-05`), and `rcode-data-store` consumes that root without storage configuration or restart-required directory settings; all standard presets use a 30,000ms `with_drain_timeout` and a separate 5,000ms `with_shutdown_timeout`; `minimal` remains core-only with no bootstrap or root I/O | Implicit storage or directory selection in a preset; sharing one data configuration across presets; reusing the shutdown timeout for graceful drain; giving `minimal` a mandatory storage extension | Shared/local data ownership and root layout stay in `PROTO-API-15` and `rcode-data-store`, graceful drain remains independent of destructive cancellation, and `minimal` stays a minimal core template (`CORE-API-02`, `CORE-API-09`, `PROTO-API-15`, `CTR-INV-02`). |
