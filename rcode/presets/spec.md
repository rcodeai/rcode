# Presets Directory Specification

- **Status**: `Approved`
- **Tier**: `Container`
- **ID Prefix**: `PRE`

## Purpose

Pre-composed, ready-to-run standalone binary templates under `presets/`. Users build them directly or copy a preset to compose custom extension subsets (including `user_extensions/*` or external crates.io extensions) into a single cross-platform static binary (`DIR-INV-03`, `DIR-INV-04`). Every standard preset composes the `rcode-checkpoint-support` backend so the checkpoint backend and graceful checkpoint path are mandatory, never optional add-ons.

## Structure & Naming Conventions

Each preset is a standalone, compilable Cargo project outside the root `[workspace]` (`CTR-INV-05`, `ARCH-DEC-03`):

```text
presets/
├── spec.md                   # This container specification
├── chatbot/                  # Interactive multi-session CLI/TUI agent
│   ├── Cargo.toml            # [build-dependencies] rcode-build; selected extensions + rcode-checkpoint-support
│   ├── build.rs              # Calls rcode_build::generate_registry()
│   ├── spec.md
│   ├── README.md
│   ├── src/main.rs
│   └── tests/                # Optional composition-level integration tests (CTR-INV-07)
├── daemon/                   # Headless multi-session background agent service
│   ├── Cargo.toml            # [build-dependencies] rcode-build; selected extensions + rcode-checkpoint-support
│   ├── build.rs
│   ├── spec.md
│   ├── README.md
│   └── src/main.rs
└── minimal/                  # Bare-bones template (rcode-core + checkpoint backend)
    ├── Cargo.toml            # rcode-core + rcode-checkpoint-support; zero discovered extensions
    ├── build.rs
    ├── spec.md
    ├── README.md
    └── src/main.rs
```

### Standard Presets

- **`chatbot`**: Composes `rcode-core` + `rcode-checkpoint-support` + `rcode-agent-runtime` + `rcode-session-store` + `rcode-vault` + `rcode-llm-providers` + `rcode-llm-balancer` + `rcode-tool-runtime` + `rcode-config-loader` + `rcode-config-command` + `rcode-provider-command` + `rcode-frontend-cli` + `rcode-observability` for interactive multi-session terminal/TUI work with subagents and hot config reload.
- **`daemon`**: Composes `rcode-core` + `rcode-checkpoint-support` + `rcode-agent-runtime` + `rcode-session-store` + `rcode-vault` + `rcode-llm-providers` + `rcode-llm-balancer` + `rcode-tool-runtime` + `rcode-config-loader` + `rcode-config-command` + `rcode-provider-command` + `rcode-frontend-daemon` + `rcode-observability` for headless multi-session RPC/IPC/scheduled automation.
- **`minimal`**: Composes `rcode-core` + `rcode-checkpoint-support` only (zero auto-discovered extensions) as a clean starting template for custom static binaries.

All three presets compose exactly one `CheckpointSupport` (`extensions/checkpoint_support/spec.md`, `CSP-API-01`). `chatbot` and `daemon` use discovery and inject the matching `CheckpointNamespace` on their built root before `init`; `minimal` excludes the package from discovery and explicitly registers the extension with its namespace.

### User Presets

Users MAY create custom presets under `presets/<name>/` (or anywhere outside this repository) following the exact same standalone Cargo project layout — achieving 100% zero edits to upstream files when composing custom extensions (`DIR-INV-04`). User presets follow the same checkpoint composition rules: exactly one composed durable backend (a selected extension or a composition-provided implementation), mandatory root participation, the 30,000ms/5,000ms timeout separation, and the `PRE-INV-03` quiescence/publisher-ownership discipline (external-first ingress stop, trusted internal drain window, final internal seal, and root-owned publisher stop/join or encapsulation). Multiple frontends (e.g., `frontend_cli` + `frontend_daemon`) MAY coexist in a single preset (when combined, `frontend_daemon` MUST use a non-stdio transport such as `TcpLoopback` or `UnixSocket` so it does not compete with `frontend_cli` for `stdin`/`stdout`).
When a preset composes `frontend_daemon`, its event-delivery and notification-subscription behavior is governed by `DMN-API-03`; composition or action initiation alone grants no event entitlement.

## Child Entry Requirements

- **`PRE-INV-01` (Standalone Project Layout)**: Each authored preset MUST be a standalone Cargo project at `presets/<name>/` containing `Cargo.toml`, `build.rs`, `src/main.rs`, `spec.md`, and `README.md`. A preset MAY additionally contain a `tests/` directory for composition-level integration tests. Test-only crates MUST be declared directly under `[dev-dependencies]`, MUST NOT be linked into the release binary, and MUST NOT change the production dependency, feature, or checkpoint composition. Such tests MUST follow `CTR-INV-07`: unique per-test temporary directories, no process-global environment or working-directory mutation, and event/channel/`CancellationToken` synchronization instead of arbitrary sleeps.
- **`PRE-INV-02` (Dependency Declaration)**: `Cargo.toml` MUST declare `rcode-core` under `[dependencies]`, `rcode-build` under `[build-dependencies]`, and zero or more auto-discovered extension crates (by path or registry). The three standard presets MUST also declare `rcode-checkpoint-support` under `[dependencies]`; a custom preset MUST explicitly select exactly one durable backend (`CTR-INV-08`), using an official, user-authored or external extension or a directly supplied backend. Exclude or disable competing providers; a linked crate alone is not a selection. Chatbot and daemon discover the checkpoint extension. Only minimal uses the `BLD-API-02` exclusion and explicitly registers it. Presets MUST NOT implement checkpoint storage, locking, generation publication, retention, or restore ordering inside the preset crate.
- **`PRE-INV-03` (Runtime Entry & Cooperative Signal Handling)**: `src/main.rs` MUST:
  1. Initialize the `tokio` runtime.
  2. Build `ExtensionRegistry` via `include!(concat!(env!("OUT_DIR"), "/generated_registry.rs"))` (optionally adding or overriding extensions programmatically via `EngineBuilder::register` / `EngineBuilder::replace`). Presets using the Loader select that trusted registered instance with `with_config_source_coordinator` before build.
  3. Ensure exactly one checkpoint backend is registered before `Engine::init` completes: the standard presets compose the extension and select a namespace as specified above, while a custom preset MAY select a backend extension under `CTR-INV-11` or register a composition-provided durable `dyn CheckpointBackend` implementation directly. Declare root checkpoint participation (`Stateless` for the current presets; a preset that owns persistent root `Scope` state MUST provide a root participant instead). Root participation is mandatory: there is no implicit default. Pass exactly 30,000ms to `EngineBuilder::with_checkpoint_preparation_timeout` and exactly 5,000ms to the separate `EngineBuilder::with_shutdown_timeout` (`CORE-API-02`, `CORE-API-09`, `CSP-API-01`).
  4. Wire OS termination signals centrally without racing with extensions:
     - `SIGTERM` (Unix) requests graceful shutdown intent via `root_scope.request_shutdown()`; it MUST NOT be treated as immediate work cancellation. Forced work cancellation is a distinct path and never replaces the graceful checkpoint flow (`CORE-API-03`, `CTR-INV-01`).
     - `SIGINT` (`Ctrl+C`) triggers `rcode_core::HOOK_SIGNAL_INTERRUPT` on `root_scope` (`CORE-API-08`); if hooks return `HookOutcome::Continue` (no extension consumed the interrupt), `main.rs` calls `root_scope.request_shutdown()`.
  5. Execute the full `Engine` lifecycle (`init` → `run` → guaranteed `shutdown`, `CTR-INV-02`). `Engine::init` validates and applies the newest complete checkpoint (if any) after `post_init` and before `Initialized`; `run` and all public admission start only after a successful restore (`CORE-INV-09`, `CTR-INV-08`). A missing backend (`CoreError::ServiceMissing`), undeclared root participation, namespace-lock conflict, or invalid/incompatible newest checkpoint is a terminal startup failure and MUST NOT be followed by `run`.
  6. A graceful or natural clean shutdown prepares and commits exactly one checkpoint before destructive shutdown. A fatal run error/panic or forced work cancellation skips checkpoint creation. The final atomic commit MUST NOT start after the preparation deadline; once started it is awaited to its real result even when total shutdown exceeds 30,000ms, and a partial generation is never published (`CSP-INV-04`).
  7. Use only the existing `CORE-API-09` quiescence phases; no preset adds a phase, an `EventBus` admission API, or an admission capability token. `StopIngress` closes external ingress first (listeners, terminal/TUI input, watchers, scheduler triggers) without waiting for already-admitted work. Trusted internal calls (turn submission, mailbox messages, controller/lifecycle calls, and manual config reloads) remain admitted throughout the global `DrainProducers` pass; each composed extension seals its final internal admission at the start of its `DrainObservers` callback; capture and checkpoint creation start only after admitted work has drained. `Stateless` root participation does not exempt a preset from publisher ownership: a preset whose own `src/main.rs` wiring owns event producers or publishers outside a registered extension MUST stop and join them before requesting graceful shutdown, or encapsulate them in a registered extension that declares the existing `after(consumer)` ordering and joins all producer/publish futures before returning from `DrainProducers`, because the root participant has no `quiesce` hook and capture cannot drain root-owned producers retroactively. The bus does not mechanically enforce this; a violating publisher can silently lose events even when `publish` returned `Ok`. The three standard presets own no such publishers.
- **`PRE-INV-04` (Composition Spec)**: Each preset's `spec.md` MUST document its composed extensions, default feature flags, configuration file lookup path, checkpoint dependency/namespace/registration, root participation, both timeout values, restore-before-admission behavior, and entry/exit behavior.
- **`PRE-INV-05` (Single-Binary Release)**: `cargo build --release` inside `presets/<name>/` MUST produce a single static native binary requiring zero external runtimes and zero system OpenSSL (`DIR-INV-03`, `CTR-INV-06`).

- **`PRE-INV-06` (Local composition)**: `presets/.local/` is reserved for generated projects (`BLD-API-03`), not authored presets subject to `PRE-INV-01`. Each variant reuses its source entrypoint, build script and explicit backend choice. Stock preset guarantees, including minimal’s empty discovery set, describe direct builds; local variants additionally compose user extensions.

## Exclusions (`MUST NOT`)

- **`PRE-EXC-01`**: Presets MUST NOT be listed in the root `Cargo.toml` `[workspace] members`.
- **`PRE-EXC-02`**: Presets MUST NOT contain reusable domain logic that belongs in `extensions/` or `user_extensions/`. Checkpoint storage, locking, generation publication, retention, manifest integrity, and restore ordering are not preset logic; the three standard presets only select the namespace and timeouts and register the shared backend, while a custom preset may configure a composition-provided durable backend without embedding its implementation in the preset crate.
- **`PRE-EXC-03`**: Presets MUST NOT rely on dynamic plugin loading or external runtime interpreters (`DIR-EXC-03`).

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `PRE-DEC-01` | Allow zero or more auto-discovered frontends/extensions per preset, with exactly one mandatory checkpoint backend, orchestrated by two-phase `Engine` | Require exactly one entry extension | Supports `minimal` (zero auto-discovered extensions plus the explicitly registered shared checkpoint backend), `daemon` (headless), and hybrid binaries combining CLI + daemon + custom hooks simultaneously. |
| `PRE-DEC-02` | Each preset runs a minimal `build.rs` delegating to `rcode-build` | Copy-pasting build codegen scripts per preset; putting `build.rs` in `rcode-core` | Keeps preset boilerplate to ~3 lines while preserving clean downward Cargo dependencies (`ARCH-INV-02`). |
| `PRE-DEC-03` | Route `SIGINT` through `rcode_core::HOOK_SIGNAL_INTERRUPT` from `main.rs` while mapping `SIGTERM` directly to `root_scope.request_shutdown()` (graceful shutdown intent, not work cancellation) | Let `main.rs` and `frontend_cli` independently install `tokio::signal::ctrl_c()` listeners; treat `request_shutdown()` as immediate work cancellation | Prevents process-wide `Ctrl+C` races between presets and interactive frontends while preserving two-tier turn-cancel vs. exit UX and keeping shutdown intent separate from work cancellation (`CTR-DEC-09`, `CORE-API-03`). |
| `PRE-DEC-04` | Each standard preset composes one `CheckpointSupport` extension that installs the backend with a preset-specific namespace and `CheckpointParticipation::Stateless` root participation; checkpoint preparation is 30,000ms and ordinary run-task drain is 5,000ms | Implicitly selected checkpoint namespace; one shared namespace across presets; reuse the shutdown timeout for checkpoint preparation | Keeps the mandatory backend explicit, prevents accidental cross-preset namespace sharing, and preserves independent failure semantics for checkpoint preparation vs. ordinary task drain (`CORE-API-02`, `CORE-API-09`, `CORE-API-10`, `CSP-API-01`, `CTR-API-02`, `CTR-INV-02`). |
