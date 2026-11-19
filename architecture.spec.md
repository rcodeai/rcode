# Architecture Specification

- **Status**: `Approved`
- **Tier**: `Architecture`
- **ID Prefix**: `ARCH`

## Purpose

Translate the immutable North Star in `core.spec.md` (`DIR-INV-01..05`, `DIR-EXC-01..04`) into a concrete, Rust-native, async microkernel architecture for `rcode`:

1. **Zero domain features in microkernel (`DIR-INV-01`)**: `core/` (`rcode-core`) provides only generic, domain-free async execution primitives: hierarchical `Scope` trees, `Services` (typed read-only capabilities), `HookRegistry` (typed `HookKey<P>` with explicit control flow and error-isolation policies), dual-semantic `EventBus` (reliable control vs. broadcast streaming), versioned atomic `ConfigStore`, and two-phase `Engine` orchestration. Core has no concept of sessions, conversations, LLMs, tools, or terminals.
2. **Zero mutual interference across features and hooks (`DIR-INV-02`)**: Extensions and hooks interact exclusively through typed, isolated contracts (`Services`, `HookKey<P>`, `EventTopic<T>`, and scoped local/inherited state). Adding, removing, or replacing an extension or hook requires zero changes to unrelated extensions and cannot silently corrupt sibling state.
3. **Cross-platform static compilation (`DIR-INV-03`)**: Compiles into a single self-contained native binary for Linux, macOS, and Windows using pure-Rust dependencies (`rustls`, native-API file watching, JSONL persistence) with zero dynamic plugin loading (`dlopen`) and zero native OpenSSL/C-runtime requirements.
4. **Zero-modification user extensibility (`DIR-INV-04`)**: Users author custom extensions, hooks, tools, LLM providers, frontends, or storage backends in `user_extensions/` or external crates (including crates.io) and compose them via `Cargo.toml` + `rcode-build` metadata discovery without editing `core/`, `protocol/`, or official `extensions/*`.
5. **First-class concurrency & runtime agility**: Native support for multiple concurrent sessions, hierarchical subagent execution trees with explicit context isolation, and atomic two-phase configuration hot reload.

## Layers & Boundaries

```text
┌─────────────────────────────────────────────────────────────────────────┐
│  Binary Entry — presets/<name>/ (standalone Cargo crate + build.rs)     │  User / preset composition
│  - Uses build_support/ (rcode-build) as [build-dependencies]            │
├─────────────────────────────────────────────────────────────────────────┤
│  Extensions — extensions/* & user_extensions/* (parallel crates)        │  All domain & I/O logic
│  - extensions/agent_runtime/    (rcode-agent-runtime)                   │  Multi-session + AgentLoop + Subagents
│  - extensions/session_store/    (rcode-session-store)                   │  Memory / JSONL multi-context store
│  - extensions/llm_providers/    (rcode-llm-providers)                   │  rustls LLM adapters (feature-gated)
│  - extensions/tool_runtime/     (rcode-tool-runtime)                    │  Tool validation, sandbox, batch exec
│  - extensions/config_loader/    (rcode-config-loader)                   │  TOML/Env loader & hot reload driver
│  - extensions/frontend_cli/     (rcode-frontend-cli)                    │  Interactive multi-session CLI/TUI
│  - extensions/frontend_daemon/  (rcode-frontend-daemon)                 │  Headless multi-session IPC/RPC/cron
│  - extensions/observability/    (rcode-observability)                   │  Read-only tracing & telemetry
│  - user_extensions/<name>/      (user custom crates)                    │  Custom hooks, tools, providers, etc.
├─────────────────────────────────────────────────────────────────────────┤
│  Protocol — protocol/ (rcode-protocol) & feature *-contract crates      │  Shared domain DTOs & service traits
│  - Core frozen DTOs (with `extra` extension slots), service traits      │
│    (ToolRegistry, ToolExecutor, ProviderRegistry, SessionStore,         │
│    SessionController, SubagentSpawner, MetricsReader) & canonical keys  │
│  - Independent features MAY ship thin `*-contract` crates (zero core/   │
│    protocol edits required to expose new hooks, topics, or services)    │
├─────────────────────────────────────────────────────────────────────────┤
│  Core — core/ (rcode-core)                                              │  Pure async microkernel
│  - Hierarchical Scope tree (Services, local/inherited State, Cancel)    │
│  - Engine (DAG init → concurrent JoinSet run → reverse shutdown)        │
│  - Typed HookRegistry, dual-semantic EventBus, atomic ConfigStore       │
└─────────────────────────────────────────────────────────────────────────┘
```

- **Build Support (`build_support/`, `rcode-build`)**: Standalone build-dependency crate invoked by `presets/<name>/build.rs`. Inspects Cargo dependency metadata (`[package.metadata.rcode]`) via `cargo metadata` and emits deterministic static registration code included via `include!`. Never linked into runtime binaries.
- **Core (`core/`, `rcode-core`)**: Pure async microkernel (`CORE-API-01..08`). Zero I/O, zero UI, zero domain concepts, zero references to any extension (`CORE-EXC-01..06`).
- **Protocol (`protocol/`, `rcode-protocol`) & Feature Contract Crates (`*-contract`)**: `rcode-protocol` is the thin, zero-I/O shared core domain contract crate (`PROTO-API-01..07`) owning core identifiers, extensible DTOs (`extra` slots), shared service trait/registry contracts, and canonical `StateKey`/`HookKey`/`EventTopic` constants without implementing `Extension` (`PROTO-EXC-01..04`). New independent features (official or user-authored) MAY additionally ship their own thin, zero-I/O `*-contract` crate declaring namespaced `StateKey`/`HookKey`/`EventTopic`/service traits so sibling features and hooks can interoperate without modifying `protocol/` or `contracts.spec.md` (`ARCH-INV-04`, `ARCH-DEC-09`).
- **Extensions (`extensions/*`, `user_extensions/*`)**: Independent crates implementing `Extension` (`CORE-API-01`), depending only on `rcode-core`, `rcode-protocol`, and optional pure `*-contract` crates (never sibling implementation extensions). Multiple frontends, providers, tools, stores, and hooks can coexist without interfering with one another.
- **Presets (`presets/<name>/`)**: Standalone Cargo projects outside the root workspace that select a subset of extensions in `Cargo.toml`, invoke `rcode-build` in `build.rs`, optionally register or replace extensions programmatically, and run `Engine`. Users may either add dependencies to a custom preset crate (zero edits to upstream preset files) or modify their own preset's `Cargo.toml`.

## Dependency Rules

- **`ARCH-INV-01` (Core Purity)**: `core/` (`rcode-core`) MUST contain zero domain concepts (sessions, agents, LLMs, tools, CLI, files, HTTP), zero I/O, and zero dependencies on `protocol/`, `extensions/*`, `user_extensions/*`, `presets/*`, or `build_support/`.
- **`ARCH-INV-02` (Strict Downward Dependencies)**: Runtime dependencies flow strictly downward:
  `presets/*` → `extensions/*` / `user_extensions/*` → `protocol/` & optional pure `*-contract` crates → `core/`.
  `build_support/` (`rcode-build`) is a `[build-dependencies]` crate used only by `presets/*` (or user binary crates) and has zero runtime dependency on `core/` or extensions. Implementation extensions MUST NEVER depend on another implementation extension's crate or internal modules (`EXT-INV-03`); cross-feature contracts live strictly in `rcode-protocol` or a dedicated zero-I/O `*-contract` crate (`ARCH-DEC-09`).
- **`ARCH-INV-03` (Static Compile-Time Composition)**: All extensions are statically linked into the final binary via `rcode-build` codegen (`include!`) and/or explicit `EngineBuilder::register` / `replace` calls. Dynamic library loading (`dlopen` / `.so` / `.dylib` / `.dll`) and external runtime interpreters are strictly prohibited (`DIR-EXC-03`).
- **`ARCH-INV-04` (Non-Invasive Extensibility)**: Adding, removing, or replacing any extension, hook, tool, LLM provider, storage backend, frontend, or brand-new feature domain (including its own hooks/topics/services via a `*-contract` crate) MUST require zero modifications to `core/`, `protocol/`, `contracts.spec.md`, or unrelated `extensions/*` (`DIR-INV-04`, `DIR-EXC-01`).
- **`ARCH-INV-05` (Hierarchical Isolation)**: Multi-session concurrency and subagent trees MUST execute in isolated child `Scope` instances derived from the root `Scope` (`CTR-INV-03`), ensuring per-session/per-agent state separation, monotonic permission narrowing, and scoped cancellation propagation.

## Composition / Extension Model

- **Workspace Topology**: The root Cargo `[workspace]` manages `core/`, `build_support/`, `protocol/`, `extensions/*`, and `user_extensions/*`. Each `presets/<name>/` is a standalone Cargo project outside the root `[workspace]` (`CTR-INV-05`).
- **Discovery & Static Registration (`rcode-build`)**:
  - Every discoverable extension crate declares `[package.metadata.rcode]` in its `Cargo.toml` with a factory entry path (defaulting to `create_extension`) matching `fn() -> rcode_core::CoreResult<Arc<dyn rcode_core::Extension>>` (`BLD-API-01`).
  - A preset's `build.rs` calls `rcode_build::generate_registry()`, which inspects resolved direct dependencies via offline locked `cargo metadata` (honoring active Cargo features and target platform, covering workspace path crates, local path crates, and external crates.io packages uniformly) and emits `generated_registry.rs` into `OUT_DIR`.
  - `presets/<name>/src/main.rs` passes the generated registry into `EngineBuilder::with_registry(...)` and MAY add or override extensions explicitly via `EngineBuilder::register(...)` / `EngineBuilder::replace(...)`.
- **Two-Phase Lifecycle Orchestration**:
  - **Phase 1 (`init`)**: `Engine` validates unique extension names, resolves hard dependencies (`depends_on()`) and soft ordering constraints (`after()`), rejects cycles (`CoreError::DependencyCycle`) and missing hard dependencies (`CoreError::MissingDependency`), and executes `init(&Scope)` strictly sequentially in topological order. All `Services`, `HookRegistry` handlers, and `EventBus` subscriptions are established before runtime execution starts. Once all extensions complete `init`, `Engine` executes one startup `HOOK_CONFIG_VALIDATE` pass across all registered validators before entering `Initialized`. If any `init` or startup validation fails, already-initialized extensions run `shutdown` in reverse order.
  - **Phase 2 (`run`)**: `Engine` launches all extensions' `run(Scope)` concurrently inside a supervised `tokio::task::JoinSet`. Extensions observe `scope.cancellation()` and coordinate via typed `HookKey<P>`, dual-semantic `EventTopic<T>`, `Services`, and scoped `State`.
  - **Phase 3 (`shutdown`)**: Triggered by graceful exit signal, explicit root shutdown request, or unrecoverable extension failure. Cancels the root `CancellationToken`, awaits draining tasks (bounded by shutdown timeout), and runs `shutdown(&Scope)` sequentially in reverse topological order.
- **Multi-Session & Subagent Model**:
  - Each session runs inside a child `Scope` (`Session Scope`) forked from the root `Scope`.
  - Each agent context (main agent or subagent) runs inside an `AgentContext Scope` forked from its parent session or parent agent `Scope`, executing the same homogeneous `AgentLoop`.
  - Each turn runs inside a `Turn Scope` that pins the current `Arc<ConfigSnapshot>` and owns a dedicated child `CancellationToken` (allowing single-turn interruption without terminating the session or process).
- **Hot Configuration Reload**:
  - `ConfigStore` in `rcode-core` holds an immutable versioned `Arc<ConfigSnapshot>` distributed via `watch` channel.
  - `config_loader` proposes candidate config trees; `ConfigStore` runs a two-phase transaction: (1) `FailFast` validation via `config.validate` hook across all interested extensions; (2) atomic snapshot swap + `config.reloaded` broadcast on success, or zero-mutation rollback + `config.reload.failed` event on validation error.

## Distribution & Success Criteria

### Distribution Models

1. **Microkernel & build crates**: `rcode-core`, `rcode-build`, and `rcode-protocol` published as reusable crates.
2. **Official orthogonal extensions**: `rcode-agent-runtime`, `rcode-session-store`, `rcode-llm-providers`, `rcode-tool-runtime`, `rcode-config-loader`, `rcode-frontend-cli`, `rcode-frontend-daemon`, and `rcode-observability` published as independently composable crates.
3. **Standalone preset binaries**: Pre-composed `presets/<name>/` projects ready for immediate `cargo build --release`.
4. **Template repository**: Users fork or depend on crates directly, adding custom extensions in `user_extensions/` or external crates with zero edits to upstream source.

### Success Criteria

- `core/` (`rcode-core`) remains under 1,500 lines of non-test Rust source (`CORE-INV-01`).
- Adding a custom hook, tool, LLM provider, frontend, storage backend, or new feature domain with its own hooks/events requires zero changes to `core/`, `protocol/`, or existing official extensions (`DIR-INV-04`).
- Multiple concurrent sessions and nested subagent trees execute simultaneously with zero cross-session/cross-agent state leakage.
- Live configuration edits either validate and apply atomically without tearing in-flight turns, or roll back cleanly without crashing active sessions.
- A single `cargo build --release` in any preset produces a self-contained static native binary with zero system OpenSSL or dynamic plugin dependencies (`DIR-INV-03`).

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `ARCH-DEC-01` | Establish `core.spec.md` (Tier 0) as immutable North Star above `architecture.spec.md` and `contracts.spec.md` | Embed direction informally inside `architecture.spec.md` | Prevents architectural drift and enforces hard governance gates (`DIR-INV-05`). |
| `ARCH-DEC-02` | Dedicated `build_support/` (`rcode-build`) build-dependency crate inspecting `[package.metadata.rcode]` via `cargo metadata` | Place `build.rs` inside `rcode-core` (impossible due to Cargo dependency cycles); `inventory`/`linkme` linker sections (fragile under LTO/`--gc-sections`/musl); proc-macro filesystem scanning | Eliminates circular dependencies, supports both workspace and external crates.io extensions uniformly, and guarantees 100% deterministic static linking across Linux/macOS/Windows. |
| `ARCH-DEC-03` | Root workspace manages `core/`, `build_support/`, `protocol/`, `extensions/*`, `user_extensions/*`; each `presets/<name>/` is a standalone Cargo project | Place all presets inside root `[workspace]` | Standalone presets select independent extension subsets, feature flags, and `build.rs` registration cleanly. |
| `ARCH-DEC-04` | Two-phase `Engine` lifecycle: topological sequential `init` (with `depends_on` + soft `after`), concurrent `JoinSet` `run`, reverse-topological `shutdown` with init-rollback | Sequential DAG `execute()` (deadlocks concurrent event loops); arbitrary registration order | Guarantees deterministic capability/hook/subscription setup before any event fires while supporting concurrent frontends, multi-session loops, and headless daemons. |
| `ARCH-DEC-05` | Native async-first microkernel powered by `tokio` with hierarchical `Scope` tree (`Services` + local/inherited `State` + child `CancellationToken`) | Flat global `&Context` blackboard; synchronous threads | Single minimal domain-free abstraction natively supports multi-session isolation, nested subagent trees, scoped event filtering, and hierarchical cancellation without putting domain concepts in `rcode-core`. |
| `ARCH-DEC-06` | Thin top-level `protocol/` (`rcode-protocol`) owning domain DTOs, service/registry traits, and typed `StateKey`/`HookKey`/`EventTopic` constants | Couple sibling extensions directly; push domain types into `rcode-core`; untyped string/JSON events | Keeps `rcode-core` 100% domain-free (`ARCH-INV-01`) while giving all extensions compile-time type safety and zero sibling coupling (`DIR-INV-02`). |
| `ARCH-DEC-07` | Decompose official extensions into 8 orthogonal crates (`agent_runtime`, `session_store`, `llm_providers`, `tool_runtime`, `config_loader`, `frontend_cli`, `frontend_daemon`, `observability`) | Keep monolithic 3-crate layout (`cli_interface`, `dialog_llm`, `tool_executor`) | Separates session/subagent orchestration from LLM wire protocols, storage, config hot reload, and multiple interchangeable frontends; eliminates `cli.*` leakage into headless daemons. |
| `ARCH-DEC-08` | Two-phase atomic `ConfigStore` (`config.validate` hook + `watch<Arc<ConfigSnapshot>>` swap + per-turn snapshot pinning) | Direct mutable global config; process restart required for config changes | Enables zero-downtime hot reload with all-or-nothing validation and zero mid-turn tearing across concurrent sessions and subagents. |
| `ARCH-DEC-09` | Layered contract ownership: freeze core agent protocol in `rcode-protocol` while allowing new independent features (official or user) to publish thin, zero-I/O `*-contract` crates with namespaced keys/hooks/topics | Force every future feature's hooks/topics/services into `protocol/` and `contracts.spec.md` | Preserves SSOT per feature domain while guaranteeing true zero-modification extensibility (`DIR-INV-04`) when adding brand-new feature domains and hooks targeting them. |
