# Core Microkernel Specification (`rcode-core`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `CORE`

## Purpose

`rcode-core` is a minimal, pure-async microkernel providing domain-free execution primitives for extensible agents (`DIR-INV-01`, `DIR-INV-02`, `ARCH-INV-01`):

- Hierarchical `Scope` tree (`Services`, scoped local/inherited `State`, and hierarchical `CancellationToken`) supporting concurrent isolated execution trees without knowing what a "session" or "subagent" is.
- Typed `HookRegistry` (`HookKey<P>`, `HookOutcome`, `HookErrorPolicy`) ensuring deterministic ordering and failure isolation across extensions.
- Dual-semantic, scope-aware `EventBus` (`Reliable` backpressure vs. `Broadcast` read-only `Arc<T>`).
- Versioned, two-phase atomic `ConfigStore` with validation rollback and snapshot pinning.
- Two-phase `Engine` / `EngineBuilder` (topological `init` with rollback → concurrent `JoinSet` `run` → reverse-topological `shutdown`).

## Responsibilities

- Define the dyn-compatible async `Extension` trait (`CORE-API-01`) and `ExtensionRegistry` (`CORE-API-04`).
- Orchestrate deterministic topological `init`, concurrent supervised `run`, and guaranteed reverse-topological `shutdown` via `Engine` and `EngineBuilder` (`CORE-API-02`).
- Provide `Clone + Send + Sync + 'static` hierarchical `Scope` trees unifying access to `Services`, scoped `State`, `EventBus`, `HookRegistry`, `ConfigStore`, and child `CancellationToken`s (`CORE-API-03`).
- Provide strongly typed `HookRegistry` (`CORE-API-05`), dual-semantic `EventBus` (`CORE-API-06`), atomic versioned `ConfigStore` (`CORE-API-07`), and cooperative interrupt hook `HOOK_SIGNAL_INTERRUPT` (`CORE-API-08`).

## Public Contract

Cross-cutting types (`CoreError`, `CoreResult`, `StateKey<T>`, `HookKey<P>`, `HookOutcome`, `HookErrorPolicy`, `EventTopic<T>`, `DeliveryMode`, `EventEnvelope<T>`) are governed by `contracts.spec.md` (`CTR-ERR-01`, `CTR-API-01`, `CTR-EVT-01`, `CTR-HOOK-01`, `CTR-INV-01..04`) and implemented/exported by `rcode-core`.

### API Surface

- **`CORE-API-01` (`Extension` Trait)**: Dyn-compatible async trait implemented by all extensions. `name()` MUST be unique; `depends_on()` declares required extensions (missing → `CoreError::MissingDependency`); `after()` declares optional ordering hints (applied only when present, still checked for cycles).

```rust
// Spec: CORE-API-01
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

#[async_trait::async_trait]
pub trait Extension: Send + Sync {
    fn name(&self) -> &str;
    fn depends_on(&self) -> &[&str] { &[] }
    fn after(&self) -> &[&str] { &[] }
    async fn init(&self, scope: &Scope) -> CoreResult<()> { Ok(()) }
    async fn run(&self, scope: Scope) -> CoreResult<()> { Ok(()) }
    async fn shutdown(&self, scope: &Scope) -> CoreResult<()> { Ok(()) }
}
```

- **`CORE-API-02` (`Engine` & `EngineBuilder`)**: Validates unique names, missing hard dependencies, and combined dependency+`after` cycles on `build()`. Enforces lifecycle state transitions (`Created` → `Initialized` → `Running` → `ShutDown`, rejecting invalid transitions with `CoreError::InvalidLifecycleState`).

```rust
// Spec: CORE-API-02
pub struct EngineBuilder { /* ... */ }
impl EngineBuilder {
    pub fn new() -> Self;
    /// Merges extensions from `registry` into the builder, rejecting duplicate names (`CoreError::DuplicateExtension`).
    pub fn with_registry(self, registry: ExtensionRegistry) -> CoreResult<Self>;
    /// Registers an extension, rejecting duplicate names (`CoreError::DuplicateExtension`).
    pub fn register<E: Extension + 'static>(self, ext: E) -> CoreResult<Self>;
    pub fn register_arc(self, ext: std::sync::Arc<dyn Extension>) -> CoreResult<Self>;
    /// Registers or replaces an extension with the same `name()` (supports preset programmatic overrides).
    pub fn replace<E: Extension + 'static>(self, ext: E) -> Self;
    pub fn replace_arc(self, ext: std::sync::Arc<dyn Extension>) -> Self;
    pub fn with_initial_config(self, config: ConfigDocument) -> Self;
    pub fn with_shutdown_timeout(self, timeout: std::time::Duration) -> Self;
    pub fn build(self) -> CoreResult<Engine>;
}

pub struct Engine { /* ... */ }
impl Engine {
    /// Convenience full lifecycle: init() -> run() -> guaranteed shutdown().
    pub async fn run_lifecycle(&self) -> CoreResult<()>;
    /// Phase 1: topological sequential init followed by one startup `HOOK_CONFIG_VALIDATE` pass;
    /// rolls back initialized extensions in reverse order on any init or validation error.
    pub async fn init(&self) -> CoreResult<()>;
    pub async fn run(&self) -> CoreResult<()>;
    /// Phase 3: cancels root token, drains tasks, runs reverse-topological shutdown.
    pub async fn shutdown(&self) -> CoreResult<()>;
    pub fn root_scope(&self) -> Scope;
}
```

- **`CORE-API-03` (Hierarchical `Scope` & `Services`)**: `Scope` is a cheap-to-clone (`Arc`-backed) execution handle exposing all microkernel primitives and supporting arbitrary child forking (`fork()`, `fork_with_pinned_config(...)`).

```rust
// Spec: CORE-API-03
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct ScopeId(u64);

impl ScopeId {
    pub fn raw(self) -> u64;
}

#[derive(Clone)]
pub struct Scope { /* Arc-backed internal node */ }

impl Scope {
    /// Creates a standalone root `Scope` backed by fresh `EventBus`, `HookRegistry`,
    /// `ConfigStore`, `Services`, and root `CancellationToken` (useful for unit tests
    /// and isolated component execution without constructing an `Engine`).
    pub fn new_root(initial_config: ConfigDocument) -> Scope;

    pub fn id(&self) -> ScopeId;
    pub fn parent_id(&self) -> Option<ScopeId>;
    pub fn lineage(&self) -> std::sync::Arc<[ScopeId]>;

    /// Fork a child scope with an independent local state map and a derived `child_token()`.
    pub fn fork(&self) -> Scope;
    /// Fork a child scope and pin the current ConfigSnapshot so in-flight work sees immutable config.
    pub fn fork_pinned(&self) -> Scope;

    // --- Microkernel handles ---
    pub fn event_bus(&self) -> &EventBus;
    pub fn hooks(&self) -> &HookRegistry;
    pub fn config_store(&self) -> &ConfigStore;
    /// Returns pinned snapshot if this scope (or an ancestor) pinned one, else the latest active snapshot.
    pub fn config(&self) -> std::sync::Arc<ConfigSnapshot>;
    pub fn cancellation(&self) -> &tokio_util::sync::CancellationToken;
    /// Cancels only this scope (and its descendants).
    pub fn cancel(&self);
    /// Requests graceful shutdown of the entire root scope.
    pub fn request_shutdown(&self);

    // --- Typed Services (TypeId::of::<Arc<T>>()-keyed read-only capabilities; supports both concrete types and `dyn Trait`) ---
    pub fn register_service<T: ?Sized + Send + Sync + 'static>(&self, service: std::sync::Arc<T>) -> CoreResult<()>;
    pub fn get_or_init_service<T, F>(&self, init: F) -> std::sync::Arc<T>
    where
        T: ?Sized + Send + Sync + 'static,
        F: FnOnce() -> std::sync::Arc<T>;
    pub fn service<T: ?Sized + Send + Sync + 'static>(&self) -> Option<std::sync::Arc<T>>;
    pub fn require_service<T: ?Sized + Send + Sync + 'static>(&self) -> CoreResult<std::sync::Arc<T>>;
    // --- Typed Scoped State (local write, local or inherited read, atomic in-place update) ---
    pub fn set_local<T: Send + Sync + 'static>(&self, key: &StateKey<T>, value: T);
    pub fn get_local<T: Clone + Send + Sync + 'static>(&self, key: &StateKey<T>) -> CoreResult<Option<T>>;
    pub fn get_inherited<T: Clone + Send + Sync + 'static>(&self, key: &StateKey<T>) -> CoreResult<Option<T>>;
    pub fn update_local<T, F, R>(&self, key: &StateKey<T>, f: F) -> CoreResult<Option<R>>
    where
        T: Send + Sync + 'static,
        F: FnOnce(&mut T) -> R;
    pub fn remove_local<T: Send + Sync + 'static>(&self, key: &StateKey<T>) -> CoreResult<Option<T>>;
}
```

Type mismatches on `StateKey<T>` (same key name stored with a different `TypeId`) MUST return `Err(CoreError::StateTypeMismatch)` rather than silently returning `None`.

- **`CORE-API-04` (`ExtensionRegistry`)**: Stores statically generated or explicitly registered extensions, rejecting duplicate names (`CoreError::DuplicateExtension`) and supporting deterministic iteration and lookup.

```rust
// Spec: CORE-API-04
#[derive(Default)]
pub struct ExtensionRegistry { /* ... */ }
impl ExtensionRegistry {
    pub fn new() -> Self;
    pub fn register(&mut self, ext: std::sync::Arc<dyn Extension>) -> CoreResult<()>;
    pub fn replace(&mut self, ext: std::sync::Arc<dyn Extension>);
    pub fn get(&self, name: &str) -> Option<std::sync::Arc<dyn Extension>>;
    pub fn iter(&self) -> impl Iterator<Item = &std::sync::Arc<dyn Extension>>;
}
```

- **`CORE-API-05` (`HookRegistry`)**: Registers strongly typed async callbacks against `HookKey<P>` with ascending `priority: i32` (tie-broken by registration order), executes them with explicit `(&Scope, &mut P)` access, respects `HookOutcome::ShortCircuit`, and applies the key's `HookErrorPolicy` (`FailFast` vs. `IsolateAndLog`). Under `IsolateAndLog`, `HookRegistry::trigger` MUST also catch panics inside hook futures via a zero-dependency `std::panic::catch_unwind` wrapper around future polling, log via `tracing::error!`, and continue executing remaining hooks.

```rust
// Spec: CORE-API-05
pub struct HookRegistry { /* ... */ }
impl HookRegistry {
    pub fn new() -> Self;
    pub fn register<P, F>(&self, key: &HookKey<P>, priority: i32, callback: F) -> CoreResult<()>
    where
        P: Send + 'static,
        F: for<'a> Fn(&'a Scope, &'a mut P) -> BoxFuture<'a, CoreResult<HookOutcome>> + Send + Sync + 'static;
    pub async fn trigger<P: Send + 'static>(
        &self,
        key: &HookKey<P>,
        scope: &Scope,
        payload: &mut P,
    ) -> CoreResult<HookOutcome>;
}
```

- **`CORE-API-06` (`EventBus`)**: Dual-semantic, scope-aware async pub/sub bus keyed by `EventTopic<T>`.

```rust
// Spec: CORE-API-06
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScopeFilter {
    All,
    Exact(ScopeId),
    Subtree(ScopeId),
}

pub struct EventReceiver<T: Send + Sync + 'static> { /* ... */ }
impl<T: Send + Sync + 'static> EventReceiver<T> {
    pub async fn recv(&mut self) -> Option<EventEnvelope<T>>;
    /// Number of dropped messages observed on a Broadcast or non-blocking Observer receiver due to lag (always 0 for Reliable).
    pub fn lagged_count(&self) -> u64;
}

pub struct EventBus { /* ... */ }
impl EventBus {
    pub fn new() -> Self;
    /// Publishes an event under `scope`. Zero active subscribers MUST return `Ok(())`.
    /// For `DeliveryMode::Reliable`, awaits bounded backpressure without dropping;
    /// for `DeliveryMode::Broadcast`, distributes `Arc<T>` without blocking slow observers.
    pub async fn publish<T: Send + Sync + 'static>(
        &self,
        topic: &EventTopic<T>,
        scope: &Scope,
        source: impl Into<String>,
        correlation_id: Option<String>,
        payload: T,
    ) -> CoreResult<u64>;
    pub fn subscribe<T: Send + Sync + 'static>(
        &self,
        topic: &EventTopic<T>,
        filter: ScopeFilter,
    ) -> CoreResult<EventReceiver<T>>;
    /// Non-blocking read-only subscription (ring buffer with lag tracking) that NEVER applies
    /// backpressure to producers, even when subscribing to a `DeliveryMode::Reliable` topic (`DIR-INV-02`).
    pub fn subscribe_observer<T: Send + Sync + 'static>(
        &self,
        topic: &EventTopic<T>,
        filter: ScopeFilter,
    ) -> CoreResult<EventReceiver<T>>;
}
```

Topic name collisions across differing payload `TypeId`s return `CoreError::EventTypeMismatch`. `EventBus` MUST automatically prune closed/dropped subscriber channels (on publish and/or receiver drop) so long-running sessions and RPC clients never leak subscribers. Event IDs are generated via a lock-free monotonic `AtomicU64` (zero extra RNG/UUID crate dependency).

- **`CORE-API-07` (`ConfigStore`, `ConfigSnapshot`, & Atomic Hot Reload)**: Manages versioned immutable configuration documents and coordinates two-phase atomic hot reload using the built-in `CONFIG_VALIDATE` hook and `CONFIG_RELOADED` / `CONFIG_RELOAD_FAILED` broadcast events.

```rust
// Spec: CORE-API-07
pub type ConfigDocument = serde_json::Map<String, serde_json::Value>;

#[derive(Debug, Clone)]
pub struct ConfigSnapshot {
    pub version: u64,
    pub updated_at_ms: u64,
    /* immutable root document */
}

impl ConfigSnapshot {
    pub fn version(&self) -> u64;
    /// Returns the full immutable root document (used e.g. by `config_loader` to preserve preset overrides during initial layered merge).
    pub fn document(&self) -> &ConfigDocument;
    /// Deserializes a named section (e.g., `"agent_runtime"`, `"my_user_ext"`), returning `Ok(None)` if absent.
    pub fn section<T: serde::de::DeserializeOwned>(&self, namespace: &str) -> CoreResult<Option<T>>;
    /// Deserializes a named section or returns `T::default()` if absent.
    pub fn section_or_default<T: serde::de::DeserializeOwned + Default>(&self, namespace: &str) -> CoreResult<T>;
    pub fn raw_section(&self, namespace: &str) -> Option<&serde_json::Value>;
}

#[derive(Debug, Clone)]
pub struct ConfigValidationPayload {
    pub current: std::sync::Arc<ConfigSnapshot>,
    pub candidate: std::sync::Arc<ConfigSnapshot>,
    pub changed_sections: Vec<String>,
    pub rejection_reason: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ConfigReloadedEvent {
    pub previous_version: u64,
    pub new_version: u64,
    pub changed_sections: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct ConfigReloadFailedEvent {
    pub active_version: u64,
    pub reason: String,
}

pub const HOOK_CONFIG_VALIDATE: HookKey<ConfigValidationPayload> =
    HookKey::new("config.validate", HookErrorPolicy::FailFast);
pub const TOPIC_CONFIG_RELOADED: EventTopic<ConfigReloadedEvent> =
    EventTopic::new("config.reloaded", DeliveryMode::Broadcast);
pub const TOPIC_CONFIG_RELOAD_FAILED: EventTopic<ConfigReloadFailedEvent> =
    EventTopic::new("config.reload.failed", DeliveryMode::Broadcast);

pub struct ConfigStore { /* watch::Sender<Arc<ConfigSnapshot>> + RwLock/Mutex serializer */ }
impl ConfigStore {
    pub fn new(initial: ConfigDocument) -> Self;
    pub fn current(&self) -> std::sync::Arc<ConfigSnapshot>;
    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<std::sync::Arc<ConfigSnapshot>>;
    /// Replaces the initial `ConfigSnapshot` during `Engine::init` (e.g. after `config_loader` merges TOML + Preset + Env)
    /// without emitting `TOPIC_CONFIG_RELOADED`. Validation runs uniformly in the startup `HOOK_CONFIG_VALIDATE` pass at the end of `Engine::init`.
    pub fn replace_initial(&self, merged: ConfigDocument);
    /// Two-phase atomic reload:
    /// 1) Runs `HOOK_CONFIG_VALIDATE` (serialized via reload mutex).
    /// 2) On Ok(Continue): swaps active snapshot, bumps version, publishes `TOPIC_CONFIG_RELOADED`.
    /// 3) On Err or ShortCircuit: keeps old snapshot intact, publishes `TOPIC_CONFIG_RELOAD_FAILED`, returns Err(ConfigReloadRejected).
    pub async fn propose_reload(&self, scope: &Scope, candidate: ConfigDocument) -> CoreResult<u64>;
}

#[async_trait::async_trait]
pub trait ConfigReloader: Send + Sync {
    /// Triggers an immediate reload from the active config source(s), returning the new snapshot version.
    async fn reload_now(&self) -> CoreResult<u64>;
}
```

- **`CORE-API-08` (Cooperative Interrupt Signal Hook)**: Domain-free hook allowing preset entrypoints to route interactive OS interrupts (`SIGINT` / `Ctrl+C`) through extensions before escalating to root shutdown (`CTR-DEC-09`).

```rust
// Spec: CORE-API-08
#[derive(Debug, Clone)]
pub struct InterruptSignalPayload {
    /// Monotonic interrupt sequence number observed by the process.
    pub count: u64,
    /// Optional reason/note recorded by a handling extension.
    pub handled_by: Option<String>,
}

pub const HOOK_SIGNAL_INTERRUPT: HookKey<InterruptSignalPayload> =
    HookKey::new("signal.interrupt", HookErrorPolicy::FailFast);
```

Preset entrypoints trigger `HOOK_SIGNAL_INTERRUPT` on `root_scope` upon `SIGINT`: if hooks return `HookOutcome::ShortCircuit`, the interrupt was handled locally (e.g., cancelling an active turn) and process shutdown is NOT initiated; if hooks return `HookOutcome::Continue`, the entrypoint calls `root_scope.request_shutdown()`.

### Invariants

- **`CORE-INV-01`**: `rcode-core` non-test source (`src/`) remains concise (< 1,500 LOC target, excluding `#[cfg(test)]`).
- **`CORE-INV-02`**: Unique extension names, valid hard dependencies, and an acyclic combined dependency+`after` graph are enforced before `init` begins; lifecycle state transitions are strictly checked.
- **`CORE-INV-03`**: Concurrent async access to `Scope`, `Services`, `HookRegistry`, `EventBus`, and `ConfigStore` is lock-safe, race-free, and never holds synchronous locks across `.await` points.
- **`CORE-INV-04`**: Child `Scope` writes NEVER mutate parent `Scope` state; child `Scope::cancel()` NEVER cancels parent or sibling scopes.
- **`CORE-INV-05`**: `ConfigStore::propose_reload` is strictly atomic: failed validation leaves the active `Arc<ConfigSnapshot>` unchanged, and pinned child scopes continue reading their pinned snapshot until dropped.

## What It MUST NOT Do

- **`CORE-EXC-01`**: MUST NOT contain domain concepts (sessions, agents, subagents, LLMs, tools, prompts, CLI).
- **`CORE-EXC-02`**: MUST NOT perform stdin/stdout, filesystem, or network I/O.
- **`CORE-EXC-03`**: MUST NOT contain a `build.rs` scanning extensions or depend on any extension/preset/build_support crate (`ARCH-INV-01`, `ARCH-INV-02`).
- **`CORE-EXC-04`**: MUST NOT hardcode domain hook or topic names inside core dispatch logic.
- **`CORE-EXC-05`**: MUST NOT contain default application behavior, UI components, or `main` entry-point logic.
- **`CORE-EXC-06`**: MUST NOT load dynamic libraries (`dlopen`) or external interpreters (`DIR-EXC-03`).

## Extension Points

- **`CORE-API-01` (`Extension`)**: Two-phase lifecycle + hard/soft dependency participation.
- **`CORE-API-03` (`Scope::register_service` / `get_or_init_service`)**: Typed capability sharing and child-scope capability shadowing.
- **`CORE-API-05` (`HookRegistry`)**: Typed ordered interception with `HookOutcome` and per-hook `HookErrorPolicy`.
- **`CORE-API-06` (`EventBus`)**: Dual-semantic, scope-filtered pub/sub messaging.
- **`CORE-API-07` (`ConfigStore`)**: Atomic two-phase hot reload validation and subscription.
- **`CORE-API-08` (`HOOK_SIGNAL_INTERRUPT`)**: Cooperative interactive interrupt delegation without core OS-signal I/O.

## Dependencies & Configuration

- **Crate Dependencies**:
  - `tokio` (minimal features: `rt`, `sync`, `time`, `macros`)
  - `tokio-util` (for hierarchical `CancellationToken`; no additional feature required)
  - `thiserror` (`CTR-ERR-01`)
  - `async-trait` (`CORE-API-01`)
  - `serde`, `serde_json` (`ScopeId` serialization and schema-agnostic `ConfigDocument`)
  - `tracing` (internal structured error logging for `HookErrorPolicy::IsolateAndLog` and lag warnings)
- **Forbidden Dependencies**: Zero HTTP, TLS, filesystem watchers, UI, or domain crates; zero dependency on `rcode-protocol`, `rcode-build`, or any extension.
- **Configuration**: Accepts an initial `ConfigDocument` via `EngineBuilder::with_initial_config` (defaults to empty map); performs no file/env I/O itself.

## Acceptance / Verification

- **`CORE-ACC-01`**: Unit tests verify `Scope::new_root`, `fork()` / `fork_pinned()`, local vs. inherited state lookup, atomic `update_local` concurrency without lost updates, `CoreError::StateTypeMismatch` on colliding key types, `Services` inheritance/shadowing for both concrete types and `dyn Trait` objects (`T: ?Sized`), and hierarchical `CancellationToken` isolation (child cancel does not cancel parent/sibling; parent cancel cancels all descendants).
- **`CORE-ACC-02`**: Unit tests verify `HookRegistry` ascending `priority` + registration tie-breaking, payload mutation across chained hooks, `HookOutcome::ShortCircuit` halting, `FailFast` error propagation (`CoreError::HookExecutionFailed`), and `IsolateAndLog` error AND panic resilience.
- **`CORE-ACC-03`**: Unit tests verify `ExtensionRegistry` duplicate-name rejection and `replace`, `EngineBuilder` `with_registry`/`register`/`replace`, DAG topological ordering with both `depends_on()` and optional `after()`, missing hard dependency rejection, cycle detection, startup `HOOK_CONFIG_VALIDATE` pass, `init`/validation failure reverse-rollback, concurrent `run` supervision, and guaranteed reverse-order `shutdown`.
- **`CORE-ACC-04`**: Unit tests verify `EventBus` `Reliable` non-dropping backpressure, `Broadcast` `Arc<T>` sharing and lag counting, `subscribe_observer` non-blocking delivery on `Reliable` topics, closed-receiver pruning without memory leaks, zero-subscriber `Ok(())` publish, `ScopeFilter::All`/`Exact`/`Subtree` routing, and `EventTypeMismatch` rejection.
- **`CORE-ACC-05`**: Unit tests verify `ConfigStore::replace_initial` and `propose_reload` two-phase commit (valid config increments version and emits `config.reloaded`; rejected validation preserves old snapshot and emits `config.reload.failed`; pinned child scopes retain their pinned snapshot across reloads), plus `HOOK_SIGNAL_INTERRUPT` `ShortCircuit` vs `Continue` behavior.
- **`CORE-ACC-06`**: Line count check confirms `core/src/` stays under 1,500 non-test LOC (`CORE-INV-01`).

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `CORE-DEC-01` | Hierarchical `Arc`-backed `Scope` unifying `Services`, local/inherited `State`, `EventBus`, `HookRegistry`, `ConfigStore`, and child `CancellationToken` | Flat `&Context` without `EventBus`/`HookRegistry` access; `&mut Context` | Fixes the P0 inability of extensions to access bus/hooks/spawn tasks and natively supports multi-session & subagent isolation with zero domain logic in core. |
| `CORE-DEC-02` | Self-defined `BoxFuture<'a, T>` type alias in `rcode-core` | Pull `futures-util` into `rcode-core` | Avoids unnecessary core dependency while keeping `HookRegistry` ergonomic. |
| `CORE-DEC-03` | Remove `build.rs` codegen from `rcode-core` and move it to `build_support/` (`rcode-build`) | Keep `build.rs` inside `rcode-core` | Eliminates the Cargo circular dependency between `rcode-core` and extensions (`ARCH-DEC-02`). |
| `CORE-DEC-04` | Store schema-agnostic `serde_json::Map` in `ConfigSnapshot` and deserialize strongly typed sections lazily per extension | Hardcode central config struct in `rcode-core` | Allows arbitrary user extensions to own private config namespaces and participate in atomic hot reload without editing `rcode-core` (`DIR-INV-04`). |
