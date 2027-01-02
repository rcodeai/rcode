# Core Microkernel Specification (`rcode-core`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `CORE`

## Purpose

`rcode-core` is a minimal, pure-async microkernel providing domain-free execution primitives for extensible agents (`DIR-INV-01`, `DIR-INV-02`, `ARCH-INV-01`):

- Hierarchical `Scope` tree (`Services`, scoped local/inherited `State`, and hierarchical `CancellationToken`) supporting concurrent isolated execution trees without knowing what a "session" or "subagent" is.
- Typed `HookRegistry` (`HookKey<P>`, `HookOutcome`, `HookErrorPolicy`) ensuring deterministic ordering and failure isolation across extensions.
- Dual-semantic, scope-aware `EventBus` (`Reliable` backpressure vs. `Broadcast` read-only `Arc<T>`).
- Versioned, two-phase atomic `ConfigStore` with dual-candidate validation, startup-frozen restart-required path registry with per-path semantic comparators, partial application with pending-path reporting, validation rollback, startup-frozen synchronous commit observers behind a separate admission gate, terminal observer-panic handling, and snapshot pinning.
- Two-phase `Engine` / `EngineBuilder` (topological `init` + startup validation/freeze + sequential `post_init` → `Initialized` → concurrent `JoinSet` `run` → optional ordered graceful drain then forced teardown → reverse-topological `shutdown`).
- Domain-free cooperative graceful drain with three ordered quiescence phases, owner-local graceful finalization, two independent root tokens (graceful shutdown intent vs. hierarchical work cancellation), a dedicated drain deadline, and no global snapshot, capture, restore, or backend.

## Responsibilities

- Define the dyn-compatible async `Extension` trait (`CORE-API-01`), the optional quiesce hook (`CORE-API-09`), and `ExtensionRegistry` (`CORE-API-04`).
- Orchestrate deterministic topological `init`, startup validation and restart-registry freeze, sequential topological `post_init`, concurrent supervised `run` with graceful drain or forced teardown, and guaranteed reverse-topological `shutdown` via `Engine` and `EngineBuilder` (`CORE-API-02`, `CORE-INV-09`).
- Provide `Clone + Send + Sync + 'static` hierarchical `Scope` trees unifying access to `Services`, scoped `State`, `EventBus`, `HookRegistry`, `ConfigStore`, hierarchical work `CancellationToken`s, and the root-owned graceful shutdown-intent token (`CORE-API-03`).
- Own the domain-free `QuiescePhase` / cooperative graceful-drain contract (`CORE-API-09`) and the root shutdown-intent token (`CORE-API-03`); all durable storage I/O and domain state persistence remain outside core, and core performs no snapshot, capture, or restore.
- Provide strongly typed `HookRegistry` (`CORE-API-05`), dual-semantic `EventBus` (`CORE-API-06`), atomic versioned `ConfigStore` with comparator-aware restart-required partial reload, startup-frozen synchronous commit observers, a gated synchronous admission API, and terminal observer-panic semantics (`CORE-API-07`, `CORE-INV-08`), and cooperative interrupt hook `HOOK_SIGNAL_INTERRUPT` (`CORE-API-08`).

## Public Contract

Cross-cutting types (`CoreError`, `CoreResult`, `StateKey<T>`, `HookKey<P>`, `HookOutcome`, `HookErrorPolicy`, `EventTopic<T>`, `DeliveryMode`, `EventEnvelope<T>`) are governed by `contracts.spec.md` (`CTR-ERR-01`, `CTR-API-01`, `CTR-EVT-01`, `CTR-HOOK-01`, `CTR-INV-01..04`) and implemented/exported by `rcode-core`.

### API Surface

- **`CORE-API-01` (`Extension` Trait)**: Dyn-compatible async trait implemented by all extensions. `name()` MUST be unique; `depends_on()` declares required extensions (missing → `CoreError::MissingDependency`); `after()` declares optional ordering hints (applied only when present, still checked for cycles). `post_init(&Scope)` defaults to a no-op; `Engine` invokes it sequentially in topological order after every `init`, the successful startup `HOOK_CONFIG_VALIDATE` pass, and the restart-required registry freeze, before any `run`, as the sanctioned point for registrations that depend on services established during other extensions' `init`. `quiesce(&Scope, QuiescePhase)` is an optional no-op hook invoked only by `Engine` graceful drain, in the phase order and deadline defined by `CORE-API-02`: `StopIngress` promptly seals external ingress, `DrainProducers` drains admitted producers while trusted internal admission stays open, and `DrainObservers` first seals the extension's own internal admission and final queue fence, then drains observers. After fulfilling those obligations in a phase, an extension MAY perform its own graceful finalization/persistence inside the callback under its own durable contract; no cross-extension atomic boundary exists. Quiescence is cooperative: core does not verify that a producer joined its publications, and the drain deadline is the only bound. The default synchronous `bind_config_source(&self, authority: ConfigSourceAuthority) -> CoreResult<()>` rejects unsupported selection. This optional private composition hook does not authorize other extensions.

```rust
// Spec: CORE-API-01
pub type BoxFuture<'a, T> = std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

#[async_trait::async_trait]
pub trait Extension: Send + Sync {
    fn name(&self) -> &str;
    fn depends_on(&self) -> &[&str] { &[] }
    fn after(&self) -> &[&str] { &[] }
    async fn prepare_source_inputs(&self, _scope: &Scope, _inputs: &mut SourceInputs) -> CoreResult<()> { Ok(()) }
    async fn prepare_sources(&self, _ctx: &mut SourceContext<'_>) -> CoreResult<()> { Ok(()) }
    async fn init(&self, scope: &Scope) -> CoreResult<()> { Ok(()) }
    async fn post_init(&self, scope: &Scope) -> CoreResult<()> { Ok(()) }
    /// Optional graceful-drain hook driven by `Engine` graceful drain:
    /// `StopIngress` promptly seals external ingress, `DrainProducers` drains admitted producers
    /// while trusted internal admission stays open, and `DrainObservers` first seals internal
    /// admission/final queue fence, then drains observers. Cooperation is trusted, not verified;
    /// the drain deadline bounds every phase. Owners may perform their own graceful
    /// finalization/persistence after fulfilling the phase ordering; no global snapshot exists.
    async fn quiesce(&self, scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        let _ = (scope, phase);
        Ok(())
    }
    async fn run(&self, scope: Scope) -> CoreResult<()> { Ok(()) }
    async fn shutdown(&self, scope: &Scope) -> CoreResult<()> { Ok(()) }
}
```

- **`CORE-API-02` (`Engine` & `EngineBuilder`)**: Validates unique names, missing hard dependencies, and combined dependency+`after` cycles on `build()`. Enforces lifecycle state transitions (`Created` → `Initialized` → `Running` → `ShutDown`, rejecting invalid transitions with `CoreError::InvalidLifecycleState`); any `init`, startup-validation, or `post_init` failure rolls back initialized extensions in reverse order, force-cancels the root work token, and transitions directly to terminal `ShutDown` without starting `run` and without ever admitting external work. `EngineBuilder::with_config_source_coordinator(self, extension_name: impl Into<String>) -> Self` selects one trusted registered instance. After graph validation and root creation, before init, privately bind the fresh store authority exactly once to that instance. Fail construction on missing selected target, duplicate selection or failed binding. No selection grants no authority. Do not publish it through Services, Scope, source passes or discovery metadata.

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
    /// Supplies the preset-override initial config (above TOML). Preset defaults use the
    /// `PresetDefaults` root service consumed by `config_loader`, not a builder API.
    pub fn with_initial_config(self, config: ConfigDocument) -> Self;
    /// Dedicated window bounding graceful drain (StopIngress + DrainProducers +
    /// DrainObservers and owner-local finalization inside them). Independent of
    /// `with_shutdown_timeout`, which keeps its ordinary post-cancellation run-task
    /// drain semantics. Absent = unbounded drain.
    pub fn with_drain_timeout(self, timeout: std::time::Duration) -> Self;
    /// Bounds only the ordinary post-cancellation drain of `run` tasks; it never bounds
    /// graceful drain. Absent = unbounded drain.
    pub fn with_shutdown_timeout(self, timeout: std::time::Duration) -> Self;
    pub fn build(self) -> CoreResult<Engine>;
}

pub struct Engine { /* ... */ }
impl Engine {
    /// Convenience full lifecycle: init() -> run() -> guaranteed shutdown().
    pub async fn run_lifecycle(&self) -> CoreResult<()>;
    /// Phase 1: a topological `prepare_sources` pass, then topological sequential `init`, one startup `HOOK_CONFIG_VALIDATE` pass, freeze of the
    /// restart-required config registry, then sequential topological `post_init`, after which
    /// `Initialized` is entered; rolls back all initialized extensions in reverse order on any
    /// error, force-cancels the root work token, and leaves the `Engine` terminal `ShutDown`.
    pub async fn init(&self) -> CoreResult<()>;
    /// Phase 2: supervises all `run` tasks. A graceful shutdown signal drives the ordered quiesce
    /// phases under `with_drain_timeout` before the root work token is cancelled; a fatal run error
    /// or panic, or a forced root work cancellation, observed during drain aborts remaining drain
    /// (`CORE-INV-09`). No snapshot, capture, or restore exists.
    pub async fn run(&self) -> CoreResult<()>;
    /// Phase 3: force-cancels the root work token, drains tasks under `with_shutdown_timeout`,
    /// runs reverse-topological shutdown. It never drains or snapshots.
    pub async fn shutdown(&self) -> CoreResult<()>;
    pub fn root_scope(&self) -> Scope;
}
```

Source preparation (`CORE-API-01/02`): after graph checks and before any init, run all default-no-op async `prepare_source_inputs` hooks in topological order with one typed input set (duplicate types fail; no activation or graph mutation). Freeze inputs before running every extension's default-no-op async `prepare_sources` in topological order. Each receives its own non-forgeable owner context for writing typed batches into one private pass. It may await bounded I/O but cannot admit work, change the extension graph or activate resources. Abort startup on failure under normal rollback rules, before any init or shutdown callback. Core never interprets contributions or depends on a source domain.

```rust
pub struct SourceInputs { /* default-empty typed, immutable after bootstrap */ }
impl SourceInputs {
    /// Optional caller-only diagnostic for this input hook's failure. Core supplies
    /// the owner and discards any raw error. Forget on success; never log or broadcast.
    pub fn report_failure(&mut self, field: Option<&str>, reason: &'static str);
    pub fn insert<T: Send + Sync + 'static>(&mut self, value: Arc<T>) -> CoreResult<()>;
    pub fn get<T: Send + Sync + 'static>(&self) -> Option<Arc<T>>;
}
pub struct SourceContext<'a> { /* constructed only by Core */ }
impl SourceContext<'_> {
    pub fn scope(&self) -> &Scope;
    pub fn owner(&self) -> &str;
    pub fn inputs(&self) -> &SourceInputs;
    pub fn push<T: Send + Sync + 'static>(&mut self, value: T);
}
pub struct PreparedSources { /* owner-tagged, typed staged writes */ }
impl PreparedSources {
    pub fn inputs(&self) -> &SourceInputs;
    pub fn take<T: Send + Sync + 'static>(&self) -> Vec<(String, T)>;
}
pub struct SourcePass { /* ordered weak references */ }
impl SourcePass {
    pub async fn collect(&self, scope: &Scope, inputs: SourceInputs) -> CoreResult<PreparedSources>;
}
```

The Engine publishes one root `SourcePass` for repeat preparation and one startup `PreparedSources` before regular init. Each collect uses isolated storage; take drains only the exact type, in insertion order. No component holds a strong reference to the Engine through this service. Only source coordinators repeat the pass, never individual writers. The hook does not replace init-time validator or restart registration. Startup retains shared typed inputs for init. Full reload coordinators supply fresh inputs directly to collect; the startup input hook does not re-run.

Startup failure rollback (`CORE-API-02`): on any `init`, startup-validation, or `post_init` failure, all initialized extensions run `shutdown` in reverse order, the root work token is force-cancelled, and the `Engine` is terminal `ShutDown`; no `run` is started and no external work is ever admitted. The restart-required config registry is frozen only after a successful startup `HOOK_CONFIG_VALIDATE` pass and before `post_init`; a failed startup validation leaves it unfrozen, while a later `post_init` failure occurs after the freeze and still drives the normal reverse shutdown. Core `Services`, hook handlers, `EventBus` subscriptions, and restart-path declarations registered before the failure may remain visible in the cancelled root `Scope`, and external effects performed by extensions cannot be rolled back.

Config-store terminality is part of the Engine failure contract (`CORE-INV-08`): `Engine::init` checks `ConfigStore::terminal_error()` after each `post_init`, `Engine::run` checks it after supervision drains, and `Engine::shutdown` checks it after performing reverse shutdown when it did not already return an earlier error. `Engine::init` returns the latch after a `post_init` that returned `Ok` (a genuine error from that `post_init` is returned first), and `Engine::run` returns the latch in preference to other supervised errors, because root cancellation can otherwise mask the panic as a generic cancellation. The latch is surfaced even if the extension, watcher task, or frontend that received the reload error caught or discarded it. The store force-cancels the invoking root's work token (never a graceful shutdown request) before returning from the panicking `propose_reload`, so graceful drain is skipped and the normal reverse-topological `shutdown` and terminal `ShutDown` transition still run.

**Startup completion before admission (`CORE-API-02`, `CORE-INV-09`).** After the last `post_init` and its terminal-latch check, `Engine::init` enters `LifecycleState::Initialized`. No checkpoint backend check, load, prepare, apply, restore, or restore deadline exists. Only `run()` starts external admission: extensions MUST NOT accept RPC/CLI/timer/watcher work during `init` or `post_init`. Binding a listener early is allowed only when no request is accepted or read before `run()` and rollback tears the binding down; otherwise binding belongs in `run()`. Each extension owns its own startup recovery of durable state it reads, using the current effective configuration and never overwriting newer external data; core performs no global restore and replays no stale configuration.

**Graceful drain (`CORE-API-02`, `CORE-INV-09`).** A graceful shutdown signal (`Scope::request_shutdown()` from any scope, or every `run` task exiting `Ok` naturally, which `Engine` handles as an implicit graceful request) triggers graceful drain exactly once, before any destructive cancellation; if the shutdown-intent token is already cancelled when `run` starts, drain begins immediately:

1. Sample the absolute drain deadline from `with_drain_timeout` once, before stopping ingress. Absent configuration means no deadline (unbounded).
2. Quiesce every extension sequentially through `quiesce`, using the same deadline:
   - `StopIngress` in reverse topological order (outermost frontends/callers first) promptly closes each extension's external ingress — listeners/RPC framing, terminal/user input, timers, filesystem watchers, signal-triggered triggers, and reload sources — and makes the refusal durable without waiting for admitted work. Trusted in-process entry points stay open.
   - `DrainProducers` in reverse topological order is one complete global pass: each extension waits for its admitted producers and the publication/call futures they own to reach a clean boundary, while trusted internal in-process admission stays open; work admitted through that window is tracked and MUST also complete before that extension's callback returns. After those joins, the extension MAY perform its own graceful finalization/persistence inside the callback under its own durable contract. Compliance rests on the trusted producer ordering in step 3; it is not a poll-until-quiet loop and core does not verify quiescence.
   - `DrainObservers` in topological order begins by sealing each extension's own remaining internal admission gates (including any consumer-side event admission it owns) and applying its final queue fence, which stops new admission without discarding already-queued work or events; it then drains every receiver to empty so derived state (for example stateful metrics) reflects every event actually delivered during producer drain, and MAY persist that owner-local state inside the callback under its own durable contract. No new trusted internal call or producer publication is admitted after that seal; a non-compliant publication racing the seal-to-fence window may be routed/drained or lost (`publish` may still return `Ok`) with no deterministic outcome promised, and once the fence completes and the read loop is frozen, later publications are not routed or dispatched.
   All drain phases MUST NOT cancel in-flight turns/tasks/subagents or emit destructive close events; events already dropped by a lossy observer subscription are irrecoverable, counted as lag, and never fabricated or replayed. The drain phases are the only graceful-only window (forced teardown skips them); owner-local persistence is not atomic across extensions, and no global snapshot exists. No new `EventBus` admission API or additional phase is introduced (`QuiescePhase` remains the fixed three-phase enum): the seal uses each extension's existing internal gate, and the bus's zero-subscriber `Ok(event_id)` behavior is unchanged. An extension that owns an internal gate or queue but no observer implements `DrainObservers` for the seal rather than relying on the no-op default.
3. Trusted producer ordering and joining (cooperative, not enforced by `EventBus` or `Engine`): every extension and the root composition that can publish an event consumed by, or call into, another extension during the drain window MUST order itself before that counterpart through the existing `depends_on()`/`after()` graph — publishers therefore declare the existing `after(consumer)` edge — so its `DrainProducers` runs first under reverse topological order, and MUST stop/join every producer, publication, and outbound call future it owns before that callback returns. A root-owned publisher has no quiesce hook: the composition stops and joins it before requesting graceful shutdown or encapsulates it in an ordered registered `Extension`. A publisher that returns from `DrainProducers` with a live publication, or that is ordered after its consumer, can silently lose that event even though `publish` returned `Ok`; a violating caller can likewise be admitted in the gap before the target's own `DrainObservers` seal and fall outside the trusted drain boundary. Core does not detect, retry, or repair this, and no unbounded yield-until-quiet fixed point is permitted or required.
4. After the drain completes (all phases returned) or is aborted, force-cancel the root work token, drain the remaining `run` tasks up to the ordinary `with_shutdown_timeout` window, abort stragglers, and run reverse-topological `shutdown`. The ordinary drain window is independent of the drain deadline. No capture, staging, commit, or retry exists.

Graceful drain runs concurrently with run-task supervision: a fatal `run` error/panic or a forced root work-token cancellation observed during drain aborts remaining drain immediately (no graceful finalization). Deadline expiry drops the in-progress `quiesce` future without polling it again and stops remaining drain. Owner-local persistence is permitted only inside `quiesce` after phase ordering and is not atomic across extensions; an abort may leave it partial. Core MUST NOT cancel the root work token or any turn/session scope during steps 1-3; that cancellation is the destructive step that happens only after drain completes or aborts.

| Situation | Drain effect | Destructive cancellation | `Engine::run` outcome |
| :--- | :--- | :--- | :--- |
| Graceful signal or natural all-`Ok` exit; drain completes | All three quiesce phases ran; owner-local finalization may have persisted | Root work token cancelled after drain; run tasks drained under the ordinary shutdown timeout | `Ok` unless reverse shutdown or the terminal config latch fails |
| Drain deadline expires | Remaining phases skipped; in-progress `quiesce` future dropped | Immediate root work-token cancellation | `CoreError::Timeout { operation: "graceful drain" }` as the run-phase error |
| `quiesce` returns an error | Remaining phases skipped | Immediate root work-token cancellation | That error as the run-phase error |
| Fatal `run` error or panic during drain | Remaining drain skipped; no graceful finalization | Immediate root work-token cancellation | The first fatal run error |
| Forced root work cancellation (no graceful request) during drain | Drain aborted; no graceful finalization | Already cancelled | `Ok` unless a fatal run error or the terminal config latch is present |
| Config commit-observer panic (`CORE-INV-08`) | Forced terminal path; drain skipped | Store force-cancels the root work token before gate release | Latched `CoreError::ConfigObserverPanicked` per existing precedence |

Error precedence in `Engine::run` is unchanged: a reverse-shutdown error is returned as today; otherwise the terminal config latch precedes the run-phase error; otherwise the first fatal run error or the graceful-drain timeout/quiesce error is returned. A drain failure is the run-phase error; it is never converted into a panic or silently discarded.

- **`CORE-API-03` (Hierarchical `Scope` & `Services`)**: `Scope` is a cheap-to-clone (`Arc`-backed) execution handle exposing all microkernel primitives and supporting arbitrary child forking (`fork()`, `fork_with_pinned_config(...)`).

In addition to ordinary forks, provide a supervised fork that keeps the caller as lookup and identity parent, preserves its effective pinned snapshot, and derives cancellation from a supplied live ancestor in that same scope tree. Reject unrelated lifetime owners. This is the explicit exception to automatic parent cancellation; the caller supervises cancellation until handoff. Core must not interpret domain state.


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
    /// `ConfigStore`, `Services`, a root work `CancellationToken`, and a root-owned graceful
    /// shutdown-intent token (useful for unit tests and isolated component execution without
    /// constructing an `Engine`). The fresh `ConfigStore` starts startup-open; `Engine` freezes
    /// it after startup validation, while standalone users call
    /// `config_store().freeze_startup()` after installing and declaring startup configuration to
    /// enable `propose_reload`.
    pub fn new_root(initial_config: ConfigDocument) -> Scope;
    pub fn new_root_with_config_source(initial_config: ConfigDocument) -> (Scope, ConfigSourceAuthority);

    pub fn id(&self) -> ScopeId;
    pub fn parent_id(&self) -> Option<ScopeId>;
    pub fn lineage(&self) -> std::sync::Arc<[ScopeId]>;

    /// Fork a child scope with an independent local state map and a derived work `child_token()`.
    pub fn fork(&self) -> Scope;
    /// Fork a child scope pinning the exact supplied immutable `ConfigSnapshot` (for example a detached
    /// workspace-projection snapshot) without replacing or writing its `ConfigStore`. Descendant scopes
    /// observe this pin through ordinary `config()` nearest-ancestor lookup and it is retained across
    /// every root `ConfigStore` reload transaction.
    pub fn fork_with_pinned_config(&self, snapshot: std::sync::Arc<ConfigSnapshot>) -> Scope;
    /// Fork a child scope and pin the current ConfigSnapshot so in-flight work sees immutable config.
    pub fn fork_pinned(&self) -> Scope;

    // --- Microkernel handles ---
    pub fn event_bus(&self) -> &EventBus;
    pub fn hooks(&self) -> &HookRegistry;
    pub fn config_store(&self) -> &ConfigStore;
    /// Returns pinned snapshot if this scope (or an ancestor) pinned one, else the latest active snapshot.
    /// Never takes the config commit gate; use `ConfigStore::admit` only for admission spans that must linearize with commits.
    pub fn config(&self) -> std::sync::Arc<ConfigSnapshot>;
    /// Hierarchical work-cancellation token (`CTR-INV-01`). Cancelling a descendant aborts only that
    /// subtree; cancelling the root aborts all work immediately and is non-graceful.
    pub fn cancellation(&self) -> &tokio_util::sync::CancellationToken;
    /// Cancels only this scope's work token (and its descendants).
    pub fn cancel(&self);
    /// Root-owned graceful shutdown-intent token, shared by every descendant scope and never a
    /// hierarchical child token. It is distinct from `cancellation()`: firing it never aborts
    /// in-flight work; it only tells ingress and producer loops to stop admitting new work.
    pub fn shutdown_signal(&self) -> &tokio_util::sync::CancellationToken;
    /// Requests graceful shutdown of the entire scope tree: cancels the root shutdown-intent token
    /// only (`shutdown_signal()`), never the root work token. Idempotent; the `Engine` drives
    /// graceful drain, then cancels work itself.
    pub fn request_shutdown(&self);
    /// Forces non-graceful termination of the entire scope tree: cancels the root work token
    /// immediately. `Engine` treats it as forced teardown, skips graceful drain entirely,
    /// and proceeds to reverse shutdown.
    pub fn request_forced_shutdown(&self);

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
    /// Ordered root-to-self local values for `key` along this scope's lineage, omitting
    /// scopes without a local value. Clones read-only values and exposes no parent handles;
    /// single-scope writes remain atomic through `set_local`/`update_local`/`remove_local`.
    pub fn get_ordered_local_values<T: Clone + Send + Sync + 'static>(&self, key: &StateKey<T>) -> CoreResult<Vec<T>>;
    pub fn update_local<T, F, R>(&self, key: &StateKey<T>, f: F) -> CoreResult<Option<R>>
    where
        T: Send + Sync + 'static,
        F: FnOnce(&mut T) -> R;
    pub fn remove_local<T: Send + Sync + 'static>(&self, key: &StateKey<T>) -> CoreResult<Option<T>>;
}
```

Type mismatches on `StateKey<T>` (same key name stored with a different `TypeId`) MUST return `Err(CoreError::StateTypeMismatch)` rather than silently returning `None`.

`Scope::get_ordered_local_values` is the domain-neutral read for layered scoped deltas such as `ToolOverlay`: it returns cloned local values for one `StateKey<T>` from the root through `self` in lineage order, omitting scopes without a local value, so a consumer can fold root-to-self without core interpreting the value type. It exposes no ancestor handles or mutation path; single-scope mutation remains only through `set_local`/`update_local`/`remove_local`, preserving atomic closure updates (`CTR-API-01`). Any key type mismatch anywhere in the chain returns `CoreError::StateTypeMismatch`.

Shutdown intent is deliberately separate from work cancellation (`CORE-API-03`, `CTR-INV-01`): every root owns one hierarchical work `CancellationToken` (`cancellation()`) and one graceful shutdown-intent `CancellationToken` (`shutdown_signal()`). The shutdown-intent token is shared unchanged by every descendant scope; it is not a `child_token()` and no `Scope::cancel()` affects it. `request_shutdown()` cancels only the root shutdown-intent token and is idempotent; `request_forced_shutdown()` cancels the root work token immediately. A child `cancel()` continues to cancel only that subtree (`CORE-INV-04`). `Engine::run` observes the shutdown signal and drives the quiesce phases before it cancels the root work token; it MUST NOT cancel work itself while graceful drain is in progress. Standalone `Scope` users that fire `request_shutdown()` without an `Engine` must perform their own drain and work cancellation. The config-store observer-panic path (`CORE-INV-08`) and every fatal-startup rollback use forced work cancellation, never a graceful request, so a terminal failure can never be mistaken for a graceful drain.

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
  `HookRegistry::has_handlers` is a read-only, name-based presence query. It checks for any successfully registered handler under `key.name()` while holding the same registry mutex used by registration; it returns `true` for a same-name entry even when its payload type differs, and `false` when no such entry is present at that read. The query linearizes at this mutex-protected read: a concurrent registration is observed if its insertion linearizes first, while a registration linearized afterward can affect only subsequent queries and triggers. The registry is append-only; cloned registries and forked scopes sharing it observe the same registrations, while independently created registries and root scopes are isolated. The query invokes no handlers, accesses or mutates no payload, holds no lock after returning, and provides no lease against later registration. It does not change registration semantics or `trigger` payload mutation, control-flow, or error behavior.

```rust
// Spec: CORE-API-05
pub struct HookRegistry { /* ... */ }
impl HookRegistry {
    pub fn new() -> Self;
    pub fn register<P, F>(&self, key: &HookKey<P>, priority: i32, callback: F) -> CoreResult<()>
    where
        P: Send + 'static,
        F: for<'a> Fn(&'a Scope, &'a mut P) -> BoxFuture<'a, CoreResult<HookOutcome>> + Send + Sync + 'static;
    /// Atomically observes whether any handler is registered under the key name.
    /// This name-based check is conservative across payload types and does not invoke
    /// handlers, inspect or mutate a payload, or reserve the result against later registration.
    pub fn has_handlers<P: Send + 'static>(&self, key: &HookKey<P>) -> bool;

    pub async fn trigger<P: Send + 'static>(
        &self,
        key: &HookKey<P>,
        scope: &Scope,
        payload: &mut P,
    ) -> CoreResult<HookOutcome>;
}
```

- **`CORE-API-06` (`EventBus`)**: Dual-semantic, scope-aware async pub/sub bus keyed by `EventTopic<T>`.
  - Capture optional typed ownership per `CTR-EVT-01` from the actual publisher before fan-out. Keep this mechanism domain-neutral and preserve existing scope filters, ordering and delivery behavior.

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
    /// Drains a bounded snapshot of pending observer events without waiting; Reliable receivers are unsupported.
    pub fn drain_observer_snapshot(&mut self) -> Option<Vec<EventEnvelope<T>>>;
}

pub struct EventBus { /* ... */ }
impl EventBus {
    pub fn new() -> Self;
    /// Publishes an event under `scope`, returning `CoreResult<u64>` whose `Ok` value is the
    /// monotonically generated event ID assigned to this publication — including when there are
    /// zero active subscribers.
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

`EventReceiver::drain_observer_snapshot` is a synchronous, nonblocking snapshot read. It returns `None` for `Reliable` receivers without consuming anything, and `Some(events)` for `Broadcast` and nonblocking observer receivers, including `Some(Vec::new())` when no positions are pending. At entry it captures the raw receiver's pending cursor-position count once, then polls only against that finite budget. Every consumed envelope uses one position, including envelopes rejected by the receiver's existing `ScopeFilter`; returned envelopes preserve receive order and already-filtered routing. Each observed lag skip of `n` positions increments the existing cumulative `lagged_count` by the full `n`, while the remaining snapshot budget is reduced by `n` with safe saturating conversion. The read stops when that budget is exhausted or no immediately available position remains. If concurrent publishing overwrites entries during the read and a lag skip crosses the captured boundary, the full observed skip is counted but no post-snapshot payload is read. The result is bounded by the existing private observer ring; no Tokio type or capacity constant is exposed.

This operation is an independent best-effort observer read, not a lossless drain, delivery confirmation, or shutdown admission latch. It does not alter existing `publish`/`recv` behavior, event ordering, `CTR-EVT-01` drain-time publication semantics, or `CTR-INV-02`.

- **`CORE-API-07` (`ConfigStore`, `ConfigSnapshot`, & Atomic Partial Hot Reload)**: Manages versioned immutable configuration documents and coordinates restart-aware atomic hot reload using the built-in `CONFIG_VALIDATE` hook and `CONFIG_RELOADED` / `CONFIG_RELOAD_FAILED` / `CONFIG_RESTART_REQUIRED` broadcast events. Restart-required field paths are declared during startup with a pure per-path semantic comparator and a stable comparator ID (raw JSON equality under ID `core.exact` by default), frozen after the startup validation pass, raw-reverted to their active subtrees in every applied snapshot when the comparator reports non-equivalence, and reported as value-free pending paths in that case. The same startup window registers synchronous post-commit observers under unique stable IDs; they run only for actual effective swaps while a separate synchronous commit gate is held, and a panicking observer terminalizes the store and the invoking root instead of being treated as a rejected reload. `ConfigSourceAuthority` is opaque and bound to one fresh store, available only at fresh construction or explicit builder delivery. No handle for an existing store may mint it. Only this authority exposes `replace_initial`, `propose_reload` and `propose_reload_with_snapshot`. `ConfigStore` has no public whole-document write entry point, even for hot-only updates. Reject use with a different store. No new source-specific knowledge belongs in Core.

```rust
// Spec: CORE-API-07
pub type ConfigValue = serde_json::Value;
pub type ConfigDocument = serde_json::Map<String, serde_json::Value>;

/// A non-empty array of object-key segments identifying one configuration value path.
/// Array indices are not segments; a path may name a field whose value is a scalar,
/// object subtree, or array, in which case the whole value is compared/reverted as one unit.
/// `Eq`/`Ord` compare the segment sequence lexicographically.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize)]
#[serde(transparent)]
pub struct ConfigPath(/* non-empty object-key segment array */);

impl ConfigPath {
    /// Rejects an empty path or any empty segment (`CoreError::Config`).
    pub fn new<I, S>(segments: I) -> CoreResult<Self>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>;
    pub fn segments(&self) -> &[String];
}

/// Pure, non-capturing semantic comparator attached to one restart-required path.
/// The first document is the active/base document; the second is the proposed/desired
/// document. `Ok(true)` means the values at `path` are equivalent for restart purposes,
/// so a raw representation difference is applied to the effective snapshot instead of
/// becoming pending. Implementations MUST be deterministic, inspect only the value at
/// `path` (including absence and that path's schema defaults), capture no environment,
/// perform no I/O or filesystem/symlink resolution, and return value-free errors.
pub type ConfigComparator =
    fn(&ConfigDocument, &ConfigDocument, &ConfigPath) -> CoreResult<bool>;

/// `Debug` renders only `version`/`updated_at_ms` and never the raw document.
#[derive(Clone)]
pub struct ConfigSnapshot {
    pub version: u64,
    pub updated_at_ms: u64,
    /* immutable root document */
}

impl ConfigSnapshot {
    pub fn version(&self) -> u64;
    /// Constructs a detached immutable snapshot from an already-merged raw document
    /// without creating, registering or mutating any `ConfigStore`.
    pub fn detached(document: ConfigDocument, version: u64, updated_at_ms: u64) -> std::sync::Arc<ConfigSnapshot>;
    /// Returns the full immutable root document for explicit trusted-extension access (used e.g. by `config_loader` to read the preset-override initial config during the startup layered merge).
    pub fn document(&self) -> &ConfigDocument;
    /// Deserializes a named section (e.g., `"agent_runtime"`, `"my_user_ext"`), returning `Ok(None)` if absent.
    pub fn section<T: serde::de::DeserializeOwned>(&self, namespace: &str) -> CoreResult<Option<T>>;
    /// Deserializes a named section or returns `T::default()` if absent.
    pub fn section_or_default<T: serde::de::DeserializeOwned + Default>(&self, namespace: &str) -> CoreResult<T>;
    pub fn raw_section(&self, namespace: &str) -> Option<&serde_json::Value>;
}

/// `Debug` inherits the safe `ConfigSnapshot` rendering for `current`/`candidate`.
#[derive(Debug, Clone)]
pub struct ConfigValidationPayload {
    pub current: std::sync::Arc<ConfigSnapshot>,
    pub candidate: std::sync::Arc<ConfigSnapshot>,
    pub changed_sections: Vec<String>,
    pub rejection_reason: Option<ConfigDiagnostic>,
}

#[derive(Debug, Clone)]
pub struct ConfigReloadedEvent {
    pub previous_version: u64,
    pub new_version: u64,
    /// Top-level sections whose raw JSON value differs between active and the applied effective document.
    pub changed_sections: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct ConfigReloadFailedEvent {
    pub active_version: u64,
    /// Value-free rejection reason; may name paths/comparator IDs but never raw values.
    pub reason: String,
}

/// Value-free notification that the complete pending restart-required path set changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigRestartRequiredEvent {
    /// Active snapshot version the pending paths are relative to (unchanged when the effective document is raw-equal to active).
    pub version: u64,
    /// Complete sorted set of registered restart-required paths whose desired value is
    /// comparator-non-equivalent to the active snapshot.
    pub pending_paths: Vec<ConfigPath>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum ConfigReloadStatus {
    /// The effective document raw-changed and no restart-required path is pending.
    Applied,
    /// At least one restart-required path is pending, whether or not the effective document changed.
    /// A pending-only reload reports `Partial` with an unchanged version.
    Partial,
    /// The effective document is raw-equal to active and no restart-required path is pending.
    Unchanged,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub struct ConfigReloadOutcome {
    pub status: ConfigReloadStatus,
    /// Active snapshot version after the transaction; unchanged when the effective document is raw-equal
    /// to active (including a pending-only `Partial`). Rejection returns `Err` without an outcome.
    pub version: u64,
    /// Complete sorted set of pending restart-required paths after the transaction.
    pub pending_paths: Vec<ConfigPath>,
}

pub const HOOK_CONFIG_VALIDATE: HookKey<ConfigValidationPayload> =
    HookKey::new("config.validate", HookErrorPolicy::FailFast);
pub const TOPIC_CONFIG_RELOADED: EventTopic<ConfigReloadedEvent> =
    EventTopic::new("config.reloaded", DeliveryMode::Broadcast);
pub const TOPIC_CONFIG_RELOAD_FAILED: EventTopic<ConfigReloadFailedEvent> =
    EventTopic::new("config.reload.failed", DeliveryMode::Broadcast);
pub const TOPIC_CONFIG_RESTART_REQUIRED: EventTopic<ConfigRestartRequiredEvent> =
    EventTopic::new("config.restart_required", DeliveryMode::Broadcast);

pub struct ConfigStore {
    /* active watch + startup-frozen restart registry and observer set + pending set
       + reload mutex + std commit gate + terminal latch */
}
impl ConfigStore {
    /// Creates a startup-open store at version `1`.
    pub fn new(initial: ConfigDocument) -> Self;
    /// Lock-independent read of the latest active snapshot; never takes the commit gate.
    pub fn current(&self) -> std::sync::Arc<ConfigSnapshot>;
    /// Lock-independent watch of committed snapshots; never takes the commit gate.
    pub fn subscribe(&self) -> tokio::sync::watch::Receiver<std::sync::Arc<ConfigSnapshot>>;
    /// Declares a restart-required configuration value path with the built-in exact raw-JSON
    /// comparator (stable ID `core.exact`; absence and JSON `null` are distinct) while startup is
    /// open (normally from `Extension::init`). Duplicate exact declarations are idempotent; a
    /// path already registered with a different comparator ID fails with `CoreError::Config`.
    /// After `freeze_startup` returns `CoreError::ConfigStoreStartupClosed { operation:
    /// "declare_restart_required" }`.
    pub fn declare_restart_required(&self, path: ConfigPath) -> CoreResult<()>;
    /// Declares a restart-required value path with a pure semantic comparator and its stable,
    /// non-empty ID. The comparator receives `(active document, desired document, path)` and
    /// returns `Ok(true)` when the values are equivalent for restart purposes. Registering the
    /// same path with the same ID again is idempotent and retains the first comparator even when
    /// a different function item is supplied; a different ID for the same path, or an empty ID,
    /// fails with `CoreError::Config` without changing the registry. Startup-only like
    /// `declare_restart_required`; after freeze returns `CoreError::ConfigStoreStartupClosed`
    /// with `operation: "declare_restart_required_with_comparator"`.
    pub fn declare_restart_required_with_comparator(
        &self,
        path: ConfigPath,
        comparator_id: &'static str,
        comparator: ConfigComparator,
    ) -> CoreResult<()>;
    /// Freezes the restart-required registry and observer set and marks the store reload-ready.
    /// Idempotent and irreversible.
    /// `Engine::init` calls this after the successful startup `HOOK_CONFIG_VALIDATE` pass and before `post_init`;
    /// standalone `Scope::new_root` users call it explicitly after startup setup.
    pub fn freeze_startup(&self) -> CoreResult<()>;
    /// Whether startup has been frozen and reload is available.
    pub fn is_startup_frozen(&self) -> bool;
    /// Complete registered restart-required path set, sorted and deduplicated.
    pub fn restart_required_paths(&self) -> Vec<ConfigPath>;
    /// Complete pending restart-required path set, sorted; registered paths whose desired value is
    /// comparator-non-equivalent to the active value. Empty before freeze and after every pending path
    /// becomes raw-equal or semantically equivalent.
    pub fn pending_restart_paths(&self) -> Vec<ConfigPath>;

    /// Startup-only synchronous post-commit observer registration (`CORE-INV-08`). The observer
    /// ID is a stable, non-empty `&'static str`, conventionally namespaced as `<feature>.<name>`,
    /// and unique within the store. The callback
    /// receives the previously active and the newly committed effective snapshot and runs in
    /// registration order while the commit gate is held, after the effective snapshot and pending
    /// set are installed and before `TOPIC_CONFIG_RELOADED` / `TOPIC_CONFIG_RESTART_REQUIRED` are
    /// published. It runs only when an effective raw change is actually committed (never for
    /// `replace_initial`, a rejected proposal, `Unchanged`, or a pending-only `Partial`). Callbacks
    /// MUST be short, synchronous, blocking- and I/O-free, and non-reentrant: they MUST NOT call
    /// `propose_reload`, `admit`, `with_reload_guard`, any startup-only method, or any API that may acquire the commit
    /// gate again. Empty/whitespace-only or duplicate IDs fail with `CoreError::Config` without
    /// changing the registry. After `freeze_startup` returns
    /// `CoreError::ConfigStoreStartupClosed { operation: "register_observer" }`.
    pub fn register_observer<F>(&self, observer_id: &'static str, observer: F) -> CoreResult<()>
    where
        F: Fn(&ConfigSnapshot, &ConfigSnapshot) + Send + Sync + 'static;

    /// Synchronous admission critical section for derived state that must not straddle an
    /// effective commit (for example an extension that caches derived configuration and must
    /// account each admitted operation exactly once per commit). Acquires the commit gate for
    /// reading, rejects a terminal store before invoking `admission`, then passes the current
    /// active snapshot by immutable reference and releases the gate on return. The closure MUST be
    /// short, blocking- and I/O-free, panic-free, and non-reentrant (no `propose_reload`, nested
    /// `admit`, nested `with_reload_guard`, or startup-only calls), and MUST NOT `.await`. Ordinary reads through `current`,
    /// `subscribe`, and `Scope::config` do not take this gate and remain lock-independent; `admit`
    /// is the only synchronous API that excludes an in-flight commit; `with_reload_guard` additionally excludes an entire reload transaction including asynchronous validation.
    pub fn admit<T>(&self, admission: impl FnOnce(&ConfigSnapshot) -> T) -> CoreResult<T>;
    /// Asynchronously acquires the same reload mutex used by `propose_reload` and invokes `guard`
    /// synchronously while no reload validation or commit transaction can run. Rejects a terminal
    /// store before invoking `guard`, then passes the stable active snapshot by immutable reference.
    /// The closure MUST be short, blocking- and I/O-free, panic-free, and non-reentrant (no
    /// `propose_reload`, nested `with_reload_guard`, `admit`, or startup-only calls), and MUST NOT
    /// `.await`; it returns a fallible result. Ordinary snapshot reads stay lock-independent. Use
    /// this, not `admit`, when owner validation or registration must serialize with an entire reload
    /// transaction including asynchronous validation.
    pub async fn with_reload_guard<T>(
        &self,
        guard: impl FnOnce(&ConfigSnapshot) -> CoreResult<T> + Send,
    ) -> CoreResult<T>;

    /// Terminal latch set when a commit observer panicked (`CORE-INV-08`): `None` while the store
    /// is healthy, otherwise a freshly constructed
    /// `CoreError::ConfigObserverPanicked { observer_id, version }` naming the first panicking
    /// observer and the committed effective version. Every later `propose_reload`, `admit`, and `with_reload_guard`
    /// returns the same latched error; `current`, `subscribe`, pinned `Scope::config`, and other
    /// non-gated snapshot reads, the committed snapshot, and its pending set remain available.
    pub fn terminal_error(&self) -> Option<CoreError>;

}

impl ConfigSourceAuthority {
    /// Startup-only (`CoreError::ConfigStoreStartupClosed` after freeze): replaces the initial snapshot document
    /// (e.g. after `config_loader` merges built-in defaults, its optional `PresetDefaults` service, TOML,
    /// the preset-override initial config, and environment overrides) without emitting `TOPIC_CONFIG_RELOADED`,
    /// keeping the current version. No commit observer runs for this startup install. Validation runs uniformly in the startup `HOOK_CONFIG_VALIDATE` pass.
    pub fn replace_initial(&self, scope: &Scope, merged: ConfigDocument) -> CoreResult<()>;

    /// Atomically reloads under the reload mutex:
    /// 1) rejects before `freeze_startup` (`CoreError::ConfigStoreNotReady`) or once terminal
    ///    (`CoreError::ConfigObserverPanicked`, before any validation);
    /// 2) validates the full desired candidate through `HOOK_CONFIG_VALIDATE`;
    /// 3) evaluates every registered path's comparator as `(active document, desired document, path)`;
    ///    any comparison `Err` rejects the whole transaction value-free (no commit, no restart event);
    /// 4) derives the effective candidate by raw-reverting exactly the comparator-non-equivalent paths
    ///    to their active subtree/absence, including all descendants under a pending path;
    /// 5) validates the effective candidate through `HOOK_CONFIG_VALIDATE` when it raw-differs from
    ///    desired (one pass total otherwise); either validation rejection aborts the transaction;
    /// 6) recomputes the pending set against the effective document as the prospective new active and,
    ///    only when it raw-differs from active, takes the synchronous commit gate, installs the effective
    ///    snapshot and pending set, and invokes registered observers in registration order with
    ///    `(previous, effective)`, bumping the version exactly once; when the effective document is
    ///    raw-equal to active, installs only the pending set without the gate or observers and keeps
    ///    the version;
    /// 7) releases the commit gate, then publishes `TOPIC_CONFIG_RELOADED` on an effective raw change and
    ///    `TOPIC_CONFIG_RESTART_REQUIRED` whenever the complete pending set changed.
    /// Any validation rejection or comparison error leaves active snapshot/version/pending unchanged
    /// and publishes `TOPIC_CONFIG_RELOAD_FAILED` with a value-free reason instead.
    /// If an observer panics, the remaining observers are not run; the already-installed effective
    /// snapshot and pending set are preserved, the store becomes terminal, the root work token of
    /// `scope` is force-cancelled before the gate is released (never a graceful shutdown request,
    /// so graceful drain is skipped), the normal `TOPIC_CONFIG_RELOADED` / restart-required
    /// notifications are still published (never `TOPIC_CONFIG_RELOAD_FAILED`), and the call returns
    /// `CoreError::ConfigObserverPanicked { observer_id, version }` for the committed version without
    /// exposing the panic payload. Later proposals and admissions fail with that latched error.
    pub async fn propose_reload(&self, scope: &Scope, desired: ConfigDocument) -> CoreResult<ConfigReloadOutcome>;
    /// Same transaction; on every success return the exact active snapshot selected inside it,
    /// even without an effective change. No extra observer, version change or event. The third element is the exact sorted set of pre-reversion comparator differences (step 4), including overlapping markers, not the recomputed pending set.
    pub async fn propose_reload_with_snapshot(&self, scope: &Scope, desired: ConfigDocument)
        -> CoreResult<(ConfigReloadOutcome, Arc<ConfigSnapshot>, Vec<ConfigPath>)>;
}

#[async_trait::async_trait]
pub trait ConfigReloader: Send + Sync {
    /// Triggers an immediate reload from the active config source(s); returns the same status/version/pending-path
    /// outcome (and readiness/rejection/terminal errors) as the underlying `ConfigStore::propose_reload`.
    async fn reload_now(&self) -> CoreResult<ConfigReloadOutcome>;
}
```

`ConfigStore` startup and reload semantics (`CORE-API-07`, `CORE-INV-05`, `CORE-INV-06`, `CORE-INV-07`, `CORE-INV-08`):

- **Startup readiness**: `ConfigStore::new` and `Scope::new_root` create a startup-open store at version `1`. `replace_initial`, both restart-path declaration forms (`declare_restart_required` and `declare_restart_required_with_comparator`), and `register_observer` are accepted only while startup is open; `propose_reload` returns `CoreError::ConfigStoreNotReady` until `freeze_startup` succeeds. `freeze_startup` is idempotent and irreversible; after it, every startup-only method (including `register_observer`) returns `CoreError::ConfigStoreStartupClosed { operation }` naming the attempted operation. `Engine::init` freezes after every `init` and the successful startup `HOOK_CONFIG_VALIDATE` pass, immediately before `post_init`; failed startup validation leaves the store unfrozen and the engine terminal `ShutDown`. Standalone roots that do not run an `Engine` MUST call `freeze_startup` explicitly after installing and declaring their startup configuration (and registering observers) to enable reload. Reload-before-freeze and post-freeze startup-method failures are lifecycle errors: they apply nothing and publish no configuration event.
- **Startup layering ownership**: `ConfigStore` installs only the final merged startup document via `replace_initial`. The process-root startup precedence in `CTR-INV-04` (`Built-in Defaults < PresetDefaults (config_loader startup service) < Global TOML < preset-override initial config < Environment Variables < Extension Overrides < Temporary Editor Overrides`) is applied by `rcode-config-loader` and preset entrypoints, not core; generic runtime Session/Agent override layers do not exist, and workspace project layers are Loader-owned isolated per-workspace projections (`CFG-API-13`) rather than additional layers in the root `ConfigStore` (`CTR-INV-04`, `CTR-INV-15`). A preset registers the optional `PresetDefaults` service on root `Services` before `Engine::init`; only `rcode-config-loader` consumes it, reading it once during `init` and retaining its `ConfigDocument` for startup and reload merges, an absent or empty service means no preset-defaults layer, it is inert when the loader is absent, and core adds no `EngineBuilder` or `ConfigStore` API for it.
- **Registry semantics**: restart-required paths are declared during startup (normally `Extension::init`) and are frozen thereafter; `post_init`, `run`, validators, and reload paths MUST NOT add or change them. `declare_restart_required` registers the built-in exact comparator (raw JSON deep equality, stable ID `core.exact`, absence distinct from `null`); `declare_restart_required_with_comparator` registers a stable non-empty `&'static str` comparator ID plus a `ConfigComparator` function pointer. Duplicate `(path, comparator ID)` registrations are idempotent and retain the first comparator even when a different function item is supplied; the same path with a different ID, an empty ID, an empty path, or an empty segment is rejected with `CoreError::Config` without changing the registry. Matching IDs contractually assert identical comparator semantics under the trusted-extension model. Comparators MAY encode schema/default normalization for their declared path (for example, treating an absent field as equivalent to its explicit schema default) provided they remain pure and path-local. Comparator implementations MUST be pure, deterministic, non-capturing `fn` pointers that inspect only the value at their declared path (including absence and that path's schema defaults) and MUST NOT mutate state, perform I/O, resolve filesystem paths or symlinks, block, or depend on environment/global state; they MUST return value-free errors and MUST NOT panic. Each comparison defines a path-local equivalence relation (reflexive, symmetric, transitive), so changes to unrelated paths cannot alter the result. Comparators are predicates only: they never rewrite, canonicalize, or normalize either document; an equivalent desired raw representation is applied unchanged. A path is an object-key segment array; absence and JSON `null` are distinct unless the comparator's schema semantics explicitly equate them. Nested declarations are independent markers and are not coalesced for classification or reporting. Each marker applies only to the value at its exact path; ancestor objects and sibling fields are not implicitly marked. Declarations identify schema locations, never runtime values or secrets.
- **Desired vs. effective**: for authorized source submissions under the reload mutex, the effective candidate is the desired document with exactly those registered restart-required paths whose comparator reports the desired value non-equivalent to the active value (called *pending* for this transaction) raw-reverted to their active value: when the path exists in the active snapshot, the entire desired subtree at that path is replaced by a deep copy of the active value (creating or replacing intermediate objects as needed); when absent, the entire desired subtree is removed at that path, pruning ancestor objects that are absent in the active snapshot and empty after removal. Raw reversion is subtree-scoped, so no desired-only descendant under a reverted pending path survives—including descendants with their own registered markers—and a nested marker under a pending ancestor cannot reintroduce its desired value. Conversely, when a path's comparator reports equivalence, its raw desired value—even if the representation differs from active—remains in the effective candidate, including raw changes under a semantically equivalent ancestor; a pending nested path still raw-reverts only its own subtree while other changes under the equivalent ancestor remain. All other (unmarked and comparator-equivalent) differences remain in the effective candidate. The active snapshot never contains desired-only raw values for pending restart-required paths.
- **Validation order and dual validation**: the full desired document is validated first: validators are invoked through `HOOK_CONFIG_VALIDATE` in ascending priority with `current` set to the active snapshot and `candidate` set to the full desired document. Only after that pass succeeds does `ConfigStore` evaluate every registered path's comparator with `(active document, desired document, path)`; any comparator `Err` rejects the entire transaction exactly like a validation failure. It then derives the effective candidate and, when the effective document raw-differs from the desired document, validates the effective document in a second pass with the same `current`; if effective and desired are raw-identical, exactly one pass runs. Each pass computes `changed_sections` by raw top-level comparison against `current`. Any comparison `Err`, validator `Err`, or `HookOutcome::ShortCircuit` rejects the entire transaction: active snapshot/version/pending set are unchanged, `TOPIC_CONFIG_RELOAD_FAILED` is published with a value-free reason, no `TOPIC_CONFIG_RESTART_REQUIRED` is published, and `Err(CoreError::ConfigReloadRejected { reason })` is returned. A comparator failure reason MAY name the path and comparator ID but MUST NOT contain configuration values, credentials, or other raw document content. Validators MUST be side-effect-free: read only immutable inputs (the payload and existing scope state/services), set `rejection_reason` at most (value-free when set), and MUST NOT mutate the store, declare paths, publish events, trigger reload/revert, retain candidate snapshots, or perform I/O.
- `ConfigDiagnostic` carries an owner, public field or rule label, stable reason code and actionable guidance (`CTR-API-05`). Validation rejections use it as `ConfigReloadRejected.reason`; its value-free display is the failed event reason. Keep stable graph and comparator identifiers where required. A hook failure or missing diagnostic is a validator contract failure: identify the responsible validator where known and advise checking its implementation, never publish the underlying exception.
- **Atomic apply and versioning**: the active snapshot is swapped at most once, after validation succeeds. Document sameness in this section means raw JSON deep equality, independent of comparator equivalence. If the effective document raw-equals the active document, no swap occurs, the version does not change, and no `TOPIC_CONFIG_RELOADED` is published; the status is `Partial` when pending paths remain (including a pending-only reload) and `Unchanged` when none remain (including clearing pending by semantic equivalence or reverting desired values). Otherwise the version increases by exactly one, including when the only differences are raw representation changes at comparator-equivalent restart paths; `TOPIC_CONFIG_RELOADED` reports previous/new versions and the raw changed top-level sections of the effective document, and the status is `Partial` when any pending paths remain and `Applied` when none remain. An applied comparator-equivalent raw change therefore bumps the version and reports `Applied` with no pending path rather than a restart requirement.
- **Pending paths**: after a successful source transaction the pending set is the complete sorted set of registered restart-required paths whose desired value is non-equivalent to the new active value under that path's comparator, computed before the atomic swap by evaluating `(effective document, desired document, path)` with the effective document as the prospective new active. Raw-reverting a desired value to its active value or satisfying the comparator's semantic equivalence removes that path from the pending set. Pending paths are reported in full (never merely newly changed paths) and carry no values. A non-empty pending set yields `Partial` even when the effective document and version did not change; an effective raw change may coexist with either a non-empty pending set (`Partial`) or no pending paths (`Applied`). Nested markers under a pending ancestor are still classified and reported independently even when the ancestor's raw reversion already subsumes them.
- **Restart event**: whenever the complete pending path set differs from the previous pending set (including becoming empty on reversion or semantic equivalence), `ConfigStore` publishes `TOPIC_CONFIG_RESTART_REQUIRED` with the post-transaction active version and the complete sorted pending paths, and no values or secrets. The event is not published when set membership is unchanged, even if desired pending values changed, and never for a rejected transaction. When both events occur, `TOPIC_CONFIG_RELOADED` is published before `TOPIC_CONFIG_RESTART_REQUIRED`. Notification failures do not roll back a committed snapshot and are logged via `tracing::warn!`.
- **Commit observers**: `register_observer` is startup-only and stores at most one observer per stable, non-empty ID in registration order; `freeze_startup` freezes the observer set together with the restart-path registry, so `post_init`, `run`, validators, and reload paths cannot add, replace, or remove observers (duplicate, empty, or whitespace-only IDs fail with `CoreError::Config` without changing the registry; after freeze every call returns `ConfigStoreStartupClosed`). Unlike service or hook registration, which `post_init` may still perform, observer registration cannot be deferred past `freeze_startup` because `Engine::init` freezes the store before `post_init`; extensions that need an observer register it from `init`. An observer receives `(previous, effective)` as immutable `&ConfigSnapshot` references and runs exactly once per actual effective swap, after the new active snapshot and pending set are installed, in registration order, synchronously, under the commit gate, and before any `TOPIC_CONFIG_RELOADED`/`TOPIC_CONFIG_RESTART_REQUIRED` publication. It never runs for `replace_initial`, a rejected transaction, `Unchanged`, or a pending-only `Partial` with an unchanged effective document. Store-internal registry and pending-set locks MUST be released (and `send_replace` completed) before any callback runs, so only the commit gate remains held; callbacks may read non-gated accessors and `current()` without deadlock. Observers exist for bounded derived-state updates such as replacing an extension-owned parsed configuration cache or recording a reload boundary; they MUST be short and bounded, with no blocking, I/O, `.await`, unbounded allocation, event publication, raw-value logging, or scope/store guard retention, and MUST NOT call `propose_reload`, `admit`, `register_observer`, `freeze_startup`, or `replace_initial`. The callback signature exposes no store or scope, and non-reentrancy is a hard contract because re-entering a gate-taking API from an observer deadlocks rather than erroring. Core does not enforce a callback timeout: because the gate stays held, a blocking observer stalls commits and gated admissions until it returns.
- **Commit gate and gated admission**: proposal serialization is unchanged: the async reload mutex still serializes every `propose_reload`/`ConfigReloader::reload_now` transaction, and validation and event publication stay outside the gate. The store adds a separate synchronous `std::sync::RwLock<()>` commit gate whose write guard, only when an effective swap occurs, spans the in-memory install of the effective `Arc<ConfigSnapshot>` and pending set plus the synchronous observer chain; it is acquired after every validation `.await`, is never held across an `.await`, and is dropped before event publication. `ConfigStore::admit` takes the read guard, checks the terminal latch, and runs a short synchronous closure over the current active snapshot, giving derived-state consumers (for example bounded admission accounting in a frontend extension) a single linearization point against commits; `admit` never takes the reload mutex, concurrent admissions may overlap, and a commit waits only for an active admission span. Readers that do not use `admit` may observe a newly committed snapshot before the observer chain completes; only `admit` provides the derived-state/commit linearization point, and `replace_initial` plus the startup freeze are not admission boundaries (admissions target the reload-ready steady state). `current()`, `subscribe()`, `Scope::config()`, pinned scopes, `pending_restart_paths()`, and `restart_required_paths()` do not take the gate and remain lock-independent. `admit` and `propose_reload` are non-reentrant with respect to observer/admission closures, extension locks touched by observers and admission closures MUST be acquired in a consistent order because both run while the gate is held, and the implementation MUST NOT expose a raw gate guard that callers could hold across `.await`.
- **Observer panic and terminality**: an observer panic is caught around the synchronous call (for example with `std::panic::catch_unwind` plus `AssertUnwindSafe`); the payload is discarded by the store, and no core code formats, inspects, logs, or returns it (in particular, no `panic_message` conversion), so it never enters the returned error, the events, `Debug`/`Display`, or `tracing` fields produced here. The remaining observers are not run. The already-installed effective snapshot (with its version bump) and pending set are preserved, so the commit is real and is not rolled back. While still holding the commit write guard, the store sets a terminal latch recording the panicking observer's stable ID and the committed effective version and force-cancels the invoking root's work token through `Scope::request_forced_shutdown()` (`CORE-API-03`) — never a graceful shutdown request, so graceful drain is skipped; only then is the gate released. Terminality is an explicit latch, never inferred from `std` mutex/gate poisoning (existing poison-recovery helpers must not hide it). After release, the normal value-free `TOPIC_CONFIG_RELOADED` is published for the committed version when the effective document changed, followed by `TOPIC_CONFIG_RESTART_REQUIRED` when pending membership changed; `TOPIC_CONFIG_RELOAD_FAILED` is never published for this transaction and no rejection path runs. The proposal returns `CoreError::ConfigObserverPanicked { observer_id, version }` naming the committed version, without the panic payload or any raw value; `ConfigReloadOutcome` is not returned even though the commit is visible through `current()` and the events. Every later `propose_reload` and `admit` returns the same latched error before validation or closure execution, while `terminal_error()`, snapshot reads, pinned scopes, and pending/registry accessors remain available. `Engine` surfaces the latch even when the reload caller caught or discarded the error (`CORE-API-02`).
- **Root ownership and cross-root limitation**: `ConfigStore` has no owning-root back-reference. `Scope::new_root` constructs the store inside its root `ScopeNode`, and every fork shares that same store, so the supported model is one store per scope tree; in that model `scope.request_forced_shutdown()` from any proposal scope (root or fork) cancels the exact owning root's work token. Because `ConfigStore::new` is public and `ConfigStore` is `Clone`, a caller can manually drive one store from scopes in independent root trees: the terminal latch is store-wide and shared by every clone, but only the root of the `scope` passed to the panicking `propose_reload` is cancelled, and an `Engine` observing a different root cannot see the latch unless it holds that store handle. This multi-root/unrelated-scope sharing is a documented limitation, not a supported cancellation contract; cancelling every referencing root would require a new root-binding/ownership API and is not part of `CORE-API-07`.
- **Return and pinning**: `propose_reload` and `ConfigReloader::reload_now` return `ConfigReloadOutcome` in the call result (never only via events) after a healthy transaction and its dependency-ordered notifications complete; a terminal observer panic returns `CoreError::ConfigObserverPanicked` instead, after the committed snapshot is visible through reads and the normal events are published. Only the active `Arc<ConfigSnapshot>`, the frozen registry/observer set, the terminal latch, and the pending path set are retained; desired and effective documents are dropped after the transaction. Pinned child scopes keep their pinned `Arc<ConfigSnapshot>` across every transaction and never observe desired, effective, or pending values; `replace_initial` and successful reloads only replace the active `Arc`.

`ConfigSnapshot`'s `Debug` MUST hide the entire raw document (only `version` and `updated_at_ms` MAY remain), while trusted extensions read raw configuration explicitly through `document()`/`raw_section()` (or typed sections through `section()`); `ConfigValidationPayload`'s `Debug` MUST inherit the same safe snapshot rendering. Raw credentials MUST NOT enter logs, events, or serialized snapshots; core never captures or interprets extension payloads (`CTR-INV-06`). Comparator IDs and declared paths MAY appear in value-free failure reasons, but comparator errors and reload rejection reasons MUST NOT contain raw values. Pending paths and restart events contain only segment arrays and versions, never values. `ConfigObserverPanicked` and `terminal_error()` carry only the stable observer ID and the committed version; panic payloads/messages and raw document values MUST NOT appear in errors, logs, events, or outcomes.

`ConfigSnapshot::detached` (`CORE-API-07`) is a synchronous, pure in-memory value constructor for callers (such as `config_loader` isolated workspace projections) that own an already-merged `ConfigDocument` and supply caller-meaningful `version` and `updated_at_ms` values (for example a projection revision and timestamp). It performs no I/O, runs no `config.validate` hooks, restart-path comparators/reversion, commit observers or reload transactions, and emits no `config.*` events or `watch` notifications; it creates no hidden `ConfigStore`, authority handle or subscription. The returned `Arc<ConfigSnapshot>` is a standalone immutable value supporting ordinary `Arc::ptr_eq` evidence identity and `fork_with_pinned_config` pinning, and its `Debug` still hides the raw document. Core learns no workspace, Session, projection or trust concepts and adds no `ConfigStore` or `Scope` API (`ARCH-INV-01`, `DIR-INV-10`); the constructor stays minimal within `CORE-INV-01`'s non-test LOC ceiling.
- **`CORE-API-11` (Owner-Static Configuration Value Resolution)**: `rcode-core` exports the domain-free, pure configuration value API owned by `CTR-API-05`: immutable `ConfigResolutionContext`, closed `ConfigValueErrorKind` / value-free `ConfigValueError`, `PathExpansion` / `PathResolver`, `DurationUnit` / `DurationResolver`, `ByteSizeResolver`, `CountResolver`, and the fixed-output `ConfigResolver<T>` contract. The API uses raw `serde_json::Value` as input and only `std` values as output; it performs no I/O, environment/current-directory lookup, async work, network, shell/process execution, or raw-document mutation. Each owner binds a non-empty static field label and policy in code, constructs and reuses context, invokes the resolver from its existing startup and desired/effective `HOOK_CONFIG_VALIDATE` handlers, and retains the typed result locally for that snapshot generation. `ConfigSnapshot::section<T>` remains ordinary raw serde deserialization; core does not inspect fields, discover resolvers, invoke a registry, or normalize typed values. Resolver errors map through the existing value-free startup/reload rejection paths before commit. Raw documents, comparators, restart paths, events, versions, pending sets, and pinned snapshots remain unchanged.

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

- **`CORE-API-09` (Graceful Quiescence & Drain)**: Core owns the domain-free three-phase cooperative drain contract. It never performs I/O, never captures or restores domain state, and never inspects extension state; extensions own their own graceful finalization/persistence under their own durable contracts.

```rust
// Spec: CORE-API-09
/// Graceful-drain fence phases, driven by `Engine` in `CORE-API-02` order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuiescePhase {
    /// Stop accepting new external ingress (listeners, CLI input, timers, watchers) while
    /// already-admitted work keeps running. Returns promptly without waiting for producers;
    /// trusted in-process internal admission stays open.
    StopIngress,
    /// Drain all accepted in-flight producers (turns, workers, subagents) and the publication/call
    /// futures they own to a clean boundary without cancelling their scopes and without emitting
    /// destructive close events. Trusted internal admission remains open and newly admitted work
    /// is drained too; producer ordering/joining is trusted, not enforced. After those joins, the
    /// extension MAY perform its own graceful finalization/persistence within this callback.
    DrainProducers,
    /// Seal the extension's own remaining internal admission gates and final queue fence (without
    /// discarding already-queued work or events), then drain read-only observers until every
    /// receiver is empty, so derived state reflects every event actually delivered during producer
    /// drain; it MAY then persist that owner-local state within this callback. The seal runs after
    /// the complete global `DrainProducers` pass. A non-compliant publication racing the seal/fence
    /// may be routed or lost with no deterministic outcome; after the fence completes and the read
    /// loop is frozen, later publications are not routed.
    /// Events already dropped by a lossy observer subscription are irrecoverable, counted as lag,
    /// and never fabricated or replayed.
    DrainObservers,
}
```

Drain semantics (`CORE-API-09`, `CORE-INV-09`):

- Core calls `quiesce` on every registered extension in every phase, including an extension whose own `run` task already returned `Ok` (natural exit). Such an implementation MUST be safe in that state: it returns `Ok` when nothing remains to drain and MUST NOT block on a `run` loop or receiver that has already exited.
- `quiesce` runs only during graceful drain (never on forced teardown). It MUST NOT cancel in-flight work or emit destructive close events; core bounds all three phases and any owner-local finalization inside them with the single absolute `with_drain_timeout` deadline and drops an in-progress future on expiry, so implementations must be cancel-safe. After satisfying a phase's ordering obligations, an extension MAY perform its own graceful finalization/persistence in that callback; no cross-extension atomic snapshot boundary exists, and core never logs, formats, or returns extension data.
- Quiescence is a trusted cooperative drain, not a kernel-enforced barrier. `StopIngress` seals external sources only and returns promptly; `DrainProducers` keeps admitting trusted internal in-process calls from already-admitted producers while it drains registered producers and the publication/call futures they own; after the complete global `DrainProducers` pass, each `DrainObservers` callback first seals that extension's own internal admission gates and final queue fence, then drains observers, and may persist owner-local derived state. An extension that publishes to or calls another extension during the drain window MUST order itself before the counterpart through the existing `after(consumer)`/dependency graph and MUST stop/join every producer, publication, and outbound call future it owns before its `DrainProducers` returns. Core performs no post-drain flush, no unbounded yield-until-quiet fixed point, and no verification of liveness: a violating publisher or caller can silently lose events even though `publish` returned `Ok` (zero-subscriber publication still returns `Ok(event_id)`); a violating publication racing a receiver's seal-to-fence window may be routed or lost with no deterministic outcome, while one arriving after the final fence completes and the read loop is frozen is not routed. No new `EventBus` admission API or additional phase is added. The root has no `quiesce` hook: root-owned publishers are stopped/joined before graceful shutdown is requested or encapsulated in an ordered registered `Extension`, because the kernel never drains them retroactively.
- Core captures nothing, stages nothing, commits nothing, and restores nothing. After all three quiesce phases return (or drain aborts), core force-cancels the root work token, drains remaining `run` tasks under the independent `with_shutdown_timeout`, aborts stragglers, and runs reverse-topological `shutdown`. A `quiesce` error aborts remaining drain and is the run-phase error; deadline expiry yields `CoreError::Timeout { operation: "graceful drain" }`; a fatal run error/panic or forced root cancellation aborts drain and returns per the existing precedence (`CORE-API-02`).

### Invariants

- **`CORE-INV-01`**: `rcode-core` non-test source (`src/`) remains concise (< 2,500 LOC ceiling, excluding `#[cfg(test)]`), audited across every non-test source.
- **`CORE-INV-02`**: Unique extension names, valid hard dependencies, and an acyclic combined dependency+`after` graph are enforced before `init` begins; lifecycle state transitions are strictly checked, and the startup `HOOK_CONFIG_VALIDATE` pass, restart-required registry freeze, and sequential `post_init` complete before `Initialized`; no external admission occurs before `run`, and no checkpoint backend check or restore exists.
- **`CORE-INV-03`**: Concurrent async access to `Scope`, `Services`, `HookRegistry`, `EventBus`, and `ConfigStore` is lock-safe, race-free, and never holds synchronous locks across `.await` points. The config commit gate is a synchronous `std` read/write lock held only across the in-memory effective swap, pending-set install, and synchronous observer chain; it is never held across an `.await`, and lock-independent snapshot reads (`current`, `subscribe`, `Scope::config`, pinned scopes) never acquire it.
- **`CORE-INV-04`**: Child `Scope` writes NEVER mutate parent `Scope` state; child `Scope::cancel()` NEVER cancels parent or sibling scopes.
- **`CORE-INV-05`**: `ConfigStore::propose_reload` is strictly atomic and restart-aware: under the reload mutex it validates the full desired document first, evaluates each registered path's pure comparator, rejects value-free on comparison error, raw-reverts exactly the comparator-non-equivalent paths (whole subtrees, descendants included), validates the effective document when it raw-differs from desired, and recomputes pending paths against the prospective new active. Rejection leaves the active `Arc<ConfigSnapshot>`, version, and pending set unchanged. On success it applies only comparator-equivalent and unmarked raw differences atomically, keeps comparator-non-equivalent desired values pending, invokes commit observers only for the actual effective swap, increments the version exactly once only when the effective document raw-differs from active (including representation-only changes at equivalent paths), and never mutates pinned child snapshots.
- **`CORE-INV-06`**: Restart-required path declarations—plain or with a comparator—and config observer registrations are accepted only before `ConfigStore::freeze_startup` (normally during `Extension::init`); `Engine::init` freezes after a successful startup validation pass and before `post_init`. A startup-open standalone store rejects reload with `CoreError::ConfigStoreNotReady` until explicitly frozen, and after freeze both declaration forms, `register_observer`, and `replace_initial` fail with `CoreError::ConfigStoreStartupClosed`.
- **`CORE-INV-07`**: Each restart-required path has at most one pure, non-capturing, deterministic comparator. Duplicate `(path, comparator ID)` registration is idempotent and retains the first comparator; a different ID for the same path, or an empty ID, is rejected with `CoreError::Config` without changing the registry. Comparators inspect only their path's value and schema defaults, perform no I/O or filesystem/symlink resolution, return value-free errors, and define a path-local equivalence relation; comparator errors reject reloads before commit.
- **`CORE-INV-08`**: Commit observers are registered once during startup under unique non-empty stable IDs, frozen with the restart registry, and invoked synchronously in registration order only for an actual effective swap, under the commit gate, after the new snapshot and pending set are installed and before event publication; they are short, non-blocking, non-reentrant, and never observe desired or rejected-only state. `ConfigStore::admit` is the only gated synchronous admission API and excludes commits for the duration of its closure while ordinary snapshot reads stay lock-independent. A panicking observer stops the chain, preserves the committed effective snapshot/version/pending set, sets a store-wide terminal latch naming the observer and committed version, force-cancels the root work token of the invoking `scope` (never a graceful shutdown request, so no graceful drain is started after the panic) before releasing the gate, publishes the normal value-free `config.reloaded` (then `config.restart_required` when pending membership changed) and never `config.reload.failed`, and returns `CoreError::ConfigObserverPanicked` without the panic payload; every later `propose_reload`/`admit` fails with that latch, and the `Engine` surfaces it even if the reload caller discarded the error.
- **`CORE-INV-09`**: Graceful drain is snapshot-free and cooperative, with no backend. `Engine` drives the three `QuiescePhase` passes (`StopIngress` reverse topological, one global `DrainProducers` reverse topological pass, `DrainObservers` topological) under a single absolute `with_drain_timeout` deadline before any destructive work cancellation, on graceful shutdown signal or natural all-`Ok` run-task exit exactly once. `quiesce` never runs on forced teardown, MUST NOT cancel in-flight work or emit destructive close events, and MUST be cancel-safe; an extension MAY perform its own graceful finalization/persistence inside a phase callback after satisfying phase ordering, with no cross-extension atomic boundary, capture, staging, commit, restore, or EventBus admission latch. Core calls `quiesce` on every registered extension including naturally exited `run` tasks; a `quiesce` error aborts remaining phases and is the run-phase error; deadline expiry drops the in-progress future without polling it again, skips remaining phases, and returns `CoreError::Timeout { operation: "graceful drain" }`; a fatal run error/panic or forced root work cancellation aborts drain. After drain completes or aborts, core force-cancels the root work token, drains remaining `run` tasks under the independent `with_shutdown_timeout`, aborts stragglers, and runs reverse-topological `shutdown` (which never drains or snapshots). Running run-task supervision and fatal/forced aborts follow `CORE-API-02` error precedence. The drain boundary is a trusted extension contract rather than a kernel-verified bus property: no-loss ordering is guaranteed only for compliant, already-admitted work and pre-seal queued events; a non-compliant publication racing a receiver's seal-to-fence window may be routed or lost, one arriving after the final fence completes and the read loop is frozen is not routed, and nothing is retroactively flushed.
- **`CORE-INV-10`**: `ConfigStore::with_reload_guard` shares the async reload mutex with `propose_reload`, rejects a terminal store with the same latched error before invoking its short synchronous fallible non-reentrant closure over the stable active snapshot, excludes an entire reload transaction including asynchronous validation, never holds the reload mutex across an `.await` inside the closure, and leaves ordinary snapshot reads lock-independent; pending values never become active, reserve no runtime ownership or IDs, and are never exposed to runtime consumers.

## What It MUST NOT Do

- **`CORE-EXC-01`**: MUST NOT contain domain concepts (sessions, agents, subagents, LLMs, tools, prompts, CLI).
- **`CORE-EXC-02`**: MUST NOT perform stdin/stdout, filesystem, or network I/O. Core performs no snapshot, capture, restore, or persistence; all durable storage I/O lives in extensions.
- **`CORE-EXC-03`**: MUST NOT contain a `build.rs` scanning extensions or depend on any extension/preset/build_support crate (`ARCH-INV-01`, `ARCH-INV-02`).
- **`CORE-EXC-04`**: MUST NOT hardcode domain hook or topic names inside core dispatch logic.
- **`CORE-EXC-05`**: MUST NOT contain default application behavior, UI components, or `main` entry-point logic.
- **`CORE-EXC-06`**: MUST NOT load dynamic libraries (`dlopen`) or external interpreters (`DIR-EXC-03`).

## Extension Points

- **`CORE-API-01` (`Extension`)**: Two-phase lifecycle + hard/soft dependency participation.
- **`CORE-API-03` (`Scope::register_service` / `get_or_init_service`)**: Typed capability sharing and child-scope capability shadowing.
- **`CORE-API-05` (`HookRegistry`)**: Typed ordered interception with `HookOutcome` and per-hook `HookErrorPolicy`.
- **`CORE-API-06` (`EventBus`)**: Dual-semantic, scope-filtered pub/sub messaging.
- **`CORE-API-07` (`ConfigStore`)**: Startup-frozen restart-required path registry with per-path semantic comparators, startup-frozen synchronous commit observers, a gated synchronous admission API, dual desired/effective validation, atomic partial reload with version/status/pending-path outcomes, value-free restart events, terminal observer-panic handling, and snapshot pinning.
- **`CORE-API-08` (`HOOK_SIGNAL_INTERRUPT`)**: Cooperative interactive interrupt delegation without core OS-signal I/O.
- **`CORE-API-09` (`QuiescePhase` / `Extension::quiesce`)**: Optional three-phase cooperative graceful drain (external ingress seal, producer drain, observer drain and owner-local finalization), driven under a dedicated drain deadline.

## Dependencies & Configuration

- **Crate Dependencies**:
  - `tokio` (minimal features: `rt`, `sync`, `time`, `macros`)
  - `tokio-util` (for hierarchical `CancellationToken`; no additional feature required)
  - `thiserror` (`CTR-ERR-01`)
  - `async-trait` (`CORE-API-01`)
  - `serde`, `serde_json` (`ScopeId` serialization and schema-agnostic `ConfigDocument`)
  - `tracing` (internal structured error logging for `HookErrorPolicy::IsolateAndLog` and lag warnings)
- **Dev-Only Test Dependency**: `tokio`'s `test-util` feature is enabled **only** through a `[dev-dependencies]` declaration, never in the production dependency declaration or published features, and no public API or runtime behavior depends on it. It exists solely for deterministic clock control (`tokio::time::pause`/`advance`) in `CORE-ACC-12` deadline-crossing tests; normal builds and the production `tokio` feature set (`rt`, `sync`, `time`, `macros`) are unchanged.
- **Forbidden Dependencies**: Zero HTTP, TLS, filesystem watchers, UI, or domain crates; zero dependency on `rcode-protocol`, `rcode-build`, or any extension. Core has no checkpoint backend or data-store dependency.
- **Configuration**: Accepts an initial `ConfigDocument` via `EngineBuilder::with_initial_config` (defaults to empty map) and two independent durations via `with_drain_timeout` and `with_shutdown_timeout`; it performs no file/env I/O itself.

## Acceptance / Verification

- **`CORE-ACC-01`**: Unit tests verify `Scope::new_root`, `fork()` / `fork_pinned()` and `fork_with_pinned_config(snapshot)` (pins the exact supplied `Arc<ConfigSnapshot>` by `Arc::ptr_eq`, retains it across root `ConfigStore` reloads, propagates to child `fork_pinned()`/`fork_supervised()` via `config()`, leaves `scope.config_store()` and unpinned siblings on the live root store, and keeps derived `child_token()` cancellation unchanged), local vs. inherited state lookup, ordered root-to-self `get_ordered_local_values` reads (omitting scopes without a local value and preserving parent immutability), atomic `update_local` concurrency without lost updates, `CoreError::StateTypeMismatch` on colliding key types, `Services` inheritance/shadowing for both concrete types and `dyn Trait` objects (`T: ?Sized`), and hierarchical `CancellationToken` isolation (child cancel does not cancel parent/sibling; parent cancel cancels all descendants).
- **`CORE-ACC-02`**: Unit tests verify `HookRegistry` ascending `priority` + registration tie-breaking, payload mutation across chained hooks, `HookOutcome::ShortCircuit` halting, `FailFast` error propagation (`CoreError::HookExecutionFailed`), and `IsolateAndLog` error AND panic resilience. They also verify `has_handlers` returns false for an empty registry, sees successful same-name registration even through a different payload type, shares visibility across registry clones and forked scopes, and does not expose registrations from independently created registries or root scopes. Deterministically controlled registration/query races verify that registration linearized before the query read is observed, while registration linearized afterward does not change that result but is visible to subsequent queries and triggers; query tests also verify no handler invocation or payload access/mutation and no change to trigger behavior.
- **`CORE-ACC-03`**: Unit tests verify `ExtensionRegistry` duplicate-name rejection and `replace`, `EngineBuilder` `with_registry`/`register`/`replace`, DAG topological ordering with both `depends_on()` and optional `after()`, missing hard dependency rejection, cycle detection, startup `HOOK_CONFIG_VALIDATE` pass, `init`/validation failure reverse-rollback, concurrent `run` supervision, and guaranteed reverse-order `shutdown`. Deterministic lifecycle ordering verifies every `init` completes in topological order, then the startup `HOOK_CONFIG_VALIDATE` pass runs, then the restart-required registry freezes, then `post_init` runs sequentially in the same topological order before any `run` starts; a `post_init` attempt to declare a restart-required path (with or without a comparator) returns `CoreError::ConfigStoreStartupClosed` and leaves the frozen registry unchanged (propagating it triggers the normal `post_init` failure rollback). A failing startup validation leaves the registry unfrozen. A failing `post_init` invokes reverse-order `shutdown` for all initialized extensions, force-cancels the root work token, and leaves the `Engine` terminal `ShutDown` so a subsequent `run()` fails with `CoreError::InvalidLifecycleState`; registrations made before the failure may remain visible in the cancelled root `Scope`, and recorded external side effects are not rolled back. After the last `post_init`, the engine reports `Initialized` with no backend check or restore step and no external admission until `run()`.
- **`CORE-ACC-04`**: Unit tests verify `EventBus` `Reliable` non-dropping backpressure, `Broadcast` `Arc<T>` sharing and lag counting, `subscribe_observer` non-blocking delivery on `Reliable` topics, closed-receiver pruning without memory leaks, zero-subscriber `Ok(event_id)` publish returning the generated event ID, `ScopeFilter::All`/`Exact`/`Subtree` routing, and `EventTypeMismatch` rejection.
  - `EventReceiver::drain_observer_snapshot` returns `None` without consuming a `Reliable` event, and returns `Some(empty)` for an empty observer. Observer tests verify one entry-time position budget, FIFO output, scope-filtered envelopes consuming budget without being returned, and that a concurrent overwrite's full lag count is recorded while a skip crossing the snapshot boundary saturates the remaining budget and never returns post-snapshot payloads. The call never waits; ordinary `recv` and graceful-drain-time semantics remain unchanged.
- **`CORE-ACC-05`**: Unit tests verify startup `replace_initial` (accepted before freeze, rejected with `CoreError::ConfigStoreStartupClosed` after, version unchanged, no `config.reloaded`), `freeze_startup` readiness, basic `propose_reload` commit/rejection behavior, and `HOOK_SIGNAL_INTERRUPT` `ShortCircuit` vs `Continue` behavior. `Debug` rendering of a `ConfigSnapshot` and a `ConfigValidationPayload` containing a unique credential sentinel in the raw document omits the sentinel entirely while `version`/`updated_at_ms` remain visible; trusted extensions still read the raw document via `document()`.
- **`CORE-ACC-06`**: Line count check confirms `core/src/` stays under 2,500 non-test LOC (`CORE-INV-01`); the audit embeds sources at compile time and performs no runtime I/O.
- **`CORE-ACC-07`**: Deterministic startup-registry tests verify that `ConfigStore::new` and `Scope::new_root` create a version-`1` startup-open store where `is_startup_frozen()` is false, on the paired authority before freeze `propose_reload` returns `CoreError::ConfigStoreNotReady`, `replace_initial` succeeds, valid `declare_restart_required` calls succeed (including nested paths and exact duplicates), and an empty path/segment is rejected with `CoreError::Config`. They verify `declare_restart_required_with_comparator` accepts a non-empty stable ID and stores the path, rejects an empty comparator ID with `CoreError::Config` without changing the registry, treats a duplicate `(path, ID)` registration as idempotent while retaining the first comparator (proved by a subsequent reload whose outcome follows the first function rather than a differing second function registered under the same ID), and rejects a different ID for an already-declared path with `CoreError::Config` without changing the registry or first comparator. They verify `restart_required_paths()` is sorted/deduplicated, `pending_restart_paths()` is empty, repeated `freeze_startup()` is `Ok`, and after freeze `is_startup_frozen()` is true while `replace_initial` and both declaration forms return `CoreError::ConfigStoreStartupClosed { operation }` naming the attempted operation. Engine tests verify declarations made in `init` are present, a successful startup validation freezes the registry before the first `post_init` (whose declaration attempt, with or without a comparator, returns `ConfigStoreStartupClosed` and leaves the registry unchanged), an engine with no declared paths still freezes the empty registry and permits reload, and a failed startup validation leaves the store unfrozen and the engine terminal. Neither a pre-freeze reload nor a post-freeze startup-method failure publishes a configuration event.
- **`CORE-ACC-08`**: Deterministic partial-reload tests verify: (a) a desired change only at an exact restart-required path runs both desired and effective validation passes, leaves active document/version unchanged, returns `ConfigReloadStatus::Partial` with the full pending path set and the unchanged version, emits no `config.reloaded`, and emits exactly one `config.restart_required`; repeating an equivalent desired change with the same pending set emits no further restart event; (b) reverting that path to its active value clears pending, returns `ConfigReloadStatus::Unchanged` with the unchanged version, emits no `config.reloaded`, and emits one `config.restart_required` with an empty path set; (c) starting from the cleared pending set, a desired change with both marked and unmarked differences applies only the unmarked differences, increments the version exactly once, returns `Partial` with the full pending set, and publishes `config.reloaded` before `config.restart_required`; (d) an unmarked-only change from an empty pending set returns `Applied`, increments once, and publishes no restart event; the same change while a pending set is non-empty returns `Partial`, increments once, and keeps that pending set without a restart event; a change that reverts all pending values and also changes unmarked fields returns `Applied`, increments once, and publishes exactly one empty-set restart event; (e) a no-op desired document with no previous pending paths returns `Unchanged` with no version change and no events; (f) rejection by either the desired or the effective validation pass aborts the whole transaction, leaving active snapshot/version/pending unchanged, publishing `config.reload.failed` with a value-free reason, emitting no `config.reloaded` and no restart event, and returning `CoreError::ConfigReloadRejected`; (g) identical desired/effective documents invoke each validator exactly once; (h) absent-versus-`null` differences are pending under the exact comparator and reversion prunes only ancestor objects absent in active and empty after removal; (i) concurrent proposals are serialized by the reload mutex with no lost updates, verified with a gated validator rather than sleeps; (j) a pinned child scope retains its original `Arc<ConfigSnapshot>` across applied, partial, and rejected reloads and never observes desired values; (k) `ConfigReloader::reload_now` returns the same status/version/pending outcome and readiness errors as `propose_reload`; (l) restart-event payloads contain only the version and sorted full path segment arrays, with a credential value sentinel present in the desired document absent from every event and outcome; (m) a comparator reporting a raw representation change equivalent applies the desired raw representation: the version increments exactly once, the status is `Applied`, the pending set stays empty, `config.reloaded` reports that top-level section, no `config.restart_required` is emitted, and the new active snapshot exposes the desired raw representation (for example an absent field versus its explicit schema default, or equivalent lexical formatting) instead of deferring it; (n) after a passing desired validation pass, a comparator `Err` rejects the whole transaction value-free: active snapshot/version/pending are unchanged, exactly one `config.reload.failed` has a reason naming the path/comparator ID but omitting a credential sentinel, no `config.reloaded` and no restart event are emitted, and `CoreError::ConfigReloadRejected` is returned; a desired-pass rejection occurs before comparator evaluation so its reason wins; (o) raw reversion of a pending ancestor replaces or removes the whole subtree including descendants: desired-only descendants under the ancestor are absent from the effective document, a nested marker (pending or equivalent) cannot restore a desired value under the pending ancestor, nested pending markers remain independently reported in sorted order, the effective document is validated in a second pass, and when the ancestor is absent in active the subtree is removed with only ancestors absent in active and empty after removal pruned; (p) a comparator-equivalent ancestor with a non-equivalent nested marker reverts only the nested raw value while other raw changes under the ancestor apply, the effective document raw-differs from desired so the second effective validation pass runs, the version increments once, and the result is `Partial` with the nested pending path; (q) raw document `changed_sections` semantics are unchanged: an applied representation-only change lists its top-level section even though its path is comparator-equivalent, a raw-equal effective document emits no `config.reloaded` and reports no changed sections, and when the same transaction also changes the pending set, `config.reloaded` is published before `config.restart_required` with one version bump. Exercise source semantics through the bound authority. Verify wrong-store rejection, startup freeze, private coordinator delivery and that a store alone cannot submit any configuration document. Verify that the authority receipt distinguishes actual reversion paths from pending membership under overlapping parent/child comparators without additional events.

- **`CORE-ACC-09`**: Deterministic tests verify observer registration, invocation, and the commit/admission gate: (a) `register_observer` accepts two unique non-empty IDs before freeze; empty, whitespace-only, and duplicate IDs return `CoreError::Config` without changing the registry; `freeze_startup` freezes the observer set, after which every `register_observer` call returns `ConfigStoreStartupClosed { operation: "register_observer" }`, including from `post_init`; (b) a committed effective change invokes both observers exactly once in registration order with the previous and effective snapshots whose versions and documents match the pre/post active values, and `current()` inside a callback already returns the effective snapshot; (c) no observer runs for `replace_initial`, a rejected proposal, an `Unchanged` proposal, or a pending-only `Partial` with an unchanged effective snapshot, while a `Partial` whose effective document raw-changed does invoke them once; (d) `admit` returns its closure value over the active snapshot and excludes a concurrent commit: with an admission closure held on a channel and a `propose_reload` started on another task, the closure observes the pre-commit snapshot, the observer and `config.reloaded` are not observed until the admission releases, after which exactly one commit proceeds and a subsequent admission observes the post-commit snapshot; concurrent admissions may overlap; (e) while `propose_reload` holds the reload mutex and awaits a gated validator, `current()`, `subscribe()`, `Scope::config()`, and `admit` all return the old snapshot without waiting on the commit gate, proving ordinary reads stay lock-independent and proposal serialization is unchanged; (f) two concurrent proposals still serialize on the reload mutex with no lost updates.
- **`CORE-ACC-10`**: Deterministic observer-panic tests register two observers whose first callback panics with a unique sentinel message and whose second records invocation, then commit an effective change with a non-empty pending set: the second observer is not invoked; the returned error is `CoreError::ConfigObserverPanicked { observer_id, version }` for the first observer and the committed version, and neither its `Display`/`Debug` nor `terminal_error()` contains the sentinel or any raw document value; `current()` exposes the committed effective snapshot and `pending_restart_paths()` the expected pending set, so both survive the panic; a child pinned before the transaction keeps its pinned snapshot, and a child pinned after the commit sees the committed one; the root work token of the proposal scope is already cancelled when the call returns; exactly one normal `config.reloaded` with the correct previous/new versions and changed sections is received, followed by exactly one `config.restart_required` when pending membership changed, and no `config.reload.failed` is received; a later `propose_reload` and `admit` return the same latched error and the admission closure does not run, while `current()` remains readable. Engine tests use an extension whose `post_init` or `run` calls `propose_reload` and deliberately discards the returned error: `Engine::init` or `Engine::run` still returns `ConfigObserverPanicked`, reverse-topological `shutdown` runs, the root remains cancelled, and the engine is terminal `ShutDown` (a subsequent `run()` yields `InvalidLifecycleState`). A standalone store manually shared with two independent `Scope::new_root` scopes cancels only the root passed to the panicking proposal while both roots' later proposals/admissions through that store return the latch, documenting the cross-root limitation from `CORE-API-07`.
- **`CORE-ACC-11`**: Deterministic graceful-drain tests use test-local extensions, never the filesystem or a backend: (a) `EngineBuilder::build()` accepts a composition without any checkpoint participation, participant ID, or backend and `Engine::init` reaches `Initialized` with no backend service present; (b) both `request_shutdown()` and natural all-`Ok` run-task exit invoke `quiesce` exactly once per registered extension, in `StopIngress` reverse topological order, then one global `DrainProducers` reverse topological pass, then `DrainObservers` topological order, with the root work token still uncancelled until all phases return or drain aborts; (c) an extension whose `run` task already returned `Ok` receives every phase and returns `Ok` promptly without blocking on its exited loop or receiver; (d) an extension may persist owner-local state inside its `DrainProducers`/`DrainObservers` callback only after fulfilling that phase's join or drain obligations; no core capture, staging, commit, restore, or cross-extension atomic boundary runs after the phases; (e) forced root cancellation skips all `quiesce` calls and returns `Ok` unless a fatal run error or terminal config latch is present; child `Scope::cancel()` neither cancels the root work token nor fires the shutdown signal; (f) a panicking config observer force-cancels the root work token without using the shutdown-intent token, so an observed panic makes the engine skip graceful drain while still returning the latch.
- **`CORE-ACC-12`**: Deterministic lifecycle/timing tests use controllable extension gates and paused Tokio time, asserting ordering without sleeps: (a) graceful `request_shutdown()` fires only the shutdown-intent token (work token stays live), and `quiesce` runs `StopIngress` reverse topological, then `DrainProducers` reverse topological, then `DrainObservers` topological, with the root work token kept live until every phase returns or drain aborts; (b) `with_drain_timeout` bounds all quiesce phases and owner-local finalization independently of `with_shutdown_timeout`: expiry drops the in-progress `quiesce` future (observed by a drop guard, without polling it again), skips remaining phases, returns `CoreError::Timeout { operation: "graceful drain" }`, then cancels the root work token and drains run tasks under the ordinary shutdown timeout; absent `with_drain_timeout` does not time out; (c) a `quiesce` error aborts remaining phases, becomes the run-phase error, and still triggers root cancellation, ordinary run-task drain, and reverse-topological `shutdown`; (d) a fatal `run` error or panic, or a `request_forced_shutdown()` during drain, aborts remaining phases immediately and returns per `CORE-API-02` precedence; (e) natural all-`Ok` run-task exit runs the same graceful drain exactly once; (f) `Engine::shutdown()` without `run` never invokes `quiesce`; (g) a delayed pre-admitted publication is delivered: a producer extension holds an in-flight publication future created before `StopIngress`; releasing it during that extension's `DrainProducers` (after the consumer sealed external ingress but before the complete global pass ends) publishes the event, the reverse-topologically later consumer admits and drains it because its internal gate is still open, and its owner-local observed derived state contains the effect exactly once; (h) the internal seal and its fence bound deterministic behavior: at the start of the consumer's `DrainObservers`, a newly attempted internal call is refused through the extension's existing gate; a publication attempted after that receiver's fence has completed and its read loop is frozen is not routed or drained into derived state, while a publication racing the seal-to-fence window is allowed to be routed or lost without a deterministic assertion, `publish` still returns its normal `Ok` (zero subscribers included), and drain continues; (i) root producer discipline: a test-local root-owned publisher is either joined before `request_shutdown()` or encapsulated in an ordered registered extension whose `DrainProducers` joins it, and its publication effect is observed; the root has no `quiesce` invocation, and an event published through the root scope after the receiver's final fence completed and its read loop is frozen is not routed or drained, while `publish` still returns `Ok` and the engine neither adds a hidden post-drain flush nor fails drain solely because of it.
- **`CORE-ACC-13`**: Deterministic reload-guard tests verify that while `propose_reload` holds the reload mutex and awaits a gated validator, a concurrent `ConfigStore::with_reload_guard` waits without invoking its closure; once the reload commits or rejects, the guard receives the stable post-transaction active snapshot and its fallible closure result propagates; a guard holding the reload mutex blocks a concurrent `propose_reload` before validation; ordinary `current()`/`subscribe()`/`Scope::config()`/`admit` remain non-blocking during the guard; a terminal store rejects `with_reload_guard` with the latched error before invoking its closure; and sequential or concurrent guard calls serialize without lost updates.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `CORE-DEC-01` | Hierarchical `Arc`-backed `Scope` unifying `Services`, local/inherited `State`, `EventBus`, `HookRegistry`, `ConfigStore`, and child `CancellationToken` | Flat `&Context` without `EventBus`/`HookRegistry` access; `&mut Context` | Fixes the P0 inability of extensions to access bus/hooks/spawn tasks and natively supports multi-session & subagent isolation with zero domain logic in core. |
| `CORE-DEC-02` | Self-defined `BoxFuture<'a, T>` type alias in `rcode-core` | Pull `futures-util` into `rcode-core` | Avoids unnecessary core dependency while keeping `HookRegistry` ergonomic. |
| `CORE-DEC-03` | Remove `build.rs` codegen from `rcode-core` and move it to `build_support/` (`rcode-build`) | Keep `build.rs` inside `rcode-core` | Eliminates the Cargo circular dependency between `rcode-core` and extensions (`ARCH-DEC-02`). |
| `CORE-DEC-04` | Store schema-agnostic `serde_json::Map` in `ConfigSnapshot` and deserialize strongly typed sections lazily per extension | Hardcode central config struct in `rcode-core` | Allows arbitrary user extensions to own private config namespaces and participate in atomic hot reload without editing `rcode-core` (`DIR-INV-04`). |
| `CORE-DEC-05` | Startup-frozen core `ConfigPath` registry with a pure per-path semantic comparator and stable comparator ID, dual desired/effective validation, raw-subtree partial reversion, and full pending-path outcome with a value-free `config.restart_required` event | Reject every reload touching a restart-only field; raw-only comparison without schema/default normalization; enforce markers only inside `config_loader`; expose desired/pending values in events; allow post-startup registry mutation | Applies every safe raw change immediately (including representation-only changes at semantically equivalent restart paths) while giving CLI, daemon, loader, and user extensions one core-owned enforcement point, stable version semantics, and a restart signal that cannot leak configuration values. |
| `CORE-DEC-06` | Startup-frozen synchronous post-commit observers with unique stable IDs plus a separate `std::sync::RwLock` commit gate and gated synchronous `admit` API, and a store-terminal observer-panic latch that preserves the commit, publishes normal value-free events, cancels the invoking root work token before gate release, and surfaces `ConfigObserverPanicked` to the Engine | Running observers asynchronously after publication; gating `current()`/`subscribe()`/`Scope::config()`; exposing the store or scope to callbacks; propagating the panic payload or publishing `config.reload.failed` for a committed transaction; rolling back the committed snapshot/pending set on panic | Lets extension-owned derived state update atomically with the effective snapshot, gives admissions one linearization point against commits without slowing ordinary snapshot reads, and turns a panicking observer into one deterministic restart signal instead of a torn, silently ignored, or misreported commit. |
| `CORE-DEC-07` | Snapshot-free graceful-drain lifecycle: optional `Extension::quiesce` with trusted three-phase ordering (prompt external seal, producer drain with internal admission still open, internal seal plus observer drain), owner-local graceful finalization permitted only inside quiesce callbacks, a dedicated `with_drain_timeout` deadline independent of `with_shutdown_timeout`, separate graceful shutdown-intent vs. forced work-cancellation tokens, and no global checkpoint, restore, or backend | A global checkpoint/restore mechanism or backend in `rcode-core`; mandatory per-extension/root participation declarations; core performing persistence I/O; a single conflated root cancellation token; racing a drain phase against cancellation; timing out graceful drain with the ordinary run-task shutdown window; a kernel-enforced bus drain barrier or an unbounded yield-until-quiet fixed point | Keeps `rcode-core` domain-free, I/O-free, and free of cross-extension snapshot coordination while preserving deterministic ordering and graceful owner-local persistence; separates "stop admitting and drain" from "abort work" so graceful close can finish without killing live turns, and makes extensions explicitly responsible for their own durability. |
