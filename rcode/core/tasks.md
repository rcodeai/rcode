# Core Microkernel Tasks (`rcode-core`)

- [x] Crate scaffolding at `core/Cargo.toml` and `core/src/lib.rs` with minimal approved dependencies (`CORE-INV-01`, `CORE-EXC-01..06`)
- [x] `CoreError` & `CoreResult` error model (`CTR-ERR-01`)
- [x] Typed key primitives: `StateKey<T>`, `HookKey<P>` (`HookOutcome`, `HookErrorPolicy`), `EventTopic<T>` (`DeliveryMode`), `EventEnvelope<T>` (`CTR-API-01`, `CTR-EVT-01`, `CTR-HOOK-01`)
- [x] Hierarchical `Scope` (`ScopeId`, `new_root`, `fork`, `fork_pinned`, `?Sized` `Services` keyed by `TypeId::of::<Arc<T>>()`, local/inherited state, atomic `update_local`, child `CancellationToken`) (`CORE-API-03`, `CORE-INV-03`, `CORE-INV-04`)
- [x] `HookRegistry` with priority + tie-breaking, payload mutation, `ShortCircuit`, `FailFast`/`IsolateAndLog` policies, zero-dep future panic catching, and `HOOK_SIGNAL_INTERRUPT` (`CORE-API-05`, `CORE-API-08`, `CORE-ACC-02`)
- [x] Dual-semantic `EventBus` (`Reliable` + `Broadcast` + non-blocking `subscribe_observer`, dead-receiver pruning, `ScopeFilter::All`/`Exact`/`Subtree`, zero-subscriber safety, `EventTypeMismatch`) (`CORE-API-06`, `CORE-ACC-04`)
- [x] Atomic `ConfigStore` & `ConfigSnapshot` (`document()`, `replace_initial()`, `HOOK_CONFIG_VALIDATE`, `TOPIC_CONFIG_RELOADED`, `TOPIC_CONFIG_RELOAD_FAILED`, two-phase reload) (`CORE-API-07`, `CORE-INV-05`, `CORE-ACC-05`)
- [x] `Extension` trait, `ExtensionRegistry`, and two-phase `Engine`/`EngineBuilder` (`with_registry`/`register`/`replace`, `depends_on` + `after` DAG, startup `HOOK_CONFIG_VALIDATE` pass, init rollback, concurrent `JoinSet` run, reverse shutdown) (`CORE-API-01`, `CORE-API-02`, `CORE-API-04`, `CORE-INV-02`, `CORE-ACC-03`)
- [x] Unit tests covering `CORE-ACC-01..05` and LOC audit (`< 2,500` non-test LOC, `CORE-ACC-06`)
- [x] Deterministic checkpoint lifecycle acceptance: participation and mandatory-backend validation, `InMemoryCheckpointBackend` newest-generation two-phase restore with all-or-nothing rollback and fail-closed participant/schema mismatch, gated stage/commit backends asserting quiesce-phase order before capture, dedicated preparation-deadline abort before commit, non-cancellable commit, and forced teardown skipping checkpointing (`CORE-ACC-03`, `CORE-ACC-11`, `CORE-ACC-12`)
- [x] Add base-1000 decimal `CountResolver` (`k|m|g|t`, exact checked integer scaling) under `CORE-API-11` / `CTR-API-05`, verified within `< 2,500` non-test LOC (`CORE-ACC-06`).
