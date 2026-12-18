# Extensions Directory Specification

- **Status**: `Approved`
- **Tier**: `Container`
- **ID Prefix**: `EXT`

## Purpose

Defines the container rules for official first-party extensions under `extensions/`. Official extensions are decomposed into 8 orthogonal crates implementing all domain, storage, provider, tooling, configuration, frontend, and observability capabilities outside `rcode-core` (`DIR-INV-01`, `DIR-INV-02`, `ARCH-INV-01`).

Checkpoint participation is part of the mandatory `rcode_core::Extension` contract for every child extension (`EXT-INV-07`, `CORE-API-09`): each one explicitly declares `Stateless` or supplies its `CheckpointParticipant`, contributes `quiesce` fences for every ingress, producer, internal-admission, or observer role it owns, and joins its own producer/publication futures before its `DrainProducers` returns. Workspace-level shared components such as `rcode/checkpoint_support/` are not members of this container: compositions register them explicitly (`CTR-INV-05`), and this container's participation rules do not apply to them.

## Structure & Naming Conventions

```text
extensions/
├── spec.md                   # This container specification
├── vault/                    # Package: rcode-vault
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   └── src/lib.rs
├── agent_runtime/            # Package: rcode-agent-runtime
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   └── src/lib.rs
├── session_store/            # Package: rcode-session-store
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   └── src/lib.rs
├── llm_providers/            # Package: rcode-llm-providers
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   └── src/lib.rs
├── tool_runtime/             # Package: rcode-tool-runtime
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   └── src/lib.rs
├── config_loader/            # Package: rcode-config-loader
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   └── src/lib.rs
├── frontend_cli/             # Package: rcode-frontend-cli
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   └── src/lib.rs
├── frontend_daemon/          # Package: rcode-frontend-daemon
│   ├── Cargo.toml
│   ├── spec.md
│   ├── tasks.md
│   └── src/lib.rs
└── observability/            # Package: rcode-observability
    ├── Cargo.toml
    ├── spec.md
    ├── tasks.md
    └── src/lib.rs
```

- Directory names use `snake_case` (`extensions/<name>/`).
- Cargo package names use `rcode-<kebab-case-name>` (`CTR-INV-06`).

## Child Entry Requirements

- **`EXT-INV-01` (Crate Root Layout)**: Every child extension MUST reside at `extensions/<name>/` and contain `Cargo.toml`, `spec.md`, `tasks.md`, and `src/lib.rs` at the crate root.
- **`EXT-INV-02` (Extension Trait & Static Discovery Metadata)**: Every child extension MUST:
  - Implement `rcode_core::Extension` (`CORE-API-01`) with a unique `name()`, explicit `depends_on()` (hard) and `after()` (soft) declarations, and `init(&Scope)` / `run(Scope)` / `shutdown(&Scope)` lifecycle methods.
  - Implement the required `rcode_core::Extension::checkpoint_participation()` declaration and, for every role it owns, the matching `Extension::quiesce` phases (`EXT-INV-07`, `CORE-API-09`). Participation has no default implementation: a missing or conditional declaration is a contract violation rather than a silent `Stateless` choice. The `quiesce` default no-op is valid only when the extension has no ingress, producer, or observer role in that phase; every owned role MUST be explicitly implemented.
  - Declare `[package.metadata.rcode]` in `Cargo.toml` exposing its static factory function (`entry = "create_extension"` by default) matching `fn() -> rcode_core::CoreResult<std::sync::Arc<dyn rcode_core::Extension>>` (`BLD-API-01`).
- **`EXT-INV-03` (Decoupled Communication & Zero Mutual Interference)**: Child extensions MAY depend only on `rcode-core`, `rcode-protocol`, optional zero-I/O `*-contract` crates (`CTR-API-04`), the static `rcode-config-command` component only for its three permitted consumers (`ARCH-INV-02`), and approved workspace third-party crates. They MUST communicate with sibling implementation extensions exclusively through `Services`, `StateKey<T>`, `HookKey<P>`, `EventTopic<T>`, and `ConfigStore`, NEVER by importing another implementation extension crate or its internal modules (`DIR-INV-02`, `ARCH-INV-02`).
  - Plugin providers MUST declare their exclusive, globally unique provider IDs in the single root `ProviderRegistry` (`PROTO-API-05`) during `init`, before it freezes. Duplicate declarations MUST be rejected even when an existing provider is disabled, and no new plugin ID may be declared after freeze. Child scopes MUST NOT shadow provider IDs.
  - Provider-owning extensions MUST use only the ID-specific owner handle returned for a declaration to enable, update, or disable that provider. Disabling or logging out hides it from `get` and `list` but never releases its reservation; that reservation blocks configured aliases and any later claim of the same ID. In-flight requests MAY finish after disable, but each new native continuation dispatch MUST recheck enabled state and abort if the provider is disabled. Config-owned provider IDs remain hot-reloadable outside the fixed plugin set.
  - Extensions that own admitted operations or publish their lifecycle/state events MUST follow `CTR-EVT-03` and `PROTO-API-12`. `SharedCommand` implementations MUST classify each invocation through Protocol's per-invocation `SharedCommand::kind` (`CommandKind::{Query, Action}`), never a command-name whitelist; queries, previews, and confirmation prompts do not cause activities. For an admitted action, only the designated outer handler consumes the completion permit and makes exactly one completion attempt. Agent command handlers delegate controller calls with nested context; the `/reload` handler transfers the root context to the Loader operation owner (`AGT-API-09`, `CFG-API-01`). `CommandOutput` and returned results/errors are not activity or lifecycle-event evidence.
  - For a registered `CallerCommand`, ingress instead uses the caller-bound classification and private delivery of `PROTO-API-08/12`. Owner admission, not a returned string or presentation, determines correlation and completion.
- **`EXT-INV-04` (Layered Contract Ownership & Hot-Reload Participation)**: Core shared contracts live in `contracts.spec.md` and `contracts/protocol/spec.md` (`CTR-API-02..03`, `CTR-EVT-02`, `CTR-HOOK-02`). When a new independent official feature domain introduces its own domain-specific service trait, `StateKey<T>`, `HookKey<P>`, or `EventTopic<T>`, it MAY publish a dedicated zero-I/O `<feature>-contract` crate with a unique namespace prefix (`CTR-API-04`) instead of modifying `contracts.spec.md` or `contracts/protocol/`. Extensions with runtime configuration MUST read their own namespace from `Scope::config()` and register a `config.validate` hook (`CTR-INV-04`) to participate in startup validation and atomic hot reload.
- **`EXT-INV-05` (Multi-Session & Scope Safety)**: Extensions MUST NEVER store per-session or per-agent mutable state in process-global singletons or the root `Scope` when it belongs to a `Session Scope`, `AgentContext Scope`, or `Turn Scope`. Read-only observer extensions MUST use `EventBus::subscribe_observer` so they never backpressure `Reliable` producers (`DIR-INV-02`).
- **`EXT-INV-06` (Isolated Unit Testing)**: Every child extension MUST follow `CTR-INV-07` — testing against mock `Scope` / trait services with zero sibling extension crates, zero `std::env::set_var` races, ephemeral loopback ports (`127.0.0.1:0`), and isolated temporary directories. Any isolated test that constructs an `Engine` MUST explicitly register `rcode_core::InMemoryCheckpointBackend` on the root scope and declare root checkpoint participation through `EngineBuilder::with_root_checkpoint_participation` (`CORE-API-10`, `CTR-INV-08`); it MUST NOT rely on an implicitly installed backend or on a participation default. Isolated tests MUST cover the extension's declared participation (a `Stateless` extension contributes no participant snapshot and exposes no restore hooks; a `Participant` emits exactly one snapshot) and every `quiesce` phase the extension implements (`EXT-INV-07`). They MUST also cover the trusted drain boundary for every owned producer: a publication admitted before `StopIngress` but completing during `DrainProducers` is delivered to the consumer's drain rather than lost; `DrainProducers` returns only after the extension's own producer and publication futures complete; internal admission stays open through that phase and is refused after the extension's own `DrainObservers` seal; and no test assumes the kernel verifies, flushes, or repairs a late publication. Tests MUST NOT require a deterministic routed/lost outcome for a non-compliant publication racing a receiver's seal-to-fence window; deterministic assertions cover compliant, already-admitted work, pre-seal queued events, and the post-fence no-routing rule only.
- **`EXT-INV-07` (Checkpoint Participation, State Ownership & Graceful Quiescence)**: Every child extension MUST own and declare its checkpoint state completely and explicitly (`CORE-API-09`, `CORE-INV-09`):
  - `checkpoint_participation()` MUST return `Stateless` when every mutable resource the extension owns is (a) rebuilt from the current effective configuration during `init`/`post_init`, (b) process-lifetime wiring such as `Services`, hooks, event subscriptions, registry reservations, listeners, or other live OS handles, or (c) caller-scoped work that cannot exist at restore time because public admission never opened. It MUST return `Participant(Arc<dyn CheckpointParticipant>)` when the extension owns any state that cannot be reconstructed from current configuration, external durable stores, or startup wiring.
  - Participation is structural and fixed for the engine lifetime. A declared `Participant` MUST always emit exactly one snapshot (possibly an empty payload); data-dependent or conditional participation is forbidden, and a `Stateless` extension MUST NOT contribute a participant ID or restore hook. There is no undeclared runtime state: every mutable resource an extension creates is either restorable through its participant or explicitly rebuildable as listed above.
  - Participant payloads MUST be complete, participant-redacted restore input at the application-managed credential boundary (core treats them as opaque bytes): they MUST NOT contain application-managed credentials (provider keys/tokens or any secret material sourced from configuration, environment variables, or credential sources), raw configuration documents, environment contents, or secret-bearing `Debug`/`Display` output (`CTR-INV-06`). They MAY contain user-authored content — arbitrary messages/prompts, session metadata, and an enabled, successfully loaded file-backed input history — preserved verbatim and never scanned for or stripped of unknown secrets: a secret a user pasted into that content, even the exact byte sequence of a configured credential, may therefore persist in a generation, and the content's author remains responsible for it (`CTR-INV-08`). The exclusion is provenance-based: managed credential, configuration, and environment sources are never captured, and payload bytes are never scanned for or matched against managed secret values, so an identical byte sequence inside verbatim user-authored content is not itself a violation. A `Stateless` extension MUST rebuild only from current configuration after restore, so restore-time configuration is authoritative and a prior process's derived state is never replayed.
  - An extension that owns external ingress (listeners/RPC framing, user input, timers, filesystem watchers, signal handlers, reload or trigger entry points), producer work (turn/worker/subagent loops, in-flight publications), internal admission gates/consumer-side queues, or read-only observers MUST implement the matching `quiesce` phases (`CORE-API-02`):
    - `StopIngress`: synchronously close external ingress and make the refusal durable before returning; it MUST return promptly rather than waiting for admitted work. No new connection/frame, input line, timer tick, watcher reload, or signal-triggered reload may be dispatched after it returns; already-admitted work keeps running, and trusted in-process entry points (turn submission from an admitted caller, mailbox delivery, session-controller calls, manual reload) stay open.
    - `DrainProducers`: await admitted producers and the publication/call futures they own to a clean boundary without cancelling turn/session scopes and without emitting destructive close events; it MUST NOT mutate durable external state. Trusted internal admission stays open during this phase, work admitted through it MUST also be tracked and drained before the callback returns, and every producer and publication future the extension owns MUST be stopped and joined before returning. The phase relies on trusted ordering rather than poll-until-quiet behavior and is bounded only by the core preparation deadline.
    - `DrainObservers`: at the start of the callback, seal the extension's own remaining internal admission gates (including any consumer-side event admission it owns) and apply its final queue fence, so no new internal call or producer publication is admitted afterwards while already-queued work and events remain drainable; a non-compliant publication racing the seal/fence may be routed/captured or lost with no deterministic outcome, while later publications after the fence completes and the read loop is frozen are not routed. Then drain every owned receiver to empty so derived state reflects events actually delivered during producer drain. Lossy-observer lag is counted, never fabricated or replayed. The seal is required even when the extension owns no observer receivers; the default no-op is valid only when it owns neither an observer role, an internal admission gate, nor a consumer-side queue.
  - An extension with no role in a phase (including no observer role, internal admission gate, or consumer-side queue for the `DrainObservers` seal) MUST rely on the default no-op (or return `Ok(())`), and every implemented phase MUST return `Ok(())` promptly when its `run` task already exited naturally, without blocking on an exited loop, receiver, or task.
  - Producer/publisher ordering is a trusted, cooperative contract rather than a kernel capability. An extension that can publish an event consumed by, or call into, another extension during the drain window MUST declare the existing `depends_on()`/`after()` edge that places it before that counterpart in reverse-topological drain order, and MUST stop/join every producer and publication future it owns before its `DrainProducers` returns. `Engine` does not verify the join and `EventBus` adds no shutdown admission latch, drain barrier, or delivery confirmation: a late or misordered publication can be silently lost even though `publish` returned `Ok`, a non-compliant publication racing a receiver's seal-to-fence window may be routed/captured or lost (`publish` may still return `Ok`) while publications after the fence completes and the read loop is frozen are not routed, zero-subscriber publication still returns `Ok(event_id)`, and a violating caller can be admitted in the gap before the target's own `DrainObservers` seal. Implementations MUST NOT substitute an unbounded yield-until-quiet loop for this join discipline, and no new `EventBus` admission API or `QuiescePhase` is added.
  - An extension MUST NOT place a publisher outside its own `quiesce` reach and expect the kernel to drain it: the root participant has no `quiesce` hook. A composition-owned publisher at the root MUST be stopped/joined before `request_shutdown()` or encapsulated in an ordered registered `Extension` whose `DrainProducers` joins it, because capture cannot drain it retroactively.
  - All phases are bounded only by the core preparation deadline (`CTR-INV-02`). No phase may impose a shorter private timeout that preempts capture, create or stage a checkpoint, delete restorable state, mutate durable external state, cancel in-flight work, or emit destructive close events.

## Exclusions (`MUST NOT`)

- **`EXT-EXC-01`**: Child extensions MUST NOT place `spec.md` inside `src/`, `tests/`, or any internal subdirectory.
- **`EXT-EXC-02`**: Child extensions MUST NOT depend on sibling `extensions/*`, `presets/*`, `user_extensions/*`, or `build_support/`.
- **`EXT-EXC-03`**: Child extensions MUST NOT introduce native OpenSSL dependencies (`CTR-INV-06`), dynamic library loading (`DIR-EXC-03`), or plaintext secret logging.
- **`EXT-EXC-04`**: Child extensions MUST NOT assume a single global session or assume `frontend_cli` is present.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `EXT-DEC-01` | 8 orthogonal official extension crates (`agent_runtime`, `session_store`, `llm_providers`, `tool_runtime`, `config_loader`, `frontend_cli`, `frontend_daemon`, `observability`) | Legacy 3-crate layout (`cli_interface`, `dialog_llm`, `tool_executor`); single monolithic `extensions` crate | Eliminates hidden coupling between agent orchestration, wire protocols, storage, config hot reload, and UI frontends while letting presets link only what they need. |
| `EXT-DEC-02` | Require `[package.metadata.rcode]` + `create_extension()` factory on every official extension crate | Hardcoded registration lists in presets; `Default`-only constructors | Uniformly supports `rcode-build` compile-time auto-discovery and runtime config loading via `ConfigStore`. |
| `EXT-DEC-03` | Declare `Stateless` for configuration/provider/policy-derived runtime resources and for live OS/RPC connection state, and restore only state that cannot be rebuilt from current configuration, external durable stores, or startup wiring; quiesce seals ingress before core captures anything | Checkpointing derived registries, policies, watchers, listeners, token buckets, timers, or in-flight work; conditional participation; relying on an implicit `Stateless` default | Keeps generations minimal and free of configuration values and application-managed credentials while preserving user-authored content verbatim, makes current configuration authoritative after restart, and prevents a stale or partially drained resource from being restored over newer external state. |
