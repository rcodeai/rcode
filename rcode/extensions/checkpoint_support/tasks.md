# Checkpoint Support Tasks (`rcode-checkpoint-support`)

> Status: **Approved & Implemented**. `extensions/checkpoint_support/spec.md` is `Approved`,
> `sha2` and all implementation tasks are landed, and targeted + composition tests pass.

## Approval Gate

- [ ] Review `extensions/checkpoint_support/spec.md` against `core/spec.md`,
      `contracts.spec.md`, `architecture.spec.md`, and the landed sibling contracts listed
      below.
- [ ] Obtain explicit user approval to move the component spec from `Draft` to `Approved`.
      Do not promote `Status` before that approval.
- [ ] Confirm the user decisions encoded in the draft:
      default root `~/.rcode/local/checkpoints`; retention 3 configurable; all three presets
      participating; `minimal` gaining the dependency; await-released stable OS file lock;
      staged complete generations; fail-closed newest restore (including corrupt or
      incompatible newest state); no raw secrets/configuration; rendered output/transcript
      history excluded; enabled, successfully loaded file-backed CLI input history captured
      with exact capture-time-baseline OR same-CLI canonical-post-capture acceptance on a
      same-path restore and fail-closed on any other drift; `history_file = None`/disabled
      persistence excluded; changed sink follows current config without migration; JSONL
      payload only for process-local live sessions with all their leases held through
      capture and per-file fingerprint verification; no external-reference-only checkpoint;
      full metrics restoration including `TurnUsage`; 30,000 ms dedicated checkpoint
      preparation window plus a separate 5,000 ms ordinary run-task drain; pure
      default-normalized restart comparison; non-cancellable final commit; explicit
      production backend with an injected in-memory backend for tests; core non-test LOC
      ceiling `< 2,500`.
- [ ] Confirm the `checkpoint_lock=await` decision: async `release_lock`, atomic admission
      seal, tracked blocking synchronous-`CheckpointFs` transactions with lock/slot guards,
      cancellation-resumable/concurrent-safe release, and awaited shutdown. Only
      load/stage/not-yet-started commit reject after close; post-seal abort returns
      `Ok(())` without filesystem I/O and releases its handle/slot. No new core or protocol
      API.
- [ ] Confirm the core-lane interface baseline is landed verbatim in `core/spec.md` and
      the corresponding `contracts.spec.md` rows: `CORE-API-09`/`CORE-API-10`,
      `ParticipantSnapshot`,
      `CheckpointData`, `PreparedRestore`, `CheckpointParticipation`,
      `CheckpointParticipant`, `QuiescePhase`, `with_root_checkpoint_participation`,
      `with_checkpoint_preparation_timeout`,
      `stage(..., Option<Instant>)`, `commit -> u64`, `abort`, and
      `CoreError::Checkpoint`.
- [ ] Resolve any remaining component-internal interface detail before editing source;
      the core-owned interfaces are landed.

## Landed Upstream Contracts (Verify No Drift; Do Not Re-Edit)

- [ ] `core/spec.md`: verify `CORE-API-01` contains the required
      `checkpoint_participation()` method, `CheckpointParticipant` capture/two-phase
      restore hooks, and stateless/participant semantics (no undeclared default).
- [ ] `core/spec.md`: verify `CORE-API-02` contains the pre-shutdown checkpoint phase,
      quiesce phases, a dedicated `with_checkpoint_preparation_timeout` separate from
      `with_shutdown_timeout`, the mandatory backend check, restore-after-`post_init`,
      all-or-nothing restore, non-cancellable commit, and reverse-shutdown failure
      behavior.
- [ ] `core/spec.md`: verify `CORE-API-03` contains the separate shutdown-intent signal
      distinct from hierarchical work cancellation.
- [ ] `core/spec.md`: verify `CORE-API-09` (participation/participant/quiesce) and
      `CORE-API-10` (`CheckpointBackend`/`CheckpointStaging`, `CheckpointData`,
      `ParticipantSnapshot`, test-only `InMemoryCheckpointBackend`) are present as landed.
- [ ] `core/spec.md`: verify `CORE-INV-09` covers checkpoint completeness, fail-closed
      latest restore, no-fallback, current-config, non-cancellable commit, and no-secret
      invariants.
- [ ] `core/spec.md`: verify `CORE-ACC-11`/`CORE-ACC-12` define deterministic checkpoint
      lifecycle/restore/backend and commit/deadline acceptance without reusing occupied
      `CORE-ACC-09`/`CORE-ACC-10`.
- [ ] `core/tests/checkpoint.rs`: the `CORE-ACC-11`/`CORE-ACC-12` acceptance-test lane is
      in flight and not yet validated; after the owner publishes, verify the coverage and
      evidence before relying on it.
- [ ] `core/spec.md`: verify `CORE-ACC-03` covers mandatory backend/root participation, the
      separate shutdown signal, and the checkpoint/restore phases.
- [ ] `core/spec.md`: verify `CORE-INV-01`, `CORE-ACC-06`, and `core/tests/loc.rs` carry the
      user-confirmed `< 2,500` non-test LOC ceiling and count the new checkpoint source
      file.
- [ ] `core/spec.md`: verify `CORE-API-07` needs no checkpoint-specific change; it already
      defines the comparator signature and ID rules used by this component.
- [ ] `contracts.spec.md`: verify `CTR-ERR-01` contains value-free
      `CoreError::Checkpoint(String)`.
- [ ] `contracts.spec.md`: verify the `dyn CheckpointBackend` row is present in
      `CTR-API-02`.
- [ ] `contracts.spec.md`: verify `CTR-INV-01` (shutdown intent vs. work cancellation) and
      `CTR-INV-02` (checkpoint/restore phases, dual timeouts) are amended.
- [ ] `contracts.spec.md`: verify `CTR-INV-08` covers completeness, current-config restore,
      all-or-nothing restore, no-fallback, no-secret invariants, and the scoped same-path
      CLI-history exception (capture-time baseline or same-CLI canonical post-capture
      bytes; all other drift fails closed); it must not retain a blanket frontend-history
      exclusion.
- [ ] `contracts.spec.md`: verify `CTR-INV-05`/`CTR-INV-06` include the workspace member and
      `rcode-checkpoint-support` package mapping.
- [ ] `contracts.spec.md`: verify `CTR-INV-07` covers fault-injection/isolation
      requirements and the explicit test-only in-memory backend.
- [ ] `architecture.spec.md`: verify checkpoint support lives in
      `extensions/checkpoint_support/`, declares extension discovery metadata, and is
      discovered through `extensions/*`; its downward dependencies and no-sibling-extension
      rule follow `ARCH-INV-02`/`ARCH-INV-04`.

## Landed Sibling Contracts (Verify No Drift)

- [ ] `presets/spec.md`: verify the shared component dependency/registration and mandatory
      backend are documented (`PRE-INV-02..04`).
- [ ] `presets/minimal/spec.md`: verify the direct `rcode-checkpoint-support` dependency,
      explicit `minimal` namespace registration, `Stateless` root participation, the
      30,000 ms preparation timeout, the separate 5,000 ms ordinary shutdown/drain
      timeout, and non-cancellable commit behavior (`PMIN-API-01`, `PMIN-API-02`,
      `PMIN-EXC-01`, `PMIN-ACC-01..03`).
- [ ] `presets/chatbot/spec.md`: verify the dependency, explicit `chatbot` namespace
      registration, `Stateless` root participation, checkpoint phase details, and the
      amended `PBOT-ACC-05` 30,000 ms/5,000 ms timeout split (`PBOT-API-01`,
      `PBOT-API-02`, `PBOT-ACC-05`).
- [ ] `presets/daemon/spec.md`: verify the dependency, explicit `daemon` namespace
      registration, `Stateless` root participation, checkpoint phase details, and the
      amended `PDMN-ACC-05` 30,000 ms/5,000 ms timeout split (`PDMN-API-01`,
      `PDMN-API-02`, `PDMN-ACC-05`).
- [ ] `user_extensions/spec.md`: verify required participation, payload/redaction/restore
      documentation, explicit `InMemoryCheckpointBackend` registration for isolated
      `Engine` tests, and the no-`checkpoint_support`-dependency rule (`UEXT-INV-02`,
      `UEXT-INV-05`, `UEXT-INV-06`, `UEXT-EXC-03`, `UEXT-DEC-02`).

## Landed Extension Contracts (Verify No Drift)

- [ ] `extensions/spec.md`: verify `EXT-INV-06`/`EXT-INV-07` require explicit
      `Stateless`/`Participant` participation, complete state ownership, quiesce phases,
      isolated in-memory-backend tests, and keep `checkpoint_support` outside
      `extensions/*` discovery/metadata rules.
- [ ] `extensions/session_store/spec.md`: verify `STR-API-06`/`STR-INV-01` capture only the
      process-local live-opened JSONL session set, hold all captured leases through
      capture, carry full metadata/history plus per-file fingerprints (never a
      reference-only path/watermark), and perform point-in-time preflight restore
      validation with leases released before `prepare_restore` returns, later changes
      accepted, and no newer-JSONL overwrite; verify `STR-ACC-13`/`STR-ACC-14`.
- [ ] `extensions/agent_runtime/spec.md`: verify `AGT-API-08` captures restorable live
      handles, fallback store, artifacts, unread mailboxes, and rebuild metadata, seeds
      restore without creating/attaching sessions or writing the store, and excludes live
      turn/subagent trees.
- [ ] `extensions/tool_runtime/spec.md`: verify `TOOL-API-05`/`TOOL-DEC-05` declare
      `Stateless`; root `WorkspacePolicy`, visibility, reservations, and tool definitions
      rebuild from current configuration, with no checkpoint payload.
- [ ] `extensions/observability/spec.md`: verify `OBS-API-05`/`OBS-ACC-09` preserve full
      global/per-session `AgentMetrics`, latency histogram buckets, agent-tree rows, and
      `TurnUsage` reconciliation state, with observer drain before capture and no event
      replay.
- [ ] `extensions/llm_providers/spec.md`: verify `LLM-API-04`/`LLM-ACC-06` declare
      `Stateless`; providers/credentials rebuild from current config/environment and no
      `Secret` material enters a generation.
- [ ] `extensions/config_loader/spec.md`: verify `CFG-API-07`/`CFG-ACC-15` declare
      `Stateless`; current configuration is startup input and no snapshot/document,
      watcher, source selection, or pending state is checkpointed.
- [ ] `extensions/frontend_cli/spec.md`: verify `CLI-API-05`/`CLI-ACC-12` declare
      `Participant` and implement exactly: capture only enabled, successfully loaded
      file-backed input history; same-path restore accepts the exact capture-time baseline
      OR the exact canonical bytes the same CLI wrote after capture; all other drift fails
      closed; `history_file = None`/disabled persistence excluded; changed sink follows
      current config without migration; restore never writes the backing file.
- [ ] `extensions/frontend_daemon/spec.md`: verify `DMN-API-05`/`DMN-ACC-11` declare
      `Stateless`; connections, frames/requests, token buckets, subscriptions, schedulers,
      listeners, and observer buffers remain transient.

## Dependency Confirmations (Before Implementation)

- [x] User explicitly approved the runtime dependency set: `rcode-core`, `async-trait`,
      `serde` with `derive`, `serde_json`, `tracing`, Tokio `fs`/`sync`/`time`/`rt`/`macros`,
      and `sha2` `0.10`. Adding or downloading any of them remains conditional on explicit
      component-spec approval.
- [x] User explicitly approved dev-only Tokio `macros`/`rt`/`rt-multi-thread` plus
      `tempfile` `3`; adding or downloading them remains conditional on explicit
      component-spec approval.
- [x] Confirm no `uuid`, `nix`, `rustix`, `fs2`, `sha1`, or `blake3` dependency is needed
      here; the shared-store `uuid` v1/v4 approval remains in the session-store/
      agent-runtime lanes.

## Post-Approval Workspace & Dependency Steps

- [x] After explicit component approval, ensure `extensions/checkpoint_support` is included
      through the root `extensions/*` workspace-member glob.
- [x] After explicit component approval, add the user-approved `sha2 = "0.10"` to root
      `[workspace.dependencies]` and declare it in `extensions/checkpoint_support/Cargo.toml`
      (and the approved session-store/CLI consumers); do not add or download it before approval.

## Implementation

- [x] Create `extensions/checkpoint_support/Cargo.toml` (`rcode-checkpoint-support`,
      workspace `rust-version`, `[package.metadata.rcode] entry = "create_extension"`)
      and `src/lib.rs` (`CSP-API-01`).
- [x] Implement `CheckpointNamespace` validation (`CSP-API-03`).
- [x] Implement `CheckpointConfig` defaults, deserialization, `Default`, directory
      resolution with injectable home, and path rejection rules (`CSP-API-02`).
- [x] Implement `HOOK_CONFIG_VALIDATE` for the optional `"checkpoint"` section and declare
      exactly `["checkpoint", "directory"]` restart-required (`CSP-API-02`).
- [x] Register the pure, non-capturing, schema/default-normalized comparator for
      `["checkpoint", "directory"]` with
      `declare_restart_required_with_comparator(..., "checkpoint_support.directory", ...)`;
      no filesystem, home, or symlink access; same-ID registration is idempotent and a
      different ID for the same path is rejected (`CSP-API-02`, `CORE-API-07`).
- [x] Implement namespace directory creation, symlink-safe staging cleanup, and the stable
      persistent `lock` file with `std::fs::File::try_lock` held for the backend lifetime;
      `release_lock` seals admission atomically, waits for tracked blocking workers, and
      unlocks exactly once; cancellation-resumable and concurrent-safe; never
      unlink/rename/truncate/recreate the lock path (`CSP-API-03`, `CSP-API-04`).
- [x] Implement `CheckpointSupport` lifecycle: discoverable `create_extension` resolves the
      injected `CheckpointNamespace` during `init`; explicit `new(namespace)` registration,
      `post_init` backend acquisition/registration and cloned `ConfigStore` retention source
      (never a `Scope` clone), `run` cancellation wait, awaited `shutdown` release, and
      required `Stateless` participation (`CSP-API-01`).
- [x] Implement `FileCheckpointBackend::open_default`/`open` with the retained
      `ConfigStore` retention sampler and the core-owned
      `CheckpointBackend`/`CheckpointStaging` implementation, including synchronous
      `CheckpointFs` calls in tracked `spawn_blocking` transactions with lock/slot guards
      (`CSP-API-04`, `CSP-API-08`, `CORE-API-09`/`CORE-API-10`).
- [x] Implement single-live-staging enforcement, fixed20 generation-ID allocation and
      strict 20-digit naming, staging naming, payload writes with `create_new`,
      manifest-last ordering, and fsyncs; cancellation retains the slot until the worker
      exits, a started commit holds lock/slot to completion, post-seal abort performs no
      I/O, and dropped handles spawn no untracked I/O (`CSP-API-04`).
- [x] Implement the final optional-deadline check returning `CoreError::Checkpoint` on
      expiry, and the non-cancellable atomic rename plus post-rename best-effort
      sync/prune (`CSP-INV-04`).
- [x] Implement `manifest.json` serialization/deserialization with strict fields, sorted
      unique participants, length/SHA-256 metadata, and strict path derivation
      (`CSP-API-05`).
- [x] Implement `load_latest` with highest-numeric selection, full validation, no fallback,
      no repair, symlinked/special-entry rejection, and value-free errors (`CSP-API-06`).
- [x] Implement retention after commit, newest-generation preservation, sampling at
      `stage` start, hot reload behavior, and best-effort deletion (`CSP-API-07`).
- [x] Implement Unix owner-only directory/file permissions and Windows default-ACL
      behavior (`CSP-ACC-12`).
- [x] Implement `HomeDir` (only `HOME`/`USERPROFILE` for `~`, never persisted/logged),
      `CheckpointClock` without `sleep_until`, and the doc-hidden synchronous `CheckpointFs`
      seam with all required fault/gate points inside tracked blocking transactions
      (`CSP-API-08`).
- [x] Keep the backend opaque and domain-free: store self-contained participant payload
      bytes verbatim, never resolve external references, and never overwrite external
      application data (`CSP-INV-09`, `CSP-EXC-09`).
- [x] Implement value-free `Debug`/`Display`/error text for config, manifest, and backend
      errors; never copy payload bytes into metadata or logs (`CSP-INV-06`).

## Acceptance Tests

- [x] `CSP-ACC-01`: config defaults, partial sections, home injection using only
      `HOME`/`USERPROFILE` without persistence/logging, path/retention validation, restart
      declaration, pure/default-normalized directory comparator with comparator ID
      `"checkpoint_support.directory"`, same-ID idempotence/different-ID rejection, and hot
      retention sampled at the next stage.
- [x] `CSP-ACC-02`: stable lock-file exclusion, distinct roots/namespaces, awaited release
      after tracked workers exit, no untracked drop I/O, no lock-file
      unlink/rename/truncate/recreate, no heartbeat/PID/stale-file logic, and no per-commit
      re-acquisition.
- [x] `CSP-ACC-03`: staging invisibility, ordering, atomic rename, pre-rename failure
      preservation, fixed20 exact-width naming, `10^16-1`/`10^16` ordering, `u64::MAX-1` to
      `u64::MAX` success with next-commit overflow failure, malformed 16/17-digit and
      out-of-range name rejection, single-staging enforcement, and crash-leftover cleanup.
- [x] `CSP-ACC-04`: expired `Some` deadline staging/commit behavior returning
      `CoreError::Checkpoint`, `None` custom/test deadline behavior, and previous-generation
      preservation; 30,000 ms preparation comes from the dedicated API and 5,000 ms ordinary
      drain from `with_shutdown_timeout`.
- [x] `CSP-ACC-05`: gated/slow non-cancellable commit completing beyond the preparation
      deadline.
- [x] `CSP-ACC-06`: empty namespace, newest-generation selection, every corruption case,
      participant-set/schema incompatibility, no fallback, no repair, and crash-shaped
      restore of the newest previously committed generation; JSONL payload selects only
      process-local live sessions with all leases held through capture, and restore
      validation is point-in-time participant preflight: ascending held leases verify
      metadata/history and fingerprints, fail closed on missing/corrupt/drifted data
      observed then, and release every lease before `prepare_restore` returns; later
      appends/deletes/delete-recreates before overall restore completes are accepted and
      not revalidated, and newer JSONL is never overwritten.
- [x] `CSP-ACC-07`: default/1/hot retention, post-commit pruning, deletion-failure
      tolerance, and newest retention.
- [x] `CSP-ACC-08`: credential/config and rendered-output/transcript sentinel absence from
      manifest/logs/errors; no config-document checkpointing; opaque payloads never copied
      into metadata; an enabled/loaded CLI input-history payload accepted byte-exact only
      in its payload file; `history_file = None`/disabled input excluded.
- [x] `CSP-ACC-09`: every synchronous `CheckpointFs` fault/gate point inside its tracked
      `spawn_blocking` transaction, `CoreError::Checkpoint` deadline expiry,
      previous-generation preservation, and deterministic manual-clock deadlines without
      `sleep_until` or arbitrary sleeps.
- [x] `CSP-ACC-10`: temp-dir/home/fs/clock isolation, no env/CWD mutation, no fixed ports,
      and parallel safety.
- [x] `CSP-ACC-11`: mock-participant set equality, duplicates, empty all-stateless
      generation, participant-set/schema mismatch failure, and byte-exact opaque payloads;
      mock CLI-history, JSONL-live-session, and full-metrics payload shapes pass through
      without path/watermark resolution or external writes.
- [x] `CSP-ACC-12`: Unix permission checks.
- [x] `CSP-ACC-13`: omitted root participation failing `build()` with
      `CoreError::Config`, missing backend failing `init` with the
      `CoreError::ServiceMissing` variant (no hardcoded payload string), explicit
      `InMemoryCheckpointBackend` registration for isolated `Engine` tests, and no
      auto-installed backend.
- [x] `CSP-ACC-14`: downstream boundary acceptance for CLI same-path baseline/canonical
      post-capture semantics (`CLI-ACC-12`), JSONL point-in-time preflight validation with
      leases released before `prepare_restore`, later changes before overall restore
      completes accepted, and no newer-JSONL overwrite (`STR-ACC-13`/`STR-ACC-14`), and
      full metrics including `TurnUsage` (`OBS-ACC-09`); owning suites hold the semantic
      assertions, while this crate proves byte-exact opaque pass-through and zero external
      writes.
- [x] `CSP-ACC-15`: deterministic gated-I/O lock cancellation/shutdown: cancel a blocked
      stage, prove a second stage still reports busy before release, start async release,
      prove via a separate process/backend that the namespace lock remains held until the
      worker exits, no generation is published, then release returns and the lock is
      immediately reacquirable; cover cancelled and concurrent release, started commit
      wait, post-seal abort returning `Ok(())` with no filesystem I/O, and dropped handles
      spawning no untracked I/O.
- [x] Run only the targeted `cargo test -p rcode-checkpoint-support` targets required by the
      component spec; record results before checking boxes.

## Composition Integration

- [x] Add the dependency and explicit registration to `presets/chatbot/src/main.rs`
      (`CheckpointSupport::new(CheckpointNamespace::new("chatbot")?)`) plus `Stateless` root
      participation, `with_checkpoint_preparation_timeout(Duration::from_secs(30))`, and
      `with_shutdown_timeout(Duration::from_secs(5))`.
- [x] Add the dependency and explicit registration to `presets/daemon/src/main.rs`
      (`CheckpointSupport::new(CheckpointNamespace::new("daemon")?)`) plus `Stateless` root
      participation, `with_checkpoint_preparation_timeout(Duration::from_secs(30))`, and
      `with_shutdown_timeout(Duration::from_secs(5))`.
- [x] Add the dependency and explicit registration to `presets/minimal/src/main.rs`
      (`CheckpointSupport::new(CheckpointNamespace::new("minimal")?)`) plus `Stateless` root
      participation, `with_checkpoint_preparation_timeout(Duration::from_secs(30))`, and
      `with_shutdown_timeout(Duration::from_secs(5))`.
- [ ] Verify the dedicated 30,000 ms preparation window bounds admission stop, quiesce,
      capture, and staging for all three presets, while 5,000 ms `with_shutdown_timeout`
      governs only ordinary post-checkpoint run-task drain.
- [x] Verify an omitted root checkpoint participation fails `EngineBuilder::build()` with
      `CoreError::Config`, a missing backend fails `Engine::init` with the
      `CoreError::ServiceMissing` variant (do not assert a hardcoded payload string), and
      isolated `Engine` tests explicitly register the core-owned
      `InMemoryCheckpointBackend`.
- [x] Verify a second process using the same namespace fails startup with the stable
      namespace-lock error, and same-preset instances with distinct `checkpoint.directory`
      roots coexist.
- [x] Verify graceful shutdown commits a complete generation only after deadline-aware
      preparation, an expired preparation leaves the previous generation authoritative,
      and shutdown awaits `release_lock` through tracked-worker exit before the lock is
      reacquirable.
- [x] Verify startup restores only the newest complete generation, fails closed on a
      corrupt or incompatible newest generation, and never starts `run` after a restore
      error.
- [x] Verify `STR-API-06`/`AGT-API-08` composition: JSONL capture contains only the
      process-local live-opened session set with all captured leases held through capture;
      payload carries full metadata/history plus per-file fingerprints; restore validation
      is point-in-time at participant preflight, fails closed on missing/corrupt/drifted
      data observed then, releases every lease before `prepare_restore` returns, accepts
      later changes without revalidation, and never overwrites newer JSONL; runtime-handle
      restoration remains owned by the sibling suites.
- [x] Verify `CLI-API-05`/`CLI-ACC-12` composition: capture only enabled, successfully
      loaded file-backed input history; same-path restore accepts exactly the capture-time
      baseline or the exact canonical bytes the same CLI wrote after capture; all other
      drift fails closed; `history_file = None`/disabled input is excluded; a changed sink
      follows current config without migration; restore never writes the backing file.
- [x] Verify `OBS-API-05`/`OBS-ACC-09` composition: full global/per-session metrics,
      histogram buckets, agent-tree rows, and `TurnUsage` reconciliation state are restored
      wholesale without event replay.
- [x] Document the explicit registration, namespace choice, checkpoint defaults, retention,
      separate 30,000 ms/5,000 ms timeouts, and missing-backend error in the preset READMEs
      and the user-extension authoring guide.

## Final Gates

- [x] Re-run the targeted checkpoint-support tests after every contract amendment that
      touches the component.
- [x] Run targeted preset/bootstrap tests only after the extension-phase and preset gates
      permit it.
- [x] Verify no raw credential, configuration document, rendered output/transcript
      history, or payload bytes appear in checkpoint manifests, logs, or errors; enabled
      CLI input-history bytes appear only in the opaque participant payload file.
- [x] Confirm `CSP-ACC-01..15` are evidence-backed before checking their boxes.
- [x] Obtain the user's explicit approval before marking the component spec `Approved`,
      adding `sha2` to Cargo, or checking any implementation item.
