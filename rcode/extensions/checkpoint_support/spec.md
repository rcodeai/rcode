# Checkpoint Support Specification (`rcode-checkpoint-support`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `CSP`

## Purpose

`rcode-checkpoint-support` is the I/O-owning storage extension for graceful
checkpoint/restore. It implements the file-backed backend for the generic, opaque-domain
checkpoint contract owned by `rcode-core`, while `rcode-core` remains free of filesystem
I/O (`CORE-EXC-02`). Participant payloads are opaque byte strings owned by their
participants; this component never interprets application state, never resolves external
references, and never accepts a reference-only placeholder in place of participant state.
The namespace lock is a stable, process-lifetime OS file lock over a persistent lock file.

The component is shared by all three presets (`chatbot`, `daemon`, `minimal`) and by custom
programs. It provides:

- one durable checkpoint namespace per composition instance;
- a stable process-lifetime OS file lock over a persistent lock file that prevents two
  writers from sharing a namespace;
- opaque, domain-free storage of complete participant payloads;
- staging of complete, immutable checkpoint generations;
- one atomic, non-cancellable publication step per generation;
- fail-closed validation of the newest generation during automatic restore;
- configurable retention of complete generations;
- no storage of application-managed credentials (provider keys and other
  configuration/environment-derived secret material), raw configuration documents,
  rendered output/transcript history, or input accepted while
  `history_file = None`/persistence is disabled;
- verbatim storage of participant-owned user content: arbitrary user-authored messages,
  enabled and successfully loaded file-backed CLI input history, and session metadata are
  carried byte-exact even when the user text contains a secret (`CLI-API-05`).

The exclusion is by provenance, not by content inspection. Application-managed credential,
configuration, and environment material never enters a checkpoint, while user-authored
content captured by a participant is preserved faithfully. The backend is payload-opaque:
it never scans, classifies, or redacts payload bytes and does not claim to distinguish a
secret in user content.

A composition that does not register a checkpoint backend is a startup error; a missing
backend never silently disables restore.

## Responsibilities

- Own the `"checkpoint"` configuration namespace (`directory`, `retention`) and declare
  `directory` restart-required while applying `retention` hot to the next checkpoint.
- Resolve and own the checkpoint namespace directory for the backend lifetime.
- Acquire and hold the namespace OS file lock for the backend lifetime, releasing it only
  through awaited `release_lock` after all tracked workers exit.
- Validate and clean crash-leftover staging directories only while holding that lock.
- Stage a complete generation under the core-supplied absolute preparation deadline.
- Store participant payload bytes verbatim without interpreting, scanning, or resolving
  them; a payload is the participant's complete restore input, not an external reference.
- Publish a staged generation with one atomic directory rename.
- Validate the newest generation fully before exposing it for restore; never fall back.
- Prune older complete generations according to the configured retention.
- Keep manifests, logs, and errors value-free with respect to payload contents,
  application-managed credentials, and raw configuration/environment material.
- Expose test seams for fault injection, clocks, and home-directory resolution.
- Provide the composition contract used by the three presets and custom programs.

## Explicit Boundaries (Non-Responsibilities)

- Admission control, the external-first drain-window ordering, in-flight producer drain,
  scope cancellation, and participant collection are owned by the core/preset checkpoint
  coordinator, not by this component. The backend performs no admission control, never
  inspects drain progress, and stages only after capture, which core starts only when all
  three quiesce phases succeeded and admitted work has drained.
- Extension-specific capture, serialization/deserialization, compatibility checks, and the
  two-phase `prepare_restore`/`apply_restore` split are owned by each extension's
  core-owned `CheckpointParticipant`.
- Restore ordering across participants, all-or-nothing restore, and terminal startup
  failure are owned by `rcode-core`.
- Reference-only checkpoint designs are out of scope: a participant payload MUST contain
  the complete state needed for that participant's restore. This component stores and
  returns those bytes verbatim and never resolves an external pointer, path, or watermark.
- The shared JSONL session store, its cross-process session lease, and its file-integrity
  checks are owned by `rcode-session-store`/`rcode-agent-runtime`. The checkpoint namespace
  lock is **not** a session-store lock. The JSONL participant stores the actual session
  data in its checkpoint payload rather than a reference-only pointer. Its restore
  validation is point-in-time participant preflight: under ascending held leases it
  verifies referenced metadata/history and fingerprints, fails closed on missing, corrupt,
  or drifted data observed at that point, and releases every held lease before
  `prepare_restore` returns. Changes after preflight and before overall restore completes,
  including during other participants' prepare/apply, are accepted and not revalidated;
  newer JSONL is never overwritten.
- No cross-process coordination in this component relies on `EventBus`: bus notifications
  are process-local and are never treated as cross-process ordering or lease signals.
- Checkpoint scheduling (currently graceful shutdown; any additional explicit trigger
  requires user approval) is owned by the composition/core lifecycle, not by this
  component. The component never creates a checkpoint on its own: the core/preset
  coordinator creates a generation during graceful shutdown (or another explicitly approved
  trigger), and a crash never creates a generation, so recovery restores only the newest
  previously committed generation.
- This component is not a general-purpose lock service and does not provide locks to other
  components.

## Public Contract

### `CSP-API-01`: Crate Identity, Lifecycle, and Composition

- Directory: `extensions/checkpoint_support/`
- Package: `rcode-checkpoint-support` (`CTR-INV-06` package mapping)
- Extension name: `"checkpoint_support"`
- `create_extension() -> rcode_core::CoreResult<std::sync::Arc<dyn rcode_core::Extension>>` constructs the discoverable extension. Resolve the composition-provided `CheckpointNamespace` root service at `init` before any file I/O; absence fails startup. This service is a preset input, not a cross-extension API.
- Public constructor for explicit composition:
  ```rust
  // Spec: CSP-API-01
  pub struct CheckpointSupport { /* ... */ }

  impl CheckpointSupport {
      /// `namespace` is a validated single path segment (for example "chatbot",
      /// "daemon", "minimal", or a custom-program namespace).
      pub fn new(namespace: CheckpointNamespace) -> rcode_core::CoreResult<Self>;
  }
  ```
- `CheckpointSupport` implements `rcode_core::Extension` with:
  - `name() -> "checkpoint_support"`
  - `depends_on() -> &[]`
  - `after() -> &["config_loader"]` (soft ordering; ignored when the loader is absent)
  - `checkpoint_participation() -> rcode_core::CheckpointParticipation::Stateless`: the
    required method (`CORE-API-01`/`CORE-API-09`); there is no undeclared default.
    The backend's durable files are the checkpoint mechanism; the extension has no
    application state to checkpoint.
- `init(&Scope)`: constructs the immutable `ConfigResolutionContext` through the
  injectable `HomeDir` seam, registers `HOOK_CONFIG_VALIDATE`, registers the owner-static
  `"checkpoint"` typed declaration/evaluation (`CQC-API-01`) and safe
  `config_contract.presentation` callback (`CQC-API-02`), and declares the exact restart
  path/comparator before startup freeze (`CSP-API-02`). It performs no checkpoint
  directory, lock, or backend activation.
- CQC registration is explicit and composition-scoped through the unique root `BindingRegistry`, not process-global state or a checkpoint-local registry. This component registers only during `init`; all owner registrations close logically when every extension's `init` has returned. Before any typed fact evaluation, the first existing `HOOK_CONFIG_VALIDATE` invocation performs read-only immutable graph verification; it does not close or mutate the registry, register owners, or finalize bindings. The checkpoint owner declares exact field paths and policies, including absence/null/partial/unknown, apply-timing, restart, and disclosure. Every producer is bound to its owner's immutable resolution context and reads only its declared raw-field paths; checkpoint path resolution always uses the `ConfigResolutionContext` captured by this owner in `init`, never a consumer-supplied context. Consumers receive declared typed facts only, not arbitrary snapshot/document access. Each exact desired/effective candidate is evaluated independently; owner validation remains authoritative and CQC supplies no defaults or document normalization. The registered presentation callback is a read-only projection for the selected effective or already-pinned view, emits only owner-approved safe values with complete known evidence, withholds unknown/executable/unproven values, and is neither a resolver nor a validator. Public presentation keys declare static `InputSyntax` with `with_syntax` (`CQC-API-02`): `checkpoint.directory` is `String` with static rule text for an absolute or `~`/`~/...` path under `ExpandHome`, and `checkpoint.retention` is `Integer` with explicit `min = 1`; the optional section object's unknown-fields policy is `Ignore` and per-field defaults remain owner-supplied. No map key opts into configured-ID completion and no hidden members exist.
- `post_init(&Scope)`: after every extension's `init`, successful startup validation, and
  restart-registry freeze, evaluates the single current effective `"checkpoint"` candidate
  through the owner-local declaration, opens the backend with a cloned `ConfigStore`
  retention source (never a `Scope` clone, which would create a
  `Scope → Services → backend → Scope` reference cycle), acquires the namespace lock, and
  registers the root `Arc<dyn rcode_core::CheckpointBackend>`. It completes before Core's
  mandatory backend check and restore. If service registration fails after open, it awaits
  `release_lock` before returning the error; a later startup rollback releases an activated
  backend through `shutdown`.
  - `run(Scope)`: waits for root work cancellation and exits. It registers no checkpoint
    hooks and keeps no cached retention value; a `config.reloaded` observation is
    diagnostic only and never the source of correctness.
  - Quiescence adds no backend work: `FileCheckpointBackend` is not an `Extension` and has
    no `quiesce` callback, and it owns no external ingress, producers, or observer-derived
    state. External ingress stop, trusted internal admission through `DrainProducers`, the
    final internal seal at the start of `DrainObservers`, and capture ordering are owned by
    the core coordinator and the owning extensions (`CORE-API-09`; see
    `Extension Participation Contract`).
- `shutdown(&Scope)`: if activation succeeded, awaits `FileCheckpointBackend::release_lock()`,
  which atomically seals admission, waits for every tracked blocking filesystem/commit/
  abort worker to exit, and only then releases the namespace lock; it never deletes
  committed generations. Startup rollback before restore follows the same awaited cleanup.
  Shutdown may wait if a blocking I/O worker stalls and applies no early unlock, timeout,
  or untracked cleanup. A release failure is returned after the wait; shutdown before
  activation has no lock to release. No new core or protocol API is introduced.
- Declare `[package.metadata.rcode]` with `create_extension`. Discover the extension once
  or explicitly exclude its package from generation and register it once with `new`.
  Explicit construction supplies the validated namespace directly. The root
  `dyn CheckpointBackend` service is singular: a composition has one checkpoint namespace,
  and a second registered backend is a composition error. Direct `FileCheckpointBackend`
  instances may be constructed in tests for lock/namespace isolation, but they MUST NOT
  both be registered on the same Scope.
- Production compositions MUST register exactly one real backend (`CheckpointSupport` or a
  custom implementation). Test `Engine`s MUST explicitly register the core-owned
  `rcode_core::InMemoryCheckpointBackend` (or another test double);
  `EngineBuilder` never auto-installs a default, so a missing `dyn CheckpointBackend`
  remains a startup error in tests and production alike. The in-memory backend is never a
  production backend and is neither provided nor registered by this crate.
- The composition MUST declare its root-level participation through
  `EngineBuilder::with_root_checkpoint_participation(...)` (`CORE-API-02`/`CORE-API-09`).
  Omitting the declaration fails `EngineBuilder::build()` with
  `CoreError::Config`. The three presets declare `CheckpointParticipation::Stateless`
  because their own root state is ephemeral wiring; a preset that owns persistent root
  `Scope` state must pass a root `CheckpointParticipant` instead. The root participant uses
  the same `CheckpointParticipant` trait and the reserved `ROOT_PARTICIPANT_ID`; there is
  no separate `RootCheckpointParticipant` trait.
- A missing `dyn CheckpointBackend` root service at `Engine::init` is a startup error
  (`CoreError::ServiceMissing`), checked after `post_init` and before restore/`run`
  (`CORE-API-02`/`CORE-API-10`). The diagnostic payload is derived from
  `std::any::type_name` and is implementation-defined; tests MUST match the
  `CoreError::ServiceMissing` variant, never a hardcoded string.

### `CSP-API-02`: Configuration (`"checkpoint"`) and Reload Classification

```rust
// Spec: CSP-API-02
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct CheckpointConfig {
    /// Checkpoint root directory. Defaults to `~/.rcode/local/checkpoints` when omitted.
    /// Must be absolute or start with `~`; relative paths are rejected. Opts into the
    /// core-owned `Path` config type with the `ExpandHome` policy (`CTR-API-05`): the raw
    /// JSON string stays raw for snapshots/comparators, and typed resolution expands a
    /// leading `~` with the injected immutable context (`CTR-INV-09`).
    #[serde(default)]
    pub directory: Option<std::path::PathBuf>,
    /// Number of complete generations retained after each commit. Defaults to 3.
    /// Must be at least 1.
    #[serde(default = "default_retention")]
    pub retention: usize,
}

pub fn default_retention() -> usize { 3 }

impl Default for CheckpointConfig {
    fn default() -> Self {
        Self { directory: None, retention: default_retention() }
    }
}
```

- The `"checkpoint"` section is optional. An absent section or an absent field uses the
  built-in default above; partial sections inherit per-field defaults. Unknown fields are
  ignored using the workspace configuration convention.
- `directory` semantically defaults to the raw JSON template
  `~/.rcode/local/checkpoints` when absent. It is statically declared with the core-owned
  `Path` config type and the `ExpandHome` policy
  (`CTR-API-05`, `CTR-INV-09`); there is no automatic type detection and no global
  raw-document normalization. Expansion applies only to exactly `~` or a path starting
  with `~/` (or `~\` on Windows); `~user`, relative paths, paths containing a
  parent-directory (`..`) component, and empty values are rejected by owner validation as
  value-free candidate rejections. Typed resolution is synchronous, pure, and performs no
  filesystem I/O, shell, or network access; `ConfigValueError` identifies only the field
  and failure kind. An explicitly supplied absolute path requires no home lookup.
- Deserialization stays raw; the owner explicitly applies its static `ExpandHome` resolver
  for each desired/effective validation candidate and for the one effective candidate used
  by `post_init` to derive owner-local typed runtime configuration.
  `ConfigSnapshot::section<T>` performs ordinary deserialization only; resolved paths never
  replace or write back to raw snapshots, comparator inputs, or event payloads.
- The immutable `ConfigResolutionContext` (`CTR-INV-09`) is constructed once during `init`
  from the injectable home seam (`HomeDir`, `CTR-INV-07`: `HOME` on Unix, `USERPROFILE` on
  Windows) and captured by this owner; it is never replaced by a consumer context,
  re-read per candidate, or persisted. `HomeDir` remains the only environment-reading seam.
  A missing home makes a `~`-bearing directory unresolvable and rejects the candidate
  before commit. The validator records a value-free `rejection_reason` and returns
  `HookOutcome::ShortCircuit`; `Engine::init` and a reload report
  `CoreError::ConfigReloadRejected`, while a rejected reload also publishes
  `config.reload.failed` and leaves the active snapshot, lock, and generation store
  unchanged. Direct constructor or restart-declaration errors retain their own variants;
  a FailFast validator returning `Err` is a hook execution failure at startup.
- A retention value below 1 is rejected by `HOOK_CONFIG_VALIDATE` as a value-free candidate
  rejection, with the startup/reload error mapping above.
- The effective namespace directory is `<resolved directory>/<namespace>`. The namespace
  is supplied to `CheckpointSupport::new` and is never read from TOML or the environment,
  so presets and custom programs cannot silently share a namespace by configuration
  accident. A TOML `checkpoint.namespace` key is not part of this schema and is ignored;
  the constructor argument is authoritative. Same-namespace concurrent instances therefore
  require distinct configured `checkpoint.directory` roots.
- Restart-required declarations are exactly `["checkpoint", "directory"]`. The declaration
  and its comparator registration are made during `init`, before the core startup freeze;
  no late declaration is attempted. A valid changed directory is accepted as a pending
  restart-required value and is never applied live; the active directory, lock, and
  generation store remain unchanged.
- The directory marker is declared through
  `ConfigStore::declare_restart_required_with_comparator` (`CORE-API-07`)
  with `ConfigPath::new(["checkpoint", "directory"])?`, the stable comparator ID
  `"checkpoint_support.directory"`, and a pure, non-capturing, schema/default-normalized
  comparator. The comparator compares the configured directory (absent means the default
  template `~/.rcode/local/checkpoints`) without filesystem access, home lookup, symlink
  canonicalization, or path-existence checks. A raw representation change that normalizes
  equal still applies to the effective snapshot and increments the version with no pending
  path, as `CORE-API-07` specifies. The comparator treats an absent directory and the
  explicit default template `~/.rcode/local/checkpoints` as equivalent, compares path spellings
  after lexical normalization of redundant separators and `.` components without resolving
  `~`, home, or the filesystem, and considers differing normalized paths non-equivalent.
  Registration follows the core rule: re-registering the same `(path, comparator ID)` is
  idempotent; a different ID for the same path is `CoreError::Config`. Matching IDs
  contractually assert identical comparator semantics. No core amendment is required for
  this comparator contract. The typed `ExpandHome` conversion above is a separate
  validation/runtime step and never feeds this comparator.
- `retention` is hot: the next `stage` samples the latest committed effective value; a
  reload does not immediately prune existing generations. A value below 1 is rejected by
  `HOOK_CONFIG_VALIDATE` as a value-free candidate rejection.
- `HOOK_CONFIG_VALIDATE` validates the section side-effect-free for every candidate supplied
  by `ConfigStore`: object shape, non-empty/absolute-or-`~` directory, and retention range.
  It typed-resolves the effective directory — the configured value or the implicit default
  template `~/.rcode/local/checkpoints` when the field is absent — through the statically
  declared `ExpandHome` policy with this owner's captured immutable context. It MUST NOT
  create directories, open locks, or touch checkpoint files, and typed resolution performs
  no filesystem I/O. On a candidate error, the validator sets a value-free rejection reason
  and returns `HookOutcome::ShortCircuit`, not `Err`; startup and reload therefore return
  `CoreError::ConfigReloadRejected` as specified above. An explicit absolute path performs
  no home lookup. A resolvable directory change is pending, not a rejection.

### `CSP-API-03`: Namespace Identity and Lifetime OS File Lock

```rust
// Spec: CSP-API-03
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointNamespace(/* validated single segment */);

impl CheckpointNamespace {
    pub fn new(value: impl Into<String>) -> rcode_core::CoreResult<Self>;
    pub fn as_str(&self) -> &str;
}
```

- A namespace is a non-empty single path component matching `[A-Za-z0-9._-]+`; `.` and
  `..` are rejected. It MUST NOT contain a path separator, NUL, or Windows-reserved name.
  Invalid namespaces fail with `CoreError::Config`.
- Namespace directory layout:
  ```text
  <checkpoint.directory>/<namespace>/
  ├── lock
  └── generations/
  ```
- Before opening the lock, the component creates the namespace root and `generations/`
  directories (owner-only on Unix). `create_dir_all` races between processes are safe.
- The namespace lock is a persistent regular file at the stable path
  `<namespace root>/lock`, opened with
  `std::fs::OpenOptions::new().read(true).write(true).create(true)` (never append-only;
  Windows requires read/write). Exactly one `std::fs::File` handle is retained in the
  backend for the backend lifetime. The component MUST NOT call `try_clone`, reopen the
  lock path, close the handle, or unlink/rename/truncate/recreate the lock file while the
  namespace is active; the lock path is stable for the backend lifetime.
- Acquisition uses `std::fs::File::try_lock()` (stabilized in Rust 1.89, available at the
  project's Rust 1.99 minimum). `Err(std::fs::TryLockError::WouldBlock)` maps to a clear
  startup error using `CoreError::Checkpoint` (`CTR-ERR-01`); other errors map to
  `CoreError::Io`. The lock is acquired in `CheckpointSupport::post_init`, after successful
  startup validation and registry freeze, before the backend service is registered.
- The lock is held from acquisition for the **backend lifetime**, not per checkpoint and
  not per restore. `release_lock` is the orderly release path: it atomically seals
  admission, waits for every tracked blocking filesystem/commit/abort worker to exit, and
  performs the one final unlock; only then does the lock become reacquirable. Cancelling
  the release future does not release early: the backend stays closed and a later or
  concurrent `release_lock` resumes the wait and completes the unlock. If the backend is
  dropped without `release_lock`, active operation guards keep the lock lease alive until
  those workers exit; dropping idle backend state spawns no untracked I/O. The OS releases
  the lock on process exit. There is no heartbeat, PID file, mtime staleness check,
  timeout takeover, lock-directory symlink, or `create_new` stale-lock workaround. Crash
  recovery is exclusively kernel lock release.
- Admission is sealed atomically at `release_lock` start. A new or racing `load_latest`,
  `stage`, or not-yet-started `commit` rejects with `CoreError::Checkpoint`; a post-seal
  `abort` instead returns `Ok(())` without filesystem I/O and releases its handle/slot
  safely. Operations admitted before the seal finish under the tracking rules in
  `CSP-API-04`. No lock or staging-slot gap exists after a cancelled async future, because
  ownership lives in the blocking worker's guard, not in the future.
- The std lock is advisory on Unix (`flock`) and uses `LockFileEx` on Windows; it is a
  cooperative rcode lock, not a security sandbox. The configured directory MUST be on a
  local filesystem; network-filesystem semantics are unsupported. The lock file itself
  persists and carries no required content.
- A composition registers exactly one backend for its one namespace per process; direct
  test instances may construct backends for distinct namespaces without registering them.
  The std lock's behavior for multiple lock attempts through duplicated/related handles is
  platform-specific; the component does not rely on reentrancy. The namespace directory
  MUST NOT be deleted, renamed, or replaced by another process while the lock is held;
  advisory file locks bind to the opened file, so external directory replacement can
  defeat them. Only trusted local processes are in scope.
- After acquiring the lock at open, the component MAY remove `generations/.staging-*`
  directories left by a crashed process. Removing them is safe because no other writer can
  be staging under the held namespace lock. Cleanup inspects `symlink_metadata`, removes
  only real directories, and never follows symlinks; a `.staging-*` non-directory or symlink
  is logged and left untouched. Failure to remove a staging directory is logged and does
  not fail startup; staging directories are never treated as generations.
- Unknown entries in the namespace root other than `lock` and `generations/`, and unknown
  entries in `generations/` other than strictly named committed generation directories and
  `.staging-*` entries, are a corruption/composition error. A committed generation
  directory MUST be exactly 20 ASCII decimal digits and parse to `1..=u64::MAX`; any other
  name is malformed and is rejected, not treated as a generation. `.staging-*` handling is
  separate. The namespace directory is owned exclusively by this component.

### `CSP-API-04`: Generation Store, Staging, and Atomic Publication

```rust
// Spec: CSP-API-04
pub struct FileCheckpointBackend { /* ... */ }

impl FileCheckpointBackend {
    /// Production constructor used by `CheckpointSupport::post_init`. Reads the validated
    /// effective `"checkpoint"` section and samples hot `retention` from the current
    /// effective configuration at each `stage` start through the retained `ConfigStore`
    /// handle.
    pub async fn open_default(
        namespace: CheckpointNamespace,
        config_store: rcode_core::ConfigStore,
    ) -> rcode_core::CoreResult<Self>;

    /// Testable constructor with an injected config, retention source, home, filesystem,
    /// and clock. `retention` is sampled once at each `stage` start.
    pub async fn open(
        namespace: CheckpointNamespace,
        config: CheckpointConfig,
        retention: std::sync::Arc<dyn Fn() -> rcode_core::CoreResult<usize> + Send + Sync>,
        home: std::sync::Arc<dyn HomeDir>,
        fs: std::sync::Arc<dyn CheckpointFs>,
        clock: std::sync::Arc<dyn CheckpointClock>,
    ) -> rcode_core::CoreResult<Self>;

    /// Atomically seals admission, waits for every tracked blocking filesystem/commit/
    /// abort worker to exit, then releases the namespace lock. Idempotent and safe for
    /// concurrent callers; cancellation is resumable.
    pub async fn release_lock(&self) -> rcode_core::CoreResult<()>;
}

#[async_trait::async_trait]
impl rcode_core::CheckpointBackend for FileCheckpointBackend {
    async fn load_latest(&self)
        -> rcode_core::CoreResult<Option<rcode_core::CheckpointData>>;
    async fn stage(
        &self,
        data: rcode_core::CheckpointData,
        expected_participants: &[String],
        deadline: Option<tokio::time::Instant>,
    ) -> rcode_core::CoreResult<Box<dyn rcode_core::CheckpointStaging>>;
}
```

- The staging handle returned by `stage` implements the core-owned
  `CheckpointStaging` trait (`CORE-API-10`):
  `commit(self: Box<Self>) -> CoreResult<u64>` and
  `abort(self: Box<Self>) -> CoreResult<()>`. Both traits are `Send + Sync`.

- Committed generations are directories named by exactly 20 zero-padded ASCII decimal
  digits. This is the mandatory `fixed20` on-disk naming invariant, not a configuration
  field, feature flag, or runtime default. It represents IDs `1..=u64::MAX`:
  ```text
  generations/00000000000000000001/
  ├── manifest.json
  └── payloads/
      ├── agent_runtime.bin
      └── session_store.bin
  ```
- A committed generation directory name MUST be exactly 20 ASCII digits, with no sign,
  prefix, suffix, or whitespace, and MUST parse to a `u64` in `1..=u64::MAX`. Names with
  any other width—including 16- or 17-digit names—non-ASCII digits, or values above
  `u64::MAX` are malformed and rejected; they are never accepted as generations or
  silently skipped. `.staging-*` entries are handled separately and never count as
  generations.
- Generation IDs cover `1..=u64::MAX` and are allocated as `max(committed numeric IDs) + 1`
  under the namespace lock. The fixed 20-digit width exactly accommodates `u64::MAX`
  (`18446744073709551615`), so `u64::MAX` itself is a valid committed generation. When the
  highest committed ID is `u64::MAX`, the NEXT commit fails with a checked overflow error
  without wrapping, reusing, or publishing any generation. Every committed name has the
  same width, so lexical order equals numeric order; selection still parses and validates
  the numeric ID. For example, the former 16-digit boundary remains an ordered transition:
  `00009999999999999999` (`10^16-1`) precedes `00010000000000000000` (`10^16`).
- Staging uses a sibling directory `generations/.staging-<pid>-<monotonic counter>`, not a
  future generation name. A staging directory is never visible to restore and never
  counted as a generation.
- A backend permits at most one live staging operation at a time: a preparing worker or a
  returned staging handle. A concurrent `stage` call fails with `CoreError::Checkpoint`
  (`CTR-ERR-01`); this prevents generation-ID races and matches the single core checkpoint
  coordinator. The slot is acquired before staging I/O and retained until the handle is
  consumed/dropped or the preparing worker exits. It is never released merely because the
  `stage` future was cancelled.
- After lock acquisition, every `CheckpointFs` operation runs as a synchronous blocking
  call inside `tokio::task::spawn_blocking`, with a private lock-owning operation guard
  moved into the closure. The guard keeps the namespace-lock lease alive and is dropped
  only when the blocking transaction really exits; dropping the async future does not drop
  it. Staging transactions carry the single-staging-slot guard in the same closure.
  Consequently a cancelled future cannot create a lock or slot gap: `release_lock` cannot
  unlock until every guard exits, and a started commit cannot lose its slot.
- `release_lock` seals admission with one atomic transition at its start. Once sealed, the
  backend is permanently closed for new operations; `load_latest`, `stage`, and a
  not-yet-started `commit` reject with `CoreError::Checkpoint`, while a post-seal `abort`
  returns `Ok(())` without filesystem I/O and releases its handle/slot safely. The seal is
  checked again at stage step boundaries and before a staging handle is returned, so a
  stage admitted before the seal cannot return a usable handle afterward.
  Release then waits for all tracked guards to drop and performs exactly one final unlock.
  If the release future is cancelled, the seal and lock remain; a later or simultaneous
  release call resumes the same wait and finishes the unlock. All callers are safe, and no
  caller returns success before the tracked workers have exited. The final unlock itself
  runs in a tracked blocking transaction; cancellation before it completes leaves the
  backend closed, and a later release resumes it. After a successful unlock, repeated
  release calls return `Ok(())` without filesystem I/O. Release has no internal timeout:
  shutdown may wait while an underlying blocking I/O operation stalls.
- `stage` performs all fallible preparation in tracked blocking steps:
  1. Validate the core-owned `CheckpointData` (`format_version == 1`, `generation == 0`,
     sorted/unique path-safe participant IDs), the exact `expected_participants` set, and
     the optional absolute preparation `deadline` (`Some` supplied from the dedicated
     `with_checkpoint_preparation_timeout` window; `None` only for custom/test
     compositions that configured no preparation deadline).
  2. Create the staging directory on the same filesystem as the final generation.
  3. Write each participant payload to `payloads/<participant>.bin` with `create_new`,
     recording exact byte length and SHA-256 digest. Duplicate participant IDs and
     participant IDs with unsafe path characters are rejected.
  4. Write `manifest.json` last, containing the format, the allocated next generation ID
     (`data.generation` stays `0` while staging), timestamp, and sorted participant
     metadata.
  5. Flush and `sync_all` every payload and the manifest.
  6. On Unix, `fsync` the staging directory and `generations/` directory. Windows has no
     portable directory-fsync equivalent; file data is synced and the documented Windows
     crash-durability guarantee is weaker than POSIX.
  7. If `Some(deadline)` was supplied, verify it one final time. If it has expired, return
     `CoreError::Checkpoint` and abort without publishing. With `None` there is no
     preparation-deadline check.
  The preparing worker re-checks future cancellation and the admission seal between
  blocking steps. If either wins, it stops after the current step, best-effort removes its
  staging directory while still holding the lock, publishes nothing, and exits; the
  single-staging slot remains held until that worker exits.
- `commit` becomes **non-cancellable** once the final pre-rename check passes and the commit
  is admitted. When `Some(deadline)` was supplied, it starts with that one final deadline
  check; if that check fails, the staging is discarded, `commit` returns
  `CoreError::Checkpoint` without publishing, and no commit is started. With `None` it has
  no preparation-deadline check. A started commit holds the namespace lock and its staging
  slot until the blocking publication (including post-rename work) completes; release
  cannot unlock or reuse the slot before then. A commit that has not started when the seal
  wins rejects with `CoreError::Checkpoint` and performs no publication I/O. A started
  commit MUST NOT be wrapped in a timeout, `select!`, cancellation token, or drop-based
  abort by the caller. The commit step is a single `rename` of the staging directory to its
  numeric generation name, executed in a blocking task whose completion is independent of
  the async future; callers await its real result and MUST NOT race it against the
  preparation deadline. This deadline is the dedicated checkpoint preparation window,
  never the ordinary 5,000 ms run-task drain timeout.
- After a successful `rename`, the generation is authoritative even if a post-rename
  directory sync or retention deletion fails; those failures are logged and do not revert
  the commit. Before the `rename`, any error, cancellation, or deadline expiry removes the
  staging directory best-effort and leaves the previous newest generation authoritative.
  A crash before a successful post-rename directory sync can lose the newest generation at
  the filesystem level even though the in-process commit succeeded; in that case the
  previous complete generation remains the newest one visible on disk. The component never
  reports a pre-rename failure as a commit.
- A partial generation MUST NEVER be visible: the numeric generation directory exists only
  after the complete staging directory has been written, synced, and atomically renamed.
- `abort` admitted before the seal removes the staging directory best-effort and never
  publishes a generation. It returns `Ok(())` after a cleanup failure (the failure is
  logged) because no publication occurred. An already-started abort is tracked, so release
  waits for it. An `abort` called after the seal returns `Ok(())` without filesystem I/O,
  does not publish or start cleanup work, and releases its handle/slot safely; the
  leftover staging directory remains for startup cleanup.
- Dropping a staging handle before `commit` starts is a caller error but must not publish
  anything. Drop performs no filesystem I/O and spawns no untracked task; it only releases
  the idle slot locally. The leftover staging directory is removed by startup cleanup
  after the next lock acquisition. Idle returned handles are invalidated by the seal;
  because they have no in-flight worker, `release_lock` does not wait for them, and their
  later `commit`/`abort` calls perform no filesystem I/O.
- Dropping the `commit` future after the blocking publication has started does not undo the
  publication; its guard remains in the blocking transaction until completion, and callers
  MUST await it. These lifecycle rules add no core or protocol API; `release_lock` is
  component-local.

### `CSP-API-05`: Manifest Format and Integrity

`manifest.json` is strict JSON with exactly these fields:

```json
{
  "format": 1,
  "generation": 42,
  "created_at_ms": 1760000000000,
  "participants": [
    {
      "id": "agent_runtime",
      "schema_version": 1,
      "length": 12345,
      "sha256": "64 lowercase hex characters"
    }
  ]
}
```

- `format` is the checkpoint contract format. Version `1` is the only supported value; an
  unknown/higher format fails restore closed. Bumping the format requires coordinated core
  and component spec changes.
- `generation` must equal the numeric generation directory name and must be at least 1;
  generation `0` is invalid.
- `participants` is sorted by `id` and contains unique IDs. Each manifest `id` maps
  directly to the core-owned `ParticipantSnapshot::participant_id`; each ID is a path-safe
  namespace identifier. `schema_version` is the value core assigned from
  `CheckpointParticipant::schema_version()`; the component never parses a payload to derive
  or validate it.
- Payload files are addressed only as `payloads/<id>.bin`; the manifest MUST NOT carry a
  caller-controlled path. Each payload is opaque bytes to this component.
- `length` is the exact byte length; `sha256` is the SHA-256 digest of those exact bytes.
  The checksum detects truncation/corruption of a committed generation; it is not a
  secrecy mechanism and never classifies or redacts payload content.
- The manifest contains no raw configuration, payload contents, environment values,
  application-managed credentials, or rendered output/transcript history. User-authored
  content such as enabled CLI input-history entries appears only inside the opaque
  participant payload, never in the manifest, even when that content contains a secret.
  Errors name only the generation ID, participant ID, and a value-free reason.
- Generation directories contain exactly `manifest.json` and `payloads/`; `payloads/`
  contains exactly one file per manifest participant and no extra files. Unknown files or
  entries are a validation error. Committed generation and `payloads/` entries MUST be real
  directories, and `manifest.json`/payload entries MUST be regular files; symlinked or
  special entries are validation errors and are never followed.
- SHA-256 requires `sha2` `0.10` for payload integrity.

### `CSP-API-06`: Fail-Closed Latest Restore

- `load_latest()` returns `Ok(None)` only when the namespace contains no committed
  generation directory. This is a fresh start.
- Otherwise it validates every committed generation directory name strictly, selects the
  highest numeric generation directory, validates the entire selected generation, and
  returns the validated core-owned `CheckpointData`: `format_version`, the generation
  number, and participants sorted by `participant_id`, each carrying the manifest
  `schema_version` and the exact opaque payload bytes.
- It never falls back to an older generation. Any of the following is a terminal error:
  - missing/unreadable manifest, invalid JSON, unknown fields, unsupported `format`;
  - generation/directory mismatch, duplicate participant IDs, invalid participant IDs;
  - missing payload, extra payload/file, length mismatch, digest mismatch;
  - unknown entries in the namespace root, or entries in `generations/` other than
    strictly named committed generation directories and `.staging-*` staging directories;
  - a committed generation name that is not exactly 20 ASCII digits or does not parse to
    `1..=u64::MAX`, including 16- or 17-digit names, signs, whitespace, non-ASCII digits,
    zero, and twenty-digit values above `u64::MAX`;
  - unreadable directory or permission failure.
- A corrupt newest generation MUST NOT be deleted, truncated, repaired, skipped, or
  replaced automatically. The error is returned to the core restore coordinator, which
  aborts startup.
- Strict generation-directory naming is checked for every entry in `generations/` before
  selection, but only the selected newest generation's structure, manifest, and payloads
  are fully validated by automatic restore. Corrupt older generation contents are not
  consulted and may be removed by retention.
- Participant compatibility is not inferred here. `schema_version` is returned unchanged.
  The core coordinator compares the participant set with the current composition's
  declarations; each participant's `prepare_restore` decides whether it can accept the
  stored version. A missing/extra/duplicate participant or any participant-set mismatch
  is terminal at the core boundary, and a participant that cannot accept the stored
  `schema_version` returns an error that is terminal for the whole restore. Restore fails
  closed with no substitution, skip, or fallback to another generation.
- Restore always uses the **current** effective configuration. The checkpoint stores no
  configuration document and never restores old directory, namespace, retention, model,
  provider, tool, or frontend settings.
- Participant payloads MUST be self-contained for the state they represent. The checkpoint
  contract has no external-reference-only payload form: this component stores the supplied
  bytes verbatim and never resolves a path, pointer, or watermark. The owning participant,
  not this component, verifies external backing state and enforces fail-closed restore:
  - `session_store` JSONL captures only the process-local live-opened session set, holding
    every captured session's lease through the complete capture. Its payload contains full
    metadata/history plus exact per-file byte-length/SHA-256 fingerprints, never a
    reference-only path or watermark. During capture, before the generation is published,
    for external JSONL and Memory `SessionStore` it compares each active session's full
    `SessionMeta` from the existing controller against the authoritative stored metadata
    while the retained leases are held (JSONL) or against the stable store state (Memory).
    The `agent_runtime` internal fallback is compared only if it actually owns an
    independent metadata copy; no duplicate is implied or required solely for this check.
    A session missing from stored metadata or any metadata mismatch aborts the generation;
    the previous generation remains authoritative. Same-valued reincarnations are
    indistinguishable to this check; no incarnation token or new shared API is introduced.
    The backend stores the resulting snapshot as opaque bytes and never parses or compares
    `SessionMeta`. User-authored messages and metadata are carried verbatim, even if the
    user pasted a secret into them; they are not classified or redacted by this component.
    Restore validation is point-in-time participant preflight: it acquires the captured
    sessions' leases in ascending order, verifies every referenced fingerprint and
    metadata/history while held, fails closed on missing/corrupt/drifted data observed at
    that point, and releases every held lease before `prepare_restore` returns;
    `apply_restore` retains no session lease and modifies no external JSONL. Appends,
    deletions, or delete/recreate by cooperating processes after preflight and before
    overall restore completes, including during other participants' prepare/apply, are
    accepted live multiwriter changes and are not revalidated; newer JSONL is never
    overwritten. No incarnation token or new shared API is introduced (`STR-API-06`).
  - `frontend_cli` captures only an enabled, successfully loaded file-backed input history.
    Captured entries are carried verbatim, including secret-shaped user text; the backend
    never scans or classifies them. Same-path restore accepts exactly the capture-time
    backing-file baseline or the exact canonical bytes the same CLI wrote after capture;
    any other drift fails closed. `history_file = None`/disabled persistence is excluded, a
    changed sink follows current configuration without migration, and restore never writes
    the backing file (`CLI-API-05`).
  - `observability` restores the complete stateful metrics set, including global/per-session
    `AgentMetrics`, latency summaries/histograms, agent-tree rows, and `TurnUsage`
    reconciliation state, without replaying events (`OBS-API-05`).
  This component verifies only the integrity of the payload bytes it stores and never
  acquires session, history-file, or store leases.
- Validation/layout failures are returned as `CoreError::Checkpoint` with a value-free
  reason naming only generation/participant IDs; raw I/O failures may remain
  `CoreError::Io`.

### `CSP-API-07`: Retention

- The default retention is 3 complete generations; the configured value must be at least 1.
- Retention is applied only **after** a successful commit and only to committed numeric
  generation directories. It never runs during staging, restore, or config reload.
- The newest generation is always retained. If retention is 1, the previous generation is
  deleted only after the new generation is authoritative.
- `retention` changes are hot and govern the next commit; the component does not prune
  immediately on the config event. The value is sampled once from the current effective
  `"checkpoint"` section when `stage` begins (through the backend's retained
  `ConfigStore` handle, not through a cached or observer-updated value) and governs that
  generation's post-commit pruning. A reload committed later applies to a subsequent
  generation. A decrease therefore takes effect at the next successful commit that begins
  after that commit.
- Deletion failures are logged and do not fail or revert the commit. A later commit retries
  pruning. Staging directories are not retention candidates.

### `CSP-API-08`: Backend Service and Test Seams

- The backend implements the core-owned `dyn CheckpointBackend` service
  (`CORE-API-10`). It is registered once on the root `Scope` during
  `CheckpointSupport::post_init`, after configuration validation and backend activation,
  and before Core's backend check/restore. It operates only on the core-owned opaque
  `CheckpointData`/`ParticipantSnapshot` types; it introduces no domain types.
- The core-owned `rcode_core::InMemoryCheckpointBackend` is a test-only backend and is
  never auto-installed or used in production. This crate neither provides nor registers
  it. Test `Engine`s register it explicitly on the root `Scope`; production compositions
  register `CheckpointSupport` (or a custom `dyn CheckpointBackend`).
- The concrete `FileCheckpointBackend` is public so component tests and embedding binaries
  can construct it without an `Engine`; normal compositions use `CheckpointSupport`.
- Testable seams, not part of the stable public contract:
  ```rust
  pub trait HomeDir: Send + Sync {
      fn home(&self) -> Option<std::path::PathBuf>;
  }

  pub trait CheckpointClock: Send + Sync {
      fn now(&self) -> tokio::time::Instant;
      fn unix_ms(&self) -> u64;
  }
  ```
  - `HomeDir` returns the home directory. Production reads only `HOME` (Unix) or
    `USERPROFILE` (Windows), solely to construct the immutable `ConfigResolutionContext`
    and resolve a leading `~`; tests inject a fixed value. The component reads no other
    process-environment value. The resolved home value is never persisted, logged, or
    included in manifests, payloads, or errors.
  - `CheckpointFs` is a doc-hidden test seam over directory creation, file
    open/write/sync, rename, read, metadata, directory sync, and removal. Its method set is
    exactly the operations exercised by the fault-injection list below. Its methods are
    synchronous and blocking: production implements them with blocking filesystem calls,
    and every invocation after lock acquisition runs inside `tokio::task::spawn_blocking`
    with the lock-owning operation guard (and, for staging, the slot guard) moved into the
    closure. Tests inject failures and gates at named steps, and a gate blocks inside the
    tracked blocking transaction rather than on an async worker. The final signatures MUST
    carry the Unix creation mode (or an equivalent private-creation hook) for
    `create_dir`/`create_new` so owner-only permissions are enforceable and testable
    (`CSP-ACC-12`); non-Unix implementations ignore it. Startup-only creation of the
    configured checkpoint root may use `std::fs::create_dir_all` directly; tests pass an
    existing `TempDir` root, so fault injection starts at the namespace directory.
    `FileCheckpointBackend::open` is `#[doc(hidden)]` and intended for in-crate tests;
    external integration tests construct a root `Scope` whose effective `"checkpoint"`
    section points at an absolute temporary directory and use `open_default`.
  - `CheckpointClock` returns `tokio::time::Instant` for deadlines and `unix_ms` for the
    informational manifest timestamp; production uses Tokio time and `SystemTime`; tests
    use a manually advanced clock with no sleeps. It has no sleep method. Clock skew never
    affects correctness.
  - Backend-detected expiry of a supplied `Some` preparation deadline returns
    `CoreError::Checkpoint` at both `stage` and `commit`, matching the core-owned
    `InMemoryCheckpointBackend`; no timeout error variant is introduced.
- Fault-injection points MUST include at least: create staging, write payload, sync
  payload, write manifest, sync manifest, sync directory, pre-commit deadline check,
  rename, post-rename sync, and retention deletion.
- Tests MUST NOT mutate process environment or current directory, MUST use unique
  `tempfile::TempDir` roots, and MUST NOT rely on fixed paths, real home directories, or
  arbitrary sleeps (`CTR-INV-07`).

## Invariants

- **`CSP-INV-01` (Complete Generation Visibility)**: A committed generation is visible
  only after every payload and the manifest are fully written, synced, and the staging
  directory is atomically renamed. No partial generation is ever selectable.
- **`CSP-INV-02` (Fail-Closed Latest Restore)**: Automatic restore validates the highest
  committed generation in full and never falls back to an older generation. A corrupt or
  incompatible newest generation or participant set aborts restore.
- **`CSP-INV-03` (Namespace Lock Lifetime and Stability)**: The namespace OS file lock is
  exclusive for the backend lifetime over the stable `<namespace root>/lock` file. The
  lock path is never unlinked, renamed, truncated, recreated, or reopened; the lock is
  never re-acquired per checkpoint and never replaced by heartbeat/staleness logic. It
  remains held while `release_lock` atomically seals admission, until every tracked
  blocking filesystem/commit/abort worker has exited, and is then unlocked exactly once;
  shutdown awaits that release. A cancelled release leaves the backend closed and the lock
  held, and a later or concurrent release resumes the wait without an early unlock.
  Dropping idle backend state spawns no untracked I/O; active operation guards retain the
  lock lease until their workers exit. Process exit releases the OS lock. There is no lock
  or staging-slot gap after a cancelled async future.
- **`CSP-INV-04` (Non-Cancellable Commit)**: Once the final pre-rename deadline check
  passes (or immediately when no preparation deadline was supplied), the atomic
  publication step is awaited to its real result and MUST NOT be cancelled, timed out, or
  retried by the component or caller. The preparation deadline is the dedicated
  checkpoint preparation window (30,000 ms in the three standard presets), never the
  separate 5,000 ms ordinary run-task drain timeout. If preparation expires before that
  point, no commit starts and the previous generation remains authoritative.
- **`CSP-INV-05` (Retention Safety)**: Retention runs only after commit, keeps the newest
  generation, and applies the configured value to the next commit. Retention failure never
  invalidates a committed generation.
- **`CSP-INV-06` (Credential Boundary)**: The component never reads raw configuration
  documents, application-managed credentials, CLI history backing files, or
  process-environment values other than `HOME` (Unix) / `USERPROFILE` (Windows) through
  `HomeDir` solely for home resolution; those two values are never persisted, logged, or
  included in manifests, payloads, or errors. It never copies payload bytes into its
  manifest, logs, or errors. Participant
  payloads are opaque, participant-owned state: exclusion is by source, not by byte
  pattern. The owning participant excludes bytes sourced from application-managed
  credential/config/environment state, while user-authored content is carried verbatim
  and is not scanned, classified, or redacted by this component. If user-authored text
  happens to contain the same byte sequence as an application-managed credential, those
  user-sourced bytes remain in the payload unchanged. The component's own metadata is
  value-free.
- **`CSP-INV-07` (Current Configuration)**: Restore uses the current effective
  configuration and never restores old configuration values. The checkpoint format carries
  no configuration document.
- **`CSP-INV-08` (No Repair / No Fallback)**: The component never repairs, truncates,
  renames, or deletes a corrupt newest generation to make restore succeed. Only explicit
  retention may delete older generations.
- **`CSP-INV-09` (Self-Contained Participant Payloads)**: The checkpoint contract accepts
  only complete participant payload bytes; the backend never creates, interprets, or
  resolves an external-reference-only placeholder. It never resolves a path, pointer, or
  watermark and never reads or writes external application data. In particular, JSONL
  live-session payloads carry full data plus fingerprints, CLI input-history payloads
  carry entries plus scoped fingerprints, and metrics payloads carry full state; none is a
  reference-only placeholder. A participant restore that observes external drift or newer
  data during its own preflight MUST fail closed. For external JSONL, that validation is
  point-in-time at participant preflight; changes after preflight and before overall
  restore completes are accepted and are not revalidated, while newer JSONL is never
  overwritten. Other external-state ownership remains with the owning participant.

## What It MUST NOT Do

- **`CSP-EXC-01`**: MUST NOT perform application-state capture, extension invocation,
  external ingress stop, internal admission control, producer/observer drain, scope
  cancellation, or restore ordering; those belong to core and the owning extensions. It
  MUST NOT own, seal, or inspect any admission gate, and it MUST NOT add a quiescence
  phase, an `EventBus` admission API, or an admission capability; it only stores bytes
  after capture.
- **`CSP-EXC-02`**: MUST NOT directly depend on `rcode-protocol`, any extension crate, a preset, or
  `rcode-build`; its only additional internal dependency beyond `rcode-core` is the
  explicitly approved `rcode-config-contract` for owner-local configuration registration
  and safe presentation (`ARCH-INV-02`, `CQC-API-01..02`). Do not enable the `editor` feature; the isolated graph stays Protocol-free. Feature unification in other compositions grants no editor access.
- **`CSP-EXC-03`**: MUST NOT open, read, lock, verify, repair, or delete the shared JSONL
  session store, session files, or frontend history backing files; it only stores and
  returns opaque participant payload bytes. It MUST NOT parse, compare, or resolve session
  metadata; the pre-publication ABA/metadata check is participant-owned. An enabled CLI
  input-history payload is stored like any other opaque payload, never interpreted and
  never written back. The checkpoint namespace lock is not a session lease.
- **`CSP-EXC-04`**: MUST NOT use heartbeat files, PID files, mtime staleness checks,
  timeout-based lock takeover, `create_new` stale-lock recovery, or network-filesystem lock
  emulation.
- **`CSP-EXC-05`**: MUST NOT use a `latest` symlink or pointer file as the commit marker;
  the atomic generation-directory rename is the only commit point.
- **`CSP-EXC-06`**: MUST NOT log, format in `Debug`/`Display`, or expose payload bytes in
  errors or metadata; the only payload-return path is the core-owned
  `CheckpointData`/`ParticipantSnapshot` contract. Raw configuration, application-managed
  credentials, environment values, rendered output/transcript history, and raw CLI
  input-history text MUST NOT appear in logs or errors, and application-managed
  credentials, raw configuration documents, and environment material MUST NOT enter
  checkpoints (`CTR-INV-06`). User-authored content captured by a participant remains
  verbatim in its opaque payload even when it contains a secret; the component does not
  inspect payload bytes to classify them.
- **`CSP-EXC-07`**: MUST NOT fall back to an older, non-newest generation, auto-repair a
  corrupt generation, or treat an unknown entry as an empty/fresh namespace.
- **`CSP-EXC-08`**: MUST NOT introduce native OpenSSL, dynamic loading, `nix`/`rustix`/
  `fs2` lock crates, or external runtimes (`DIR-INV-03`, `DIR-EXC-03`).
- **`CSP-EXC-09`**: MUST NOT introduce an external-reference-only participant payload
  form, resolve an external path/pointer/watermark, or overwrite external application data
  during restore; such state is the owning participant's self-contained payload
  (`CSP-INV-09`, `CSP-API-06`).

## Dependencies & Configuration

- **Runtime Dependencies**:
  - `rcode-core` (`Extension`, `Scope`, `CoreError`, `ConfigStore`,
    `CheckpointBackend`, `CheckpointStaging`, `CheckpointParticipation`,
    `CheckpointData`, `ParticipantSnapshot` — `CORE-API-09`/`CORE-API-10`)
  - `rcode-config-contract` (`CQC-API-01..02` only; owner-local declaration/evaluation
    and registered safe presentation; no loader or extension dependency)
  - `tokio` (`fs`, `sync`, `time`, `rt`, `macros` — declared directly)
  - `async-trait`
  - `serde` (with `derive`), `serde_json`
  - `tracing`
  - `sha2` (`0.10`) for SHA-256 payload integrity
- **Test-Only Dependencies**:
  - `tokio` (`macros`, `rt`, `rt-multi-thread`)
  - `tempfile` (`3`) for unique per-test temporary directories
- **Forbidden Direct Dependencies**: `rcode-protocol`, `rcode-command-contract`, any extension
  crate, `rcode-build`, UI/HTTP/TLS crates, `nix`/`rustix`/`fs2`, and any C-linked native
  library.
- **Configuration Namespace**: `"checkpoint"` with `directory` (restart-required) and
  `retention` (hot, next commit). The namespace path segment is a constructor argument, not
  configuration.
- **Cargo Metadata**: `create_extension` (`BLD-API-01`).
- **Workspace**: `rcode/extensions/checkpoint_support/` (`CTR-INV-05`/`CTR-INV-06`).
- **Namespace**: selected by the composition, never inferred from the host or configuration.

## Preset and Custom-Program Integration

The preset composition contract is; custom programs using this component MUST also satisfy
it:

1. Depend on `rcode-checkpoint-support` with its graph-only `rcode-config-contract` dependency.
2. Supply exactly one instance. With discovery, register `CheckpointNamespace::new("<namespace>")?` on the built engine’s root scope before `init`.
   With explicit registration use `CheckpointSupport::new` before `build`. The extension registers its root backend service
   during `post_init`, after startup validation and before Core's mandatory backend check
   and restore.
3. Declare the root checkpoint participation through
   `EngineBuilder::with_root_checkpoint_participation(CheckpointParticipation::Stateless)`
   for the three current presets; a preset that owns persistent root `Scope` state instead
   supplies a root `CheckpointParticipant` as in `CSP-API-01`.
4. For each standard preset, pass exactly `Duration::from_secs(30)` to the dedicated
   `EngineBuilder::with_checkpoint_preparation_timeout` API (`CORE-API-02`),
   which bounds StopIngress, DrainProducers, DrainObservers, capture, staging, and the
   final pre-commit deadline check. Custom programs MUST configure a dedicated
   preparation timeout distinct from the ordinary drain; 30,000 ms is the standard preset
   value, not a core-imposed constant.
5. For each standard preset, pass exactly `Duration::from_secs(5)` to the ordinary
   `EngineBuilder::with_shutdown_timeout` API. It governs only the post-checkpoint
   run-task drain and MUST NOT be reused as the checkpoint preparation window. Custom
   programs retain an independent ordinary drain setting.
6. Keep the preparation timeout and ordinary run-task drain timeout as separate settings
   with independent failure semantics; a checkpoint preparation timeout does not change
   how long ordinary run tasks are drained at shutdown.
7. Never start the atomic commit after the preparation deadline; await the commit to its
   real result even if an OS stall makes total shutdown exceed the preparation window.
8. Report a preparation timeout as a failure without publishing a partial generation; the
   previous complete checkpoint remains authoritative.
9. Use only the existing `CORE-API-09` phases for checkpoint quiescence; no composition
   adds a phase, an `EventBus` admission API, or an admission capability token.
   `StopIngress` closes external ingress first (listeners, terminal/TUI input, watchers,
   scheduler triggers) without waiting for already-admitted work. Trusted internal calls
   (turn submission, mailbox messages, controller/lifecycle calls, and manual config
   reloads) remain admitted throughout the global `DrainProducers` pass, including calls
   that arrive during that bounded window. Each component seals final internal admission
   at the start of its `DrainObservers` callback, after the complete global
   `DrainProducers` pass. Capture starts only after all three phases returned `Ok` and
   admitted work has drained; the backend stages only after capture, so a generation never
   begins while admitted work remains.
10. Obey the trusted producer convention. A composition whose own wiring (for example
    `src/main.rs`) owns event producers or publishers outside a registered `Extension`
    MUST stop and join them before requesting graceful shutdown, or encapsulate them in a
    registered `Extension` that declares the existing `after(consumer)` ordering and joins
    all producer/publish futures before returning from `DrainProducers`. The root
    checkpoint participant has no `quiesce` hook, so capture cannot drain root-owned
    producers retroactively, and `Stateless` root participation does not remove this
    obligation. The bus does not mechanically enforce ordered publisher drain: a violating
    publisher can silently lose events even when `publish` returned `Ok`. The three
    standard presets own no such publishers; their frontends, runtime workers, and
    watchers are registered extensions.

A custom program MAY instead provide its own `dyn CheckpointBackend` implementation; the
core startup requirement is the registered backend service, not this specific crate.
Isolated `Engine` tests MUST explicitly register the core-owned
`InMemoryCheckpointBackend`, never a production file backend and never an auto-default.

| Preset | Namespace | Root participation | Checkpoint config default | Preparation deadline | Ordinary run-task drain |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `chatbot` | `chatbot` | `Stateless` | `directory` omitted (`~/.rcode/local/checkpoints`), `retention = 3` | 30,000 ms | 5,000 ms |
| `daemon` | `daemon` | `Stateless` | `directory` omitted (`~/.rcode/local/checkpoints`), `retention = 3` | 30,000 ms | 5,000 ms |
| `minimal` | `minimal` | `Stateless` | `directory` omitted (`~/.rcode/local/checkpoints`), `retention = 3` | 30,000 ms | 5,000 ms |

The three standard presets use the checkpoint extension (`PMIN-API-01`/`PMIN-API-02`,
`PBOT-API-01`/`PBOT-API-02`, `PDMN-API-01`/`PDMN-API-02`), declare `Stateless` root
participation, and use the 30,000 ms/5,000 ms split (`PBOT-ACC-05`, `PDMN-ACC-05`). A
preset that owns persistent root `Scope` state must provide a root participant instead of
declaring `Stateless`.

## Extension Participation Contract

Every extension MUST implement `Extension::checkpoint_participation()` as a required
method returning `CheckpointParticipation::Stateless` or
`CheckpointParticipation::Participant(Arc<dyn CheckpointParticipant>)`
(`CORE-API-01`/`CORE-API-09`); there is no undeclared default. The required participation
and ownership boundaries are:

| Extension | Contract | Participation | State to capture / notes |
| :--- | :--- | :--- | :--- |
| `agent_runtime` | `AGT-API-08` | `Participant` | Restorable session scopes, live handles, session metadata needed to rebuild them, artifacts, unread mailboxes, and fallback store/ID-allocator state; live turns/subagent trees do not exist after drain and MUST NOT be claimed. User-authored conversation content is carried verbatim, even when secret-shaped, and is never classified by the backend. |
| `session_store` | `STR-API-06` | `Participant` | `Memory`: every process-local session with full metadata/history. `Jsonl`: only the process-local live-opened session set, with all captured sessions' leases held through capture; payload contains full metadata/history plus exact per-file byte-length/SHA-256 fingerprints, never a reference-only path/watermark. During capture, before publication, for external JSONL and Memory `SessionStore` it compares each active session's full `SessionMeta` from the existing controller against the authoritative stored metadata under retained leases (JSONL) or the stable store state (Memory); the `agent_runtime` internal fallback is compared only if it actually owns an independent metadata copy—no duplicate is implied or required solely for this check. A session missing from stored metadata or any metadata mismatch aborts the generation and retains the prior one. Same-valued reincarnations are indistinguishable to this check; no incarnation token or new shared API is introduced. Restore validation is point-in-time participant preflight: under ascending held leases it verifies referenced metadata/history and fingerprints, fails closed on missing/corrupt/drifted data observed then, and releases every lease before `prepare_restore` returns; `apply_restore` retains no lease and modifies no external JSONL. Later appends, deletes, or delete/recreates by cooperating processes before overall restore completes, including during other participants' prepare/apply, are accepted and not revalidated; newer JSONL is never overwritten. User-authored messages and session metadata are carried verbatim, even when secret-shaped; application-managed credentials/configuration/environment material is never part of the payload. |
| `tool_runtime` | `TOOL-API-05` | `Stateless` | The root `WorkspacePolicy`, visibility group, reservations/bridges, and tool definitions are rebuilt from current configuration and startup wiring; no policy or tool state is checkpointed. |
| `llm_providers` | `LLM-API-04` | `Stateless` | Providers, clients, endpoints, and credentials rebuild from current configuration/environment; inline `Secret` values are never checkpointed and must be re-supplied on restart. |
| `config_loader` | `CFG-API-07` | `Stateless` | Current effective configuration is the restore input; no configuration snapshot/document, source selection, watcher, or pending state is checkpointed. |
| `frontend_cli` | `CLI-API-05` | `Participant` | Captures only an enabled, successfully loaded file-backed input history: path, entries in order, capture-time backing-file fingerprint (bytes or absence), and canonical persisted-form fingerprint. Same-path restore accepts exactly the capture-time baseline or the exact canonical bytes the same CLI wrote after capture; any other drift fails closed. `history_file = None`/disabled history is never captured; a changed sink follows current configuration without migration; restore never writes the backing file. Rendered output/transcript history is never captured. Captured entries are carried verbatim, including secret-shaped user text, and are never scanned or redacted by the backend. |
| `frontend_daemon` | `DMN-API-05` | `Stateless` | Connections, pending RPC/frame buffers, token buckets, subscriptions, schedulers, listeners, and event-forwarder buffers are live/transient state and are not restored. |
| `observability` | `OBS-API-05` | `Participant` | Preserve stateful metrics in full: global/per-session `AgentMetrics`, `LatencySummary`/histogram buckets, agent-tree rows, and per-turn `TurnUsage` reconciliation state; restore wholesale without event replay. |
| `checkpoint_support` | `CSP-API-01` | `Stateless` | The generation store is the checkpoint mechanism; `FileCheckpointBackend` is not an `Extension` and has no `quiesce` callback, and the extension captures no self-state and performs no admission control or drain work. |

### Checkpoint Drain Window

The table above defines what is captured; the shared quiescence ordering is fixed by
`CORE-API-09` and applies to every extension and composition. It is a trusted native
contract rather than a mechanically enforced capability model:

- `StopIngress` (reverse topological order, outermost frontends first) closes only
  **external** ingress: listeners, terminal/TUI input, filesystem watchers, and scheduler
  triggers. It does not wait for admitted work; that work keeps running. The phase never
  cancels a turn, destroys restorable state, or emits a destructive close event.
- Throughout the global `DrainProducers` pass (reverse topological order), trusted
  **internal** calls remain admitted: turn submission, mailbox messages,
  controller/lifecycle calls, and manual config reloads, including calls that arrive while
  previously admitted producers drain. Every extension stops its own producers and joins
  all producer/publish futures before its callback returns `Ok`, so previously admitted
  work and in-flight publications are drained at the end of that pass. Publishers declare
  the existing `after(consumer)` edges so reverse-topological drain visits them before
  their consumers.
- At the **start** of each component's `DrainObservers` callback (topological order),
  after the complete global `DrainProducers` pass, the final internal admission seal takes
  effect for that component: it admits no new internal call afterwards. The callback then
  drains every observer receiver to empty, so derived state (for example stateful metrics)
  reflects every event actually delivered during producer drain.
- Capture runs only after all three phases returned `Ok` and admitted work has drained;
  capture never starts while admitted work or an ordered producer's in-flight publication
  remains. This component stages and commits only after capture.
- The seal/fence is not an enqueue-time linearization; `EventBus` cannot distinguish
  enqueue time relative to the seal. A non-compliant publisher that publishes after the
  seal and races the final fence may have its event drained, routed, captured, or lost
  even when `publish` returned `Ok`; no deterministic outcome is promised for that race.
  Once that receiver's final `DrainObservers` fence completes and its run loop is frozen,
  later publications are not routed or dispatched. Compliant, already-admitted work and
  pre-seal queued reliable events retain their strict completion/no-loss guarantee. No
  new phase, capability token, or bus admission API is introduced.
- The root checkpoint participant has no `quiesce` hook. Root-owned publishers MUST be
  stopped and joined before the composition requests graceful shutdown, or be encapsulated
  in a registered `Extension` that declares the existing `after(consumer)` edges and joins
  them in `DrainProducers`; capture cannot drain root-owned producers retroactively.

## Acceptance / Verification

- **`CSP-ACC-01`**: Config tests verify the absent section/field defaults (`~/.rcode/local/checkpoints`,
  retention 3), partial-section fallback, `~`/`USERPROFILE` home injection, absolute-path
  acceptance, relative/`..`/empty directory rejection, retention `< 1` rejection, exactly
  `["checkpoint", "directory"]` restart-required declaration, and hot `retention` that
  affects only the next commit. They also verify the directory comparator is pure and
  non-capturing: absent vs explicit default template, raw representation changes that
  normalize equal, no filesystem/home/symlink access, no pending path for normalized-equal
  changes, the core-specified effective-version behavior, the stable comparator ID
  `"checkpoint_support.directory"`, same-ID re-registration idempotence, and different-ID
  rejection. The owner-local CQC declaration and presentation callback are explicitly
  registered before validation; the callback projects only the safe `directory` and
  `retention` owner values from its supplied candidate and never receives or returns a raw
  document, snapshot, arbitrary path request, or unproven executable-expression result.
  They also verify the static `InputSyntax` definitions (`String` with path rule for
  `directory`, `Integer` with `min = 1` for `retention`), `Ignore` unknown-section policy,
  and no configured-ID completion opt-in or hidden members.
  They also verify `HomeDir` is the only environment-reading seam: production may read
  only `HOME`/`USERPROFILE` for `~` resolution, and an injected home sentinel is absent
  from manifests, payloads, logs, and errors.
- **`CSP-ACC-02`**: Namespace/lock tests verify `CheckpointNamespace` rejects empty, `.`,
  `..`, separators, NUL, and Windows-reserved names; `File::try_lock` acquisition on the
  stable `<namespace root>/lock` file; `WouldBlock` startup failure for a second backend
  on the same namespace; success for distinct namespaces or distinct configured roots;
  release on drop/shutdown/process exit only after tracked workers exit; no untracked
  drop I/O; no heartbeat/PID/stale file; no lock-file unlink/rename/truncate/recreate; and
  no lock re-acquisition per commit.
- **`CSP-ACC-03`**: Generation-layout and commit tests verify staging invisibility,
  complete payload/manifest writes, fsync/rename ordering, atomic publication,
  single-live-staging busy rejection, previous-generation authority on any pre-rename
  failure or abort, and crash-leftover staging cleanup after lock acquisition, including
  symlink-safe cleanup that never follows or removes a target outside the namespace. They
  also verify the mandatory `fixed20` on-disk naming invariant (not a configuration
  field, feature flag, or default): committed names are exactly 20 ASCII digits;
  the former 16-digit boundary `00009999999999999999` (`10^16-1`) precedes
  `00010000000000000000` (`10^16`) both lexically and numerically; seeding `u64::MAX-1`
  (`18446744073709551614`) allows a commit to `u64::MAX` (`18446744073709551615`), which is
  a valid committed generation and selected as newest, while the NEXT commit fails with
  checked overflow and writes neither a wrapped/zero ID nor a 21-digit name. Malformed
  committed names are rejected rather than silently accepted, including 16- and 17-digit
  names, zero, signs, whitespace, non-ASCII digits, and twenty-digit values above
  `u64::MAX`; `.staging-*` remains separately ignored/cleaned and is never treated as a
  committed generation.
- **`CSP-ACC-04`**: Deadline tests verify an already-expired `Some` deadline performs no
  staging and returns `CoreError::Checkpoint`; a failed final pre-rename deadline check
  starts no commit, returns `CoreError::Checkpoint`, and leaves the previous newest
  generation authoritative; and an expired/cancelled staging leaves no generation. They
  also verify backend-detected deadline expiry is `CoreError::Checkpoint` at both `stage`
  and `commit`, matching the core-owned `InMemoryCheckpointBackend`; the 30,000 ms
  preparation deadline comes from the dedicated `with_checkpoint_preparation_timeout` API;
  the separate 5,000 ms `with_shutdown_timeout` governs only the ordinary post-checkpoint
  run-task drain; and `None` deadline behavior is used only by custom/test compositions.
- **`CSP-ACC-05`**: Non-cancellable commit tests inject a gate/slow rename beyond the
  deadline and verify the commit future completes with the real result and the generation
  is visible; the caller never times out or races the commit.
- **`CSP-ACC-06`**: Restore tests verify `None` for an empty namespace; highest-generation
  selection; full manifest/payload validation; terminal failure for corrupt manifest,
  wrong generation, unsupported format, duplicate/unsafe participant IDs, missing/extra
  payload, length/digest mismatch, permission/read errors, unknown entries, and
  symlinked/special entries; absence of any fallback to an older generation; no
  mutation/repair of the corrupt generation; and
  crash-shaped tests where no new generation was committed restoring the newest previously
  committed generation.
- **`CSP-ACC-07`**: Retention tests verify default 3, retained newest N after successive
  commits, retention 1, hot decrease applying at the next commit, no pruning on reload,
  deletion-failure tolerance, and the newest generation always retained.
- **`CSP-ACC-08`**: Credential-boundary tests distinguish provenance, not byte values, using
  two distinct sentinels. Before capture, a genuine application-managed credential
  sentinel (an API-key-style provider value, a raw configuration value, and a
  `*_env`-reached value supplied through test configuration or an injected
  environment/provider source; no process-environment mutation, `CSP-ACC-10`) is placed
  in the trusted in-memory `ConfigDocument`/effective configuration. The in-memory
  `ConfigDocument`/`ConfigSnapshot` MAY retain it and is not required to omit it
  (`CORE-API-07`). The test asserts that the managed-source copy is absent from every
  committed artifact: it is not persisted as a `ConfigSnapshot`/`ConfigDocument` in the
  namespace, is not copied into any manifest or payload, and is not rendered in logs or
  errors. It does not assert that raw in-memory configuration or a
  `ConfigSnapshot` withholds the value from trusted `document()`/`raw_section()` readers.
  A rendered output/transcript sentinel and any other application state excluded by a
  participant's capture contract likewise remain absent from the committed generation.
  The permitted-content sentinel is a different byte sequence placed in user-authored
  content (a user message and an enabled, successfully loaded CLI input-history entry); it
  is preserved byte-exact inside that participant's opaque payload even when
  secret-shaped, while the permitted sentinel is absent from the manifest, logs, and
  errors. Because exclusion is by source, a user-authored byte sequence that coincides
  with an application-managed credential is not a violation and remains verbatim; the
  distinct sentinels keep the absent-versus-present assertions unambiguous. They do not
  assert that the backend classifies, scans, or redacts payload bytes. Payload files are
  opaque and are never copied into metadata. `history_file = None` or disabled-history
  input is excluded by the owning participant contract (`CLI-API-05`, `CLI-EXC-05`).
- **`CSP-ACC-09`**: Fault-injection tests exercise every synchronous `CheckpointFs`
  failure/gate point inside its tracked `spawn_blocking` transaction, plus the pre-commit
  deadline gate, and verify the expected error (including `CoreError::Checkpoint` for
  deadline expiry), no visible generation, previous-generation preservation, and
  best-effort staging cleanup while the worker still holds the lock. A manual clock drives
  `now`/`unix_ms` deterministically; there is no `sleep_until` and no arbitrary sleep.
- **`CSP-ACC-10`**: Isolation tests use unique `tempfile::TempDir` roots, injected home/fs/
  clock, no `std::env::set_var`/`remove_var`, no current-directory mutation, no fixed ports,
  and pass in parallel under `cargo test` (`CTR-INV-07`).
- **`CSP-ACC-11`**: Integration tests with mock participants verify that the caller-supplied
  expected participant set is enforced, duplicate participants are rejected, an empty
  all-stateless generation commits and restores, participant-set/schema mismatch fails
  restore closed, and payloads are stored/returned byte-exact without interpretation. The
  same mock composition verifies the shared drain window: external ingress is refused after
  `StopIngress`; a trusted internal call admitted during the global `DrainProducers` pass
  is delivered and drained before capture; the final internal admission seal takes effect
  at the start of each component's `DrainObservers` callback; and `stage` is invoked only
  after all three phases returned `Ok` and capture completed. The backend performs no
  admission control and inspects no drain state; per-extension seal details remain in the
  owning suites (`AGT-ACC-10`, `DMN-ACC-11`, `CFG-ACC-15`). Mock payloads model the
  selected self-contained shapes: enabled loaded CLI history with capture-time and
  canonical post-capture fingerprints, JSONL live-session data with lease-held per-file
  fingerprints, and full metrics state; the backend never resolves a path/watermark or
  writes external state.
- **`CSP-ACC-12`**: Unix-only permission tests verify newly created namespace/generation
  directories are owner-only (`0o700`) and files are owner-only (`0o600`); non-Unix builds
  rely on platform default ACLs.
- **`CSP-ACC-13`**: Composition tests verify that an omitted root checkpoint participation
  fails `EngineBuilder::build()` with `CoreError::Config`, that `CheckpointSupport`
  registers the backend only in `post_init` after successful validation and before restore,
  and that a missing `dyn CheckpointBackend` fails `Engine::init` with the
  `CoreError::ServiceMissing` variant (without asserting a hardcoded payload string). An
  isolated test `Engine` works only after explicitly registering the core-owned
  `InMemoryCheckpointBackend`, and `EngineBuilder` never auto-installs a backend. They also
  verify the root-publisher discipline: a publisher encapsulated in a registered
  `Extension` that declares the existing `after(consumer)` ordering has every admitted
  publication drained before capture; a composition whose root wiring owns a publisher
  stops and joins it before `request_shutdown()`, and every publication it made is visible
  before capture. The root participant has no `quiesce` hook, so capture cannot drain
  root-owned producers retroactively.
- **`CSP-ACC-14`**: Downstream-contract boundary acceptance verifies the selected external
  state policies are represented without backend interpretation: enabled/loaded CLI
  history accepts exactly the capture-time baseline or the exact canonical post-capture
  bytes and rejects all other drift (`CLI-ACC-12`); JSONL captures only process-local live
  sessions with leases held through capture; restore validation is point-in-time at
  participant preflight, acquiring leases ascending, verifying metadata/history and
  fingerprints, failing closed only on missing/corrupt/unverified drift in data observed then, and
  releasing every held lease before `prepare_restore` returns; `apply_restore` retains no
  lease and modifies no external JSONL. Later appends, deletes, or delete/recreates by
  cooperating processes before overall restore completes, including during other
  participants' prepare/apply, are accepted and not revalidated; newer JSONL is never
  overwritten (`STR-ACC-13`, `STR-ACC-14`);
  before publication,
  `session_store` compares each active session's full `SessionMeta` from the existing
  controller with authoritative stored metadata under retained leases (external JSONL) or
  the stable store state (Memory), and the `agent_runtime` internal fallback only if it
  actually owns an independent metadata copy—no duplicate is implied or required solely
  for this check—aborting the generation and retaining the prior one on a missing session
  or any mismatch (`STR-API-06`, `AGT-API-08`); same-valued reincarnations are
  indistinguishable to this check and require no incarnation token or new shared API;
  full metrics, including `TurnUsage`, are restored (`OBS-ACC-09`). These semantic
  assertions live in the owning suites; this component's tests prove it passes the opaque
  payloads through byte-exact, never inspects or classifies payload bytes or
  `SessionMeta`, and writes no external state. Those byte-exact payloads embed
  secret-shaped user-authored messages and enabled CLI history entries, which MUST
  round-trip unchanged, while the application-managed credential/config/environment
  sentinel is never supplied by a participant and is absent from the committed generation;
  the backend makes no claim to distinguish the two by inspecting bytes. The
  session-metadata ABA comparison stays participant-owned.
- **`CSP-ACC-15`**: Lock-aware cancellation and shutdown tests use deterministic gates
  inside synchronous `CheckpointFs` blocking transactions. With a stage blocked, cancel
  its future; before starting `release_lock`, a second `stage` must still be rejected
  because the slot remains busy (after admission closes it would be rejected as closed
  instead). Then start `release_lock`; a separate process/backend must fail to acquire the
  same namespace until the gate opens and the worker exits. The worker cleans staging while
  still holding the lock, publishes no generation, and only then releases the slot; after
  `release_lock` returns, a fresh process/backend immediately reacquires the lock. The
  suite also covers: cancel-and-resume release without early unlock; simultaneous release
  callers with exactly one unlock and no early success; a started commit gated at rename,
  where release waits and the commit publishes before unlock; post-seal `abort` returning
  `Ok(())` with zero `CheckpointFs` calls and safely releasing its handle/slot; and a
  dropped staging handle spawning no untracked I/O.
- **`CSP-ACC-16`**: Config-value lifecycle acceptance verifies the statically declared
  `ExpandHome` conversion for `checkpoint.directory` (`CTR-API-05`, `CTR-INV-09`) using an
  injected immutable context and home seam, never the real home directory (`CTR-INV-07`).
  `~` and `~/...` resolve under the injected home (and `~\...` on Windows); an absolute
  path needs no home lookup. `~user`, relative, `..`, and empty values yield a value-free
  `ConfigValueError` during typed resolution and a validator `ShortCircuit`; startup and
  reload return `CoreError::ConfigReloadRejected`. With home unavailable, a `~`-bearing
  desired directory, including a restart-required pending change, rejects before commit,
  leaves the active snapshot and pending set unchanged, and publishes only
  `config.reload.failed` on reload; startup creates no directory or lock. Validation
  performs no `CheckpointFs` operation; only successful startup validation and registry
  freeze permit `post_init` to create the namespace and acquire the lock. The comparator
  stays raw and I/O-free, never expands `~`, consults home, or observes typed resolution;
  a raw representation-only change still applies with no pending path. Resolution errors
  and logs never contain directory/home values or other configuration/environment contents
  (`CSP-INV-06`).
- **`CSP-ACC-17`**: Lifecycle fault-injection verifies that invalid startup configuration
  creates no checkpoint directory, opens no lock, and registers no backend service. If
  `post_init` opens the backend but cannot register the service, it awaits lock release
  before failing; if a later `post_init` or restore fails, Core's reverse startup rollback
  reaches `shutdown`, which awaits release before `Engine::init` returns. The registered
  backend is visible to Core before its backend check/restore, with both discovery and explicit
  registration selecting the composition-supplied namespace.
- **`CSP-ACC-18`**: Owner-fact tests verify the `"checkpoint"` declaration and statically selected producers are explicitly registered in the composition-scoped registry, preserve `CSP-ACC-01..02` defaults and exact absence/null/partial/unknown policies, and read only each exact candidate, immutable context, and declared typed inputs; CQC supplies no default or merged normalization. Validation finalizes bindings before evaluation, uses separate fresh evaluations for desired and raw-different effective candidates, and retains owner rejection behavior. Presentation invokes only the registered canonical callback for the requested effective or already-pinned view; it projects only owner-approved safe typed values with complete known evidence, withholds unknown/executable/unproven rows, and never emits raw snapshots/documents or resolves or validates configuration.

## Core Interface Contract (`CORE-API-09`/`CORE-API-10`)

`core/spec.md` is normative and authoritative for these types and signatures. This section
records the interface this component implements; any discrepancy is resolved in favor of
`core/spec.md`.

```rust
// CORE-API-09 shape.
pub const CHECKPOINT_FORMAT_VERSION: u32 = 1;
pub const ROOT_PARTICIPANT_ID: &str = "__root__";

/// Opaque snapshot owned by one participant. The owner excludes application-managed
/// credentials and raw configuration/environment values while preserving user-authored
/// content verbatim (`CTR-INV-06`, `CTR-INV-08`). `Debug` prints only `participant_id`,
/// `schema_version`, and `payload.len()`.
#[derive(Clone, PartialEq, Eq)]
pub struct ParticipantSnapshot {
    pub participant_id: String,
    pub schema_version: u32,
    pub payload: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckpointData {
    pub format_version: u32, // always CHECKPOINT_FORMAT_VERSION
    pub generation: u64,     // 0 while staging; >= 1 when loaded from a committed generation
    pub participants: Vec<ParticipantSnapshot>, // sorted, unique participant IDs
}

pub type PreparedRestore = Box<dyn std::any::Any + Send>;

#[async_trait::async_trait]
pub trait CheckpointParticipant: Send + Sync {
    fn schema_version(&self) -> u32;
    /// Captures a consistent snapshot after all quiesce phases succeeded: excludes
    /// application-managed credentials and raw configuration/environment values while
    /// preserving user-authored content verbatim (`CTR-INV-06`, `CTR-INV-08`). Runs under the
    /// preparation deadline, MUST NOT mutate durable external state, and MUST be cancel-safe
    /// (core may drop the future at the deadline).
    async fn capture(&self, scope: &Scope) -> CoreResult<Vec<u8>>;
    async fn prepare_restore(
        &self,
        scope: &Scope,
        schema_version: u32,
        payload: &[u8],
    ) -> CoreResult<PreparedRestore>;
    async fn apply_restore(
        &self,
        scope: &Scope,
        prepared: PreparedRestore,
    ) -> CoreResult<()>;
}

#[derive(Clone)]
pub enum CheckpointParticipation {
    Stateless,
    Participant(std::sync::Arc<dyn CheckpointParticipant>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuiescePhase {
    StopIngress,
    DrainProducers,
    DrainObservers,
}

#[async_trait::async_trait]
pub trait Extension {
    /// REQUIRED: no default implementation. Sampled once by `EngineBuilder::build()` and
    /// fixed for the engine lifetime.
    fn checkpoint_participation(&self) -> CheckpointParticipation;
    async fn quiesce(&self, scope: &Scope, phase: QuiescePhase) -> CoreResult<()> {
        let _ = (scope, phase);
        Ok(())
    }
}

impl EngineBuilder {
    pub fn with_root_checkpoint_participation(
        self,
        participation: CheckpointParticipation,
    ) -> Self;
    pub fn with_checkpoint_preparation_timeout(self, timeout: std::time::Duration) -> Self;
}
```

```rust
// CORE-API-10 shape.
#[async_trait::async_trait]
pub trait CheckpointStaging: Send + Sync {
    /// One final optional-deadline check, then one non-cancellable atomic publication that
    /// returns the new generation ID (`>= 1`).
    async fn commit(self: Box<Self>) -> CoreResult<u64>;
    /// Best-effort discard; publishes nothing.
    async fn abort(self: Box<Self>) -> CoreResult<()>;
}

#[async_trait::async_trait]
pub trait CheckpointBackend: Send + Sync {
    /// `None` only for a completely empty namespace; fully validates the newest generation
    /// and never falls back.
    async fn load_latest(&self) -> CoreResult<Option<CheckpointData>>;

    /// `None` deadline = unbounded preparation (custom/test only). `Some` is one absolute
    /// deadline sampled before StopIngress; checked before returning and once more at the
    /// start of `commit` before any publication. Dropping the future MUST NOT publish
    /// anything.
    async fn stage(
        &self,
        data: CheckpointData,
        expected_participants: &[String],
        deadline: Option<tokio::time::Instant>,
    ) -> CoreResult<Box<dyn CheckpointStaging>>;
}

/// Test-only, core-owned, never auto-installed.
pub struct InMemoryCheckpointBackend { /* ... */ }
impl InMemoryCheckpointBackend {
    pub fn new() -> Self;
    pub fn latest_generation(&self) -> Option<u64>;
}
```

Semantics this component relies on:

- `Extension::checkpoint_participation()` is required; there is no `Undeclared` default.
  `Stateless` extensions capture nothing. A `Participant`'s `capture` returns opaque bytes
  only; core constructs each `ParticipantSnapshot` with
  `participant_id = Extension::name()` (or `ROOT_PARTICIPANT_ID` for the root) and
  `schema_version = participant.schema_version()`. There is no payload-supplied
  participant ID or version and no capture-time mismatch check.
- `ParticipantSnapshot::payload` is opaque and participant-owned. The owning participant
  excludes application-managed credentials, raw configuration, and environment material
  while preserving user-authored content verbatim, even where a user pasted a secret
  (`CTR-INV-06`, `CTR-INV-08`). Core and this component never inspect payload bytes and
  do not claim to classify unknown secrets in user content.
- `prepare_restore` receives the stored `schema_version`; the participant decides
  compatibility or explicit migration and returns an error if it cannot accept it. A
  stored schema mismatch is never inferred by this component or by a payload field.
- Participant IDs are path-safe `[A-Za-z0-9._-]+`; `.`/`..` are rejected. `__root__` is
  reserved: extension names MUST NOT use it, and the root participant uses the same
  `CheckpointParticipant` trait declared through
  `with_root_checkpoint_participation`. There is no separate root-participant trait.
- The core compares the checkpoint participant set with the current declarations before
  staging and before restore. Missing, extra, duplicate, or incompatible-schema
  participants fail restore closed. `prepare_restore` is side-effect-free against live
  state and external stores; `apply_restore` runs only after every participant's
  `prepare_restore` succeeds. Restore is all-or-nothing, uses current config, and runs
  after `post_init` and before `Initialized`/`run`.
- Restore ordering explicitly places `session_store` before `agent_runtime`; `init` order
  alone is insufficient. External-store verification and deadlines belong to each
  participant's `prepare_restore`/`apply_restore` implementation; the core imposes no
  restore deadline.
- The graceful checkpoint phase is external-first. `StopIngress` closes external ingress
  only; trusted internal calls stay admitted through the global `DrainProducers` pass while
  admitted producers drain; each component seals final internal admission at the start of
  its `DrainObservers` callback; observers drain to empty; only then does core capture
  participants, stage, and commit under the dedicated preparation deadline. Capture never
  starts while admitted work remains, and the backend stages only after capture. A fatal
  `run()` error or panic during preparation aborts staging without commit. After commit,
  core cancels work and drains `run()` tasks under the separate ordinary shutdown timeout.
- The preparation deadline comes from `with_checkpoint_preparation_timeout` (30,000 ms in
  all three presets), is sampled once before StopIngress, and is passed as
  `Some(absolute deadline)` through staging and the start of `commit`. `None` is only for
  custom/test compositions. `with_shutdown_timeout` remains the separate 5,000 ms ordinary
  run-task drain bound and is never the checkpoint deadline.
- A missing backend fails `Engine::init` with `CoreError::ServiceMissing`; its payload is
  `type_name`-derived and implementation-defined, so tests match the variant only. The
  core-owned `InMemoryCheckpointBackend` is explicit test registration only;
  `EngineBuilder` never auto-installs it.
- Errors: `CoreError::Checkpoint(String)` (value-free) for lock contention, corruption,
  participant-set/schema mismatch, busy staging, and generation exhaustion; `Config` for
  configuration shape/validation and an omitted root participation at
  `EngineBuilder::build()`; `Io` for raw I/O; `ServiceMissing` for the missing backend
  service. Unknown/higher checkpoint formats and all corruption fail closed with no
  fallback or repair.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `CSP-DEC-01` | Single shared storage component implementing a core-owned generic backend, with extension-specific state captured by owners | Put checkpoint I/O in `rcode-core`; make every extension write its own files | Keeps `CORE-EXC-02` intact, gives one atomic generation/commit implementation, and preserves extension ownership of state schemas. |
| `CSP-DEC-02` | Discoverable extension with an explicit composition-supplied namespace, or direct registration with discovery excluded | Read the namespace from TOML; derive it from the executable name; auto-register a default namespace | Prevents accidental cross-preset namespace sharing, avoids a new user-overridable namespace setting, and makes the mandatory backend explicit. |
| `CSP-DEC-03` | Stable persistent `<namespace root>/lock` file plus `std::fs::File::try_lock` held for the backend lifetime; orderly release through awaited `release_lock` after tracked filesystem/commit/abort workers exit, or OS release on process exit; the lock path is never unlinked, renamed, truncated, recreated, or reopened | Heartbeat/mtime/PID stale detection; `create_new` lockfile takeover; third-party lock crates; early unlock on a cancelled future | The OS releases locks on process exit, eliminating stale-lock windows and extra dependencies; `flock`/`LockFileEx` are available in std at Rust 1.99; guards prevent a lock or slot gap. |
| `CSP-DEC-04` | `fixed20` 20-digit zero-padded numeric generation directories, IDs `1..=u64::MAX`, and highest-numbered selection; no `latest` pointer | `latest` symlink; pointer file written after the generation; timestamp-only names; accepting 16/17-digit names | Directory rename is the single atomic commit point and works without symlink privileges; a pointer cannot disagree with the actual committed set; fixed-width names make lexical and numeric order identical. |
| `CSP-DEC-05` | `checkpoint.directory` restart-required; `retention` hot for the next commit | Both restart-required; applying retention immediately on reload | Matches the user-selected restart boundary and avoids surprise deletion during a live process. |
| `CSP-DEC-06` | Payload opacity by provenance: participants exclude application-managed credentials/config/environment and carry user-authored content verbatim; the manifest/logs/errors stay value-free | Scan or semantically classify arbitrary payloads for secrets and redact user content; store a raw config/environment snapshot for restore | The component cannot prove semantic secrecy of opaque bytes. Exclusion is enforceable at the participant boundary that knows which values are application-managed, while arbitrary user-authored text (including a pasted secret) is preserved faithfully; the component guarantees only that its own metadata is value-free. |
| `CSP-DEC-07` | One atomic rename as the commit point; post-rename maintenance failures are warnings, not rollbacks | Multi-file transaction with rollback; report failure after a successful rename | Rename is the only portable single-step publication; reporting failure after publication would tempt callers to retry or assume the old generation is authoritative. |
| `CSP-DEC-08` | Fail-closed newest-generation restore with no fallback and no repair | Skip corrupt newest and use older; auto-repair/truncate; treat unknown entries as empty | Matches the user-selected automatic-restore safety rule and prevents silent rollback to older application state. |
| `CSP-DEC-09` | Injectable filesystem, home, and clock seams with deterministic fault injection | Real home/current directory, arbitrary sleeps, environment mutation, platform-only tests | Satisfies `CTR-INV-07` and makes every commit/deadline/restore failure path testable in parallel without OS-global races. |
| `CSP-DEC-10` | Dedicated `with_checkpoint_preparation_timeout` builder API (30,000 ms in all three presets) separate from `with_shutdown_timeout` (5,000 ms ordinary run-task drain) | Reuse the shutdown timeout for preparation; derive preparation from the remaining shutdown budget | Keeps ordinary run-task drain semantics intact, gives checkpoint preparation one explicit window shared by all presets, and avoids coupling two independent failure modes. |
| `CSP-DEC-11` | Pure, non-capturing, schema/default-normalized comparator for `checkpoint.directory` declared through `declare_restart_required_with_comparator` with stable ID `"checkpoint_support.directory"`; absent means the default template and no filesystem/home/symlink access | Raw JSON comparison; filesystem canonicalization; home expansion inside the comparator | Implements the user-selected restart-required comparison semantics consistently and keeps validation/comparison deterministic and side-effect-free. |
| `CSP-DEC-12` | Self-contained participant payloads: JSONL captures only process-local live sessions with leases held through capture, full metadata/history (user-authored content verbatim, including secret-shaped text), and per-file fingerprints; JSONL restore validation is point-in-time at participant preflight, with drift observed there failing closed, later changes accepted and not revalidated, and newer JSONL never overwritten; CLI captures only enabled, successfully loaded input history (entries verbatim) and accepts exactly the capture-time baseline or the same CLI's canonical post-capture bytes on same-path restore, with any other CLI drift failing closed; metrics are preserved in full; newer external data is never overwritten | Reference-only/watermark payloads; resolving external paths during restore; overwriting newer JSONL; scanning or redacting user-authored payload text; capturing `history_file = None`/disabled input or rendered output/transcript history | Keeps every restorable state self-contained while preserving the owning component's exact external-state verification and no-migration rules; application-managed credentials stay out by provenance, while user-authored content is preserved faithfully. |
| `CSP-DEC-13` | Production `Engine`s must register a real backend explicitly; isolated tests explicitly register the core-owned in-memory backend; `EngineBuilder` never auto-installs one | Auto-install an in-memory default; weaken the backend check under `cfg(test)`; make `rcode-core` depend on this crate | Preserves "missing backend is a startup error" in production and tests, keeps `rcode-core` I/O-free, and gives tests a pure-RAM backend without a filesystem dependency. |
| `CSP-DEC-14` | Statically opt `checkpoint.directory` into the core-owned `Path` config type with `ExpandHome` and resolve it through the immutable injected context during desired/effective validation before commit; a missing home rejects the candidate instead of accepting it as restart-pending | Ad-hoc `~` parsing in this crate; automatic type detection or loader normalization; expanding only at backend open; silently treating an unresolvable path as pending | Uses one shared pure resolution lifecycle (`CTR-API-05`, `CTR-INV-09`), rejects environment-dependent configuration before it can commit, and keeps the raw snapshot/comparator unchanged and I/O-free (`CSP-DEC-11`). |
| `CSP-DEC-15` | Register checkpoint's owner-local typed configuration and safe presentation during `init`, then activate/open the directory-backed backend, acquire its stable namespace lock, and register the Core service in `post_init` after validation/freeze | Opening the lock or publishing the backend during `init`; loader-owned schema or implicit discovery | Ensures config-dependent I/O follows validated current effective configuration while preserving explicit namespace selection, the stable lock lifetime, and availability before restore (`CQC-API-01..02`, `CORE-API-02`). |
