# Cross-Cutting Contracts Specification

- **Status**: `Approved`
- **Tier**: `Contracts`
- **ID Prefix**: `CTR`

All cross-cutting contracts below MUST conform to `core.spec.md` (`DIR-INV-01..05`, `DIR-EXC-01..04`) and `architecture.spec.md` (`ARCH-INV-01..05`).

## Error Model

### `CTR-ERR-01`: `CoreError` and `CoreResult<T>`

`rcode-core` defines the canonical structured error enum using `thiserror` and result alias shared across `rcode-protocol`, all extensions, and presets:

```rust
// Spec: CTR-ERR-01
pub type CoreResult<T> = Result<T, CoreError>;

#[derive(Debug, thiserror::Error)]
pub enum CoreError {
    #[error("extension not found: {0}")]
    ExtensionNotFound(String),

    #[error("duplicate extension name: {0}")]
    DuplicateExtension(String),

    #[error("extension dependency cycle detected: {0:?}")]
    DependencyCycle(Vec<String>),

    #[error("extension '{extension}' requires missing dependency '{dependency}'")]
    MissingDependency { extension: String, dependency: String },

    #[error("invalid engine lifecycle state: expected {expected}, actual {actual}")]
    InvalidLifecycleState { expected: &'static str, actual: &'static str },

    #[error("service already registered: {0}")]
    DuplicateService(&'static str),

    #[error("required service not registered: {0}")]
    ServiceMissing(&'static str),

    #[error("hook '{hook}' execution failed: {source}")]
    HookExecutionFailed {
        hook: String,
        #[source]
        source: Box<dyn std::error::Error + Send + Sync>,
    },

    #[error("hook payload type mismatch for '{hook}': expected {expected}")]
    HookTypeMismatch { hook: String, expected: &'static str },

    #[error("event publish failed on topic '{topic}': {reason}")]
    EventPublishFailed { topic: String, reason: String },

    #[error("event topic type mismatch for '{topic}': expected {expected}")]
    EventTypeMismatch { topic: String, expected: &'static str },

    #[error("state key not found: {0}")]
    StateKeyMissing(String),

    #[error("state type mismatch for key '{key}': expected {expected}")]
    StateTypeMismatch { key: String, expected: &'static str },

    #[error("configuration error: {0}")]
    Config(String),

    #[error("configuration reload rejected: {reason}")]
    ConfigReloadRejected { reason: String },

    #[error("config store startup is not frozen; hot reload is not ready")]
    ConfigStoreNotReady,

    #[error("config store startup is closed: {operation} is startup-only")]
    ConfigStoreStartupClosed { operation: &'static str },

    #[error("config store is terminal after observer '{observer_id}' panicked while committing configuration version {version}")]
    ConfigObserverPanicked { observer_id: &'static str, version: u64 },

    #[error("checkpoint error: {0}")]
    Checkpoint(String),

    #[error("resource limit exceeded: {resource} (limit: {limit})")]
    LimitExceeded { resource: String, limit: usize },

    #[error("operation timed out after {timeout_ms}ms: {operation}")]
    Timeout { operation: String, timeout_ms: u64 },

    #[error("operation cancelled")]
    Cancelled,

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("extension '{extension}' error: {message}")]
    External { extension: String, message: String },
}
```

`ConfigStoreNotReady` denotes a reload attempted before the startup registry freeze; `ConfigStoreStartupClosed` denotes a startup-only operation (restart-path declaration, including comparator registration, observer registration, or `replace_initial`) attempted after freeze. Empty or conflicting comparator IDs are rejected with `Config`; comparator runtime failures and candidate validation failures use `ConfigReloadRejected`. `ConfigObserverPanicked` is the committed-version-specific terminal error (`CORE-INV-08`): it names only the stable observer ID whose callback panicked and the effective version that committed before the panic, never the panic payload/message or any raw configuration value. The panicking `propose_reload` returns it after the committed snapshot is visible and the normal value-free events are published, and every later `propose_reload`/`ConfigStore::admit` reuses the same latched ID/version until process restart; the `Engine` surfaces it even if the triggering caller caught or discarded it. `Checkpoint` is the value-free checkpoint orchestration/backend error (unknown format, participant-set or schema mismatch, namespace lock contention, corrupt or busy generation store, generation exhaustion, failed publication); it carries only value-free identifiers and reasons and never payload bytes, raw configuration, or credentials. A missing backend is `ServiceMissing`, preparation expiry is `Timeout { operation: "checkpoint preparation" }`, and a backend I/O failure MAY surface as `Io`.

## Shared State, Services, & Scope Keys

### `CTR-API-01`: Typed `StateKey<T>` & `Services` Contract

Cross-extension data is strictly separated into two mechanisms to prevent mutual interference (`DIR-INV-02`):

1. **`Services` (Type-keyed Read-Only Capabilities)**: Long-lived thread-safe service handles (`Arc<T>` where `T: ?Sized + Send + Sync + 'static`, supporting both concrete types and `dyn Trait` objects via `TypeId::of::<Arc<T>>()`) registered once during `init` on the root `Scope` (or explicitly shadowed on a child `Scope` when narrowing capabilities). Lookups are compile-time typed.
2. **`StateKey<T>` (Typed Scoped Dynamic State)**: Mutable per-`Scope` dynamic state accessed via `const`-constructible typed keys:

```rust
// Spec: CTR-API-01
pub struct StateKey<T: Send + Sync + 'static> {
    name: &'static str,
    _marker: std::marker::PhantomData<fn() -> T>,
}

impl<T: Send + Sync + 'static> StateKey<T> {
    pub const fn new(name: &'static str) -> Self;
    pub const fn name(&self) -> &'static str;
}
```

Extensions MUST NOT store or read untyped raw keys outside `StateKey<T>`. Mutations to shared dynamic collections MUST use atomic closure updates (`Scope::update_local`) rather than read-clone-write races. Each registered key has a single designated writer owner (`Single-Writer` invariant) unless explicitly marked concurrent; other extensions read it or propose changes through hooks.

### `CTR-API-02`: Registered Shared `Services`

| Service Type | Scope Level | Owner (Registrar) | Consumers | Notes |
| :--- | :--- | :--- | :--- | :--- |
| `ToolRegistry` | Root (shadowable on child Scope for narrowing) | `rcode-tool-runtime` (lazy-init safe via `PROTO-API-04`) | `rcode-agent-runtime`, `rcode-tool-runtime`, `user_extensions/*` | Thread-safe tool registration & schema lookup |
| `ToolExecutor` (`dyn ToolExecutor`) | Root | `rcode-tool-runtime` (`PROTO-API-04`) | `rcode-agent-runtime`, `user_extensions/*` | Executes validated tool batches directly under the caller's `&Scope` (preserving narrowed `WorkspacePolicy`, `AgentContextState`, turn `CancellationToken`, and subagent ancestry) |
| `ProviderRegistry` | Root | `rcode-llm-providers` (lazy-init safe via `PROTO-API-05`) | `rcode-agent-runtime`, `rcode-llm-providers`, `user_extensions/*` | Thread-safe LLM provider registration, lookup, and hot upsert/removal |
| `SessionStore` (`dyn SessionStore`) | Root | `rcode-session-store` (optional; `agent_runtime` falls back to in-memory if absent) | `rcode-agent-runtime`, frontends, `user_extensions/*` | Shared multiwriter session persistence. Per-session message reads/writes/forks, supported turn-journal operations (`PROTO-API-06`), and `create_session`/`load_session`/`delete_session` run under the exclusive per-session `SessionLease` (spanning cooperating processes when the backend is shared); a turn's lease is obtained from `SessionStore::lease_session` and propagated explicitly through the turn and its subagents, while `load_session` is a standalone same-session read that acquires its lease internally (waiting cancellation-safely) and releases it before returning; `list_sessions` is the only passive lease-free metadata read (stored sessions, not liveness) |
| `SubagentSpawner` (`dyn SubagentSpawner`) | Root | `rcode-agent-runtime` | `rcode-tool-runtime`, `user_extensions/*` | Allows tools or custom extensions to start or explicitly resume a directly owned child in the same session without depending on `rcode-agent-runtime` (`PROTO-API-06`) |
| `SessionController` (`dyn SessionController`) | Root | `rcode-agent-runtime` | Frontends (`frontend_cli`, `frontend_daemon`), `rcode-session-store` (`STR-API-06`), `user_extensions/*` | Process-local live session lifecycle: creates live sessions, with the companion `create_session_with_receipt` returning the actual bus-local `session.created` publication ID (`None` when unattested; never fabricated) so frontends can attribute their creator notification by event ID rather than `SessionId` matching; `list_active_sessions` reports only this process's live handles (distinct from the passive shared `SessionStore::list_sessions`), `attach_session` is a cancellation-safe standalone admission that reads committed metadata through the leased `SessionStore::load_session` and admits an already-stored shared session without re-creating it or emitting `session.created`, closes live handles, and cancels single active turns without coupling frontends to `rcode-agent-runtime` |
| `MetricsReader` (`dyn MetricsReader`) | Root | `rcode-observability` (`PROTO-API-07`) | Frontends, `user_extensions/*` | Read-only live global & per-session `AgentMetrics` snapshot queries without depending on `rcode-observability` |
| `StatusBarRegistry` | Root | First provider registrar via `Scope::get_or_init_service` (`PROTO-API-09`; providers from `agent_runtime`, `config_loader`, and user extensions) | Frontends, `user_extensions/*` | Thread-safe synchronous zero-I/O registry of status item providers |
| `ConfigReloader` (`dyn ConfigReloader`) | Root | `rcode-config-loader` (defined in `rcode-core` `CORE-API-07`) | Frontends, `user_extensions/*` | Triggers programmatic hot config reload from disk/env without depending on `rcode-config-loader`; returns the core `ConfigReloadOutcome` (status/version/full pending paths) and the same readiness/rejection errors as `ConfigStore::propose_reload`; a terminal config store makes `reload_now` fail with `ConfigObserverPanicked`, whose latch the Engine surfaces even if the caller discards it |
| `PresetDefaults` | Root | `rcode-config-loader` (type owner); preset entrypoint (registrar before `Engine::init`) | `rcode-config-loader` only | Optional preset-defaults layer below TOML, carrying a `ConfigDocument`; registered as `Arc<PresetDefaults>` through existing root `Services` before `Engine::init`, read once by the loader and retained for reload merges, unread/inert when `rcode-config-loader` is absent, and adding no core `EngineBuilder`/`ConfigStore` API |
| `CheckpointBackend` (`dyn CheckpointBackend`) | Root (singular; not shadowable for checkpointing) | Composition: `rcode-checkpoint-support`'s file backend in production, or `rcode-core`'s `InMemoryCheckpointBackend` in isolated tests; a custom composition MAY supply its own (`CORE-API-10`) | `rcode-core` (`Engine::init` restore; `Engine::run` graceful checkpoint) | Mandatory for every `Engine`: a missing service after `post_init` is `CoreError::ServiceMissing` and a startup error, never a silent disable; a second registration is `DuplicateService`. Backend owns all durable generation I/O, fail-closed newest-generation validation, staging, and the single non-cancellable atomic commit; core never auto-installs a backend. Payloads are opaque participant-redacted `ParticipantSnapshot` bytes (`CTR-INV-06`, `CTR-INV-08`): no raw configuration documents, environment values, or application-managed credentials, while user-authored content is preserved verbatim and may contain a user-pasted secret. |


Child-only context forks are part of the lease-bound store contract (`PROTO-API-06`), without changing ordinary `fork_messages`, which remains exact including all message metadata. The child-only operation validates source/resulting history before any target write; it may omit only a trailing assistant whose full ordered call-ID list exactly matches the current active batch. A legacy default validates the full history and delegates to the exact ordinary fork when no batch is active; active-batch exclusion is explicitly unsupported by that default and performs no target write. The `agent_runtime` in-memory fallback conforms to both paths and never silently downgrades an active-batch fork.

### `CTR-API-03`: Registered Scoped `StateKey<T>` Constants

All core domain `StateKey<T>` constants are defined in `rcode-protocol` (`PROTO-API-02`). Independent features (official or user) MAY define additional namespaced `StateKey<T>` constants in their own thin `*-contract` crate (`CTR-API-04`) without modifying `contracts.spec.md` or `protocol/`.

| Key Name | Value Type | Scope Level | Single Writer | Readers | Notes |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `session.meta` | `SessionMeta` | Session Scope | `rcode-agent-runtime` | Frontends, `session_store`, `observability`, user extensions | Session ID, title, creation time, status, custom tags |
| `agent.context` | `AgentContextState` | AgentContext Scope | `rcode-agent-runtime` | `tool_runtime`, `observability`, user extensions | Agent ID, parent Agent ID, depth, context mode, narrowed tool allowlist |
| `turn.state` | `TurnState` | Turn Scope | `rcode-agent-runtime` | Frontends, `tool_runtime`, `observability`, user extensions | Turn ID, iteration counter, active model/provider, start timestamp |
| `workspace.policy` | `WorkspacePolicy` | Root / Session / AgentContext (inherited) | `rcode-tool-runtime` / `rcode-agent-runtime` | `tool_runtime`, user extensions | Effective `workspace_root`, command allowlist, timeout & output caps; child scopes may only narrow |
| `shared.artifacts` | `Arc<ArtifactStore>` | Session Scope (inherited by subagents) | Concurrent append-only (`ArtifactStore`) | `agent_runtime`, `tool_runtime`, subagents, user extensions | Explicit collaborative artifact store for `ContextMode::SharedWorkspace` subagents |
| `agent.mailbox` | `Arc<AgentMailbox>` | AgentContext Scope | Concurrent bounded queue (`AgentMailbox`) | `agent_runtime`, `tool_runtime`, user extensions | Bounded per-agent inbox fed by `agent.mailbox.message` events for cross-agent coordination |

The live tool-batch provenance used for a child-only fork remains private typed turn-local runtime state; it adds no shared `StateKey<T>` or new cross-extension state entry.

### `CTR-API-04`: Decentralized Feature Contract Crates (`*-contract`) & Namespace Ownership

To uphold `DIR-INV-04` and `ARCH-DEC-09` without sacrificing SSOT or type safety:

- `contracts.spec.md` and `rcode-protocol` own **only** the frozen core agent contracts listed in `CTR-API-02..03`, `CTR-EVT-02`, and `CTR-HOOK-02`.
- Any newly added feature domain (official extension or `user_extensions/*` crate) that needs to expose its own `StateKey<T>`, `HookKey<P>`, `EventTopic<T>`, `Services` trait, or restart-required `ConfigPath` declarations (with their stable comparator IDs and pure comparators) MAY publish a thin, zero-I/O `<feature>-contract` crate (no `Extension` implementation, no runtime I/O, depending only on `rcode-core` and optionally `rcode-protocol`).
- Feature contract keys, topics, and hooks MUST use a unique `<feature_namespace>.<name>` prefix (matching the feature's canonical namespace, never colliding with core prefixes `config.*`, `signal.*`, `session.*`, `agent.*`, `llm.*`, `tool.*`, `frontend.*`). Restart-required `ConfigPath` declarations and their comparator IDs MUST be owned by the declaring feature and stay within its own config section(s), never another feature's; comparator IDs MUST be stable and non-empty, and the built-in exact comparator ID is `core.exact`.
- Sibling implementation extensions and user hooks MAY depend on a `<feature>-contract` crate to interoperate with zero edits to `core/`, `protocol/`, `contracts.spec.md`, or unrelated extensions (`ARCH-INV-02`, `ARCH-INV-04`).

### `CTR-API-05`: Domain-Free Configuration Value Resolution

`rcode-core` owns one synchronous, pure, domain-free configuration value contract used by every config owner. The common lifecycle is raw JSON → owner-selected typed value → owner validation → runtime use; raw storage never changes. It converts raw JSON values into typed values under an owner-static policy without making `config_loader` schema-aware, adding a global loader registry, or inspecting raw documents automatically.

- **Injected immutable context**: Resolution receives a caller-constructed `ConfigResolutionContext` that is immutable and stable for the owning composition's resolution/validation lifetime and is the sole source of ambient facts (notably a home directory). The context may carry a non-UTF-8-safe home representation; resolution must not require lossy UTF-8 round-tripping. Core performs no environment, filesystem, OS, network, or shell lookup; a missing required fact (for example no home for `ExpandHome`) is a value-free error, never an implicit fallback.
- **Owner-static opt-in**: Each configuration field owner statically declares that a field uses a built-in or custom resolver and its policy. There is no automatic type detection from raw JSON shape, no global resolver/schema registry, and no raw-document normalization. `config_loader` continues to merge and propose raw `ConfigDocument`s and never interprets typed field values, caches them, or writes them back. Request DTOs, builders, defaults, and direct runtime inputs are outside this contract and stay owner-validated.
- **Built-in resolvers**: The built-in `Path`, `Duration`, and `ByteSize` configuration types are realized by `PathResolver`, `DurationResolver`, and `ByteSizeResolver`; typed outputs use the owner's declared native representation or unit.
  - `PathResolver` with the explicit `ExpandHome` policy expands a leading `~` / `~/...` (and native Windows `~\\...`) using the injected context and produces the owner's native path representation. `~user`, relative, `..`, empty, separator, security, restart, and I/O timing policies remain owner-specific; provider URLs and credential/environment names are not path fields. Every explicit owner-declared path field that can reference a user home opts into `ExpandHome` — including checkpoint directory, explicit session data directory, observability log file, CLI history file, tool workspace root, daemon Unix socket, and config-loader config path — while default path construction and home joins remain owner layout/selector logic and each owner retains its existing relative/`..`/empty/security/restart/I/O rules.
  - `DurationResolver` accepts the existing nonnegative JSON integer in the field's existing native unit, or a strict case-sensitive ASCII string of a decimal integer plus exactly one `ms|s|m|h|d` unit. Whitespace, signs, floats, exponents, compound expressions, bare numeric strings, and implicit rounding are invalid; conversion uses checked arithmetic, is exact to the owner's native unit, and rejects a value not exactly representable there. Field defaults, zero, bounds, required sections, and reload policy remain owner-owned.
  - `ByteSizeResolver` accepts the existing nonnegative JSON integer in the field's existing native unit, or a strict case-sensitive ASCII string of a decimal integer plus exactly one `B|KB|MB|GB|TB|KiB|MiB|GiB|TiB` unit, where `KB`/`MB`/`GB`/`TB` are powers of 1000 and `KiB`/`MiB`/`GiB`/`TiB` are powers of 1024. Whitespace, signs, floats, exponents, compound expressions, bare numeric strings, and rounding are invalid; conversion uses checked arithmetic, is exact to the owner's native unit, and rejects a value not exactly representable there. Field defaults, zero, bounds, required sections, and reload policy remain owner-owned.
  - The numeric syntax applies to configuration fields only, not request DTOs or builders. No migration or compatibility fallback is introduced; the integer and strict-unit-string forms are exhaustive. The approved candidate matrix covers config-loader debounce, agent request and tool-batch timeouts, tool-runtime default timeout and output bytes, provider default timeout, daemon schedule interval, and daemon frame bytes; each field keeps its own defaults, zero/omission, bounds, required-section, and reload semantics.
- **Custom resolvers**: An owner MAY provide a `ConfigResolver` implemented as a synchronous, pure resolver over a raw JSON value plus `ConfigResolutionContext`. Custom resolvers MUST NOT perform I/O, await, network access, shell/process execution, ambient lookup, mutation, or normalization of a shared raw document, and MUST return either a typed value or `ConfigValueError`.
- **Value-free errors**: `ConfigValueError` identifies only a static field/path label and a fixed error kind; it never contains a raw value, secret, formatted input, or ambient value. Error kinds are owned by the core API specification, not by calling owners.
- **Lifecycle**: A raw JSON value becomes typed only at an owner-requested read or validation point, after any loader `!command` resolution, as part of the existing startup `config.validate` pass and both reload validation passes (desired first, effective when it raw-differs), before commit. A resolution or validation failure rejects the reload transaction value-free (a startup failure aborts startup); the active snapshot, version, and pending restart set remain unchanged, and nothing is committed or partially applied. Typed values are used at runtime only by their owner under the same raw snapshot generation.
- **Unchanged raw surface**: `ConfigDocument`, `ConfigSnapshot`, raw document access, `ConfigComparator`, restart-path declarations, reload status/version/pending outcomes, `config.reloaded` / `config.reload.failed` / `config.restart_required` events, and turn/child snapshot pinning remain raw, unchanged, and I/O-free. Resolution never writes back into a snapshot or event. Checkpoint home resolution is strict at startup and during desired/effective reload validation; a missing injected home rejects before commit rather than being deferred to backend open or restart, even though its raw lexical comparator stays I/O-free. This intentionally strengthens the prior restart-only missing-home behavior.
- **Core boundary**: The contract is implemented in `rcode-core` as a domain-free utility with no dependency on `rcode-protocol`, any extension, preset, or shared component; it stays within `CORE-INV-01`'s existing non-test LOC ceiling, adds no `EngineBuilder` / `ConfigStore` service and no change to their existing signatures, and leaves `rcode-protocol` DTOs unchanged.
#### Concrete API and Owner Binding

The following public API is exported by `rcode_core`. It uses the existing `serde_json::Value` raw-field boundary and `std` types only; it adds no parser, path, or other dependency.

```rust
pub struct ConfigResolutionContext {
    home_dir: Option<std::path::PathBuf>,
}
impl ConfigResolutionContext {
    /// Constructed by the composition or owning crate from an explicit injected fact.
    pub fn new(home_dir: Option<std::path::PathBuf>) -> Self;
    pub fn home_dir(&self) -> Option<&std::path::Path>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigValueErrorKind {
    InvalidType,
    InvalidSyntax,
    UnsupportedUnit,
    InvalidValue,
    MissingHome,
    Overflow,
    InexactConversion,
}
impl ConfigValueErrorKind {
    /// Stable, fixed ASCII code for safe diagnostics.
    pub const fn code(self) -> &'static str;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ConfigValueError {
    field: &'static str,
    kind: ConfigValueErrorKind,
}
impl ConfigValueError {
    pub const fn new(field: &'static str, kind: ConfigValueErrorKind) -> Self;
    pub const fn field(&self) -> &'static str;
    pub const fn kind(&self) -> ConfigValueErrorKind;
}
impl std::fmt::Display for ConfigValueError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result;
}
impl std::error::Error for ConfigValueError {}
impl From<ConfigValueError> for CoreError {
    fn from(error: ConfigValueError) -> Self {
        CoreError::Config(error.to_string())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathExpansion {
    Literal,
    ExpandHome,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PathResolver {
    expansion: PathExpansion,
}
impl PathResolver {
    pub const fn new(expansion: PathExpansion) -> Self;
    pub fn resolve(
        &self,
        raw: &serde_json::Value,
        field: &'static str,
        context: &ConfigResolutionContext,
    ) -> Result<std::path::PathBuf, ConfigValueError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurationUnit {
    Milliseconds,
    Seconds,
    Minutes,
    Hours,
    Days,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DurationResolver {
    integer_unit: DurationUnit,
}
impl DurationResolver {
    pub const fn new(integer_unit: DurationUnit) -> Self;
    /// Returns the resolved nonnegative count in `integer_unit`.
    pub fn resolve(
        &self,
        raw: &serde_json::Value,
        field: &'static str,
    ) -> Result<u64, ConfigValueError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ByteSizeResolver;
impl ByteSizeResolver {
    pub const fn new() -> Self;
    /// Returns the resolved nonnegative byte count.
    pub fn resolve(
        &self,
        raw: &serde_json::Value,
        field: &'static str,
    ) -> Result<u64, ConfigValueError>;
    /// As `resolve`, with checked conversion to a platform-native `usize`.
    pub fn resolve_usize(
        &self,
        raw: &serde_json::Value,
        field: &'static str,
    ) -> Result<usize, ConfigValueError>;
}


/// Capture-free owner function form; the owner supplies a static field label at the call site.
pub type ConfigResolverFn<T> = fn(
    raw: &serde_json::Value,
    field: &'static str,
    context: &ConfigResolutionContext,
) -> Result<T, ConfigValueError>;
/// Owner-defined synchronous resolver. Object-safe for each fixed, owned `T`.
pub trait ConfigResolver<T: 'static>: Send + Sync + 'static {
    fn resolve(
        &self,
        raw: &serde_json::Value,
        field: &'static str,
        context: &ConfigResolutionContext,
    ) -> Result<T, ConfigValueError>;
}
```

- **Static field binding**: Each owner field's code selects one built-in policy or custom resolver at compile time and passes a non-empty source-defined `&'static str` label (for example `"checkpoint.directory"`). The label is never derived from raw JSON or other input; a custom resolver's error MUST retain the passed label. A custom implementation may be held as its concrete static type or as `&'static dyn ConfigResolver<T>` for one fixed sized `T`; the trait has no associated types or generic methods. There is no runtime resolver registry, per-candidate boxing, or data-driven resolver selection. Resolver objects MUST be immutable and deterministic from `(raw, field, context)`, with no interior mutation, captured candidate state, I/O, async work, network, process, shell, or ambient lookup.
- **Context construction and reuse**: The composition or owner constructs `ConfigResolutionContext::new(home_dir)` outside `rcode-core` from explicitly supplied facts; `None` is explicit absence, not a request for fallback discovery. The context has no setter and MUST NOT expose its home in `Debug`/diagnostics. Owners share the same immutable context (normally by `std::sync::Arc`) with their validators and runtime conversion and reuse it for startup, desired/effective candidates, and the same raw snapshot generation. `Path` access stays in `std::path`; the home is never converted through lossy UTF-8. Core performs no environment, current-directory, OS, or filesystem lookup.
- **Resolver semantics**: Call a resolver only for a present, non-null raw field; omission, `null`, defaulting, required-section handling, and all business bounds stay owner-owned. `PathResolver` accepts a JSON string and returns its native `PathBuf`. `Literal` returns the path unchanged. `ExpandHome` expands only `~`, `~/...`, and native Windows `~\\...` by joining the injected home; if expansion is requested and no home exists it returns `MissingHome`. `~user` is not expanded (it is returned literally for the owner to accept or reject); relative paths, empty values, `..`, canonicalization, existence, permissions, security, restart, and I/O policies remain owner-specific. The resolver does no filesystem access and preserves non-UTF-8 home components.
- **Strict numeric syntax**: `DurationResolver` accepts an unsigned JSON integer in its configured native unit, or ASCII decimal digits immediately followed by exactly one case-sensitive `ms|s|m|h|d` unit. It returns a `u64` count in that native unit; checked conversion must be exact, with overflow reported as `Overflow` and a non-integral conversion as `InexactConversion`. `ByteSizeResolver` accepts an unsigned JSON integer in bytes, or ASCII decimal digits immediately followed by exactly one case-sensitive `B|KB|MB|GB|TB|KiB|MiB|GiB|TiB` unit; decimal units use powers of 1000 and `KiB`-family units powers of 1024. `resolve_usize` additionally rejects values not representable by the target platform. Both reject floats, negative numbers, whitespace, signs, exponents, compound expressions, bare numeric strings, and malformed strings; leading zeroes are allowed. No rounding, saturation, or wrapping is permitted. Zero acceptance and field bounds remain owner-owned.
- **Value-free error model**: `ConfigValueError` stores only the static field label and the closed core-owned `ConfigValueErrorKind`; `Display` and `Debug` expose only those two fields, and `Error::source()` is always absent. `kind().code()` is a stable fixed code. It never stores a raw/resolved value, input text, `PathBuf`, ambient fact, serde/parser error, or arbitrary custom message. `From<ConfigValueError>` maps to the existing `CoreError::Config` using that safe display only; no new `CoreError` variant is required.
- **Validation rejection mapping**: In an owner validator on `HOOK_CONFIG_VALIDATE`, an expected resolver failure MUST set `payload.rejection_reason = Some(error.to_string())` and return `Ok(HookOutcome::ShortCircuit)`, not return the resolver error as an arbitrary hook `Err`. This is the existing fail-fast validation rejection path: startup validation aborts with `CoreError::Config` and the safe reason; reload validation returns `CoreError::ConfigReloadRejected { reason }` and publishes the existing value-free `config.reload.failed`. Active snapshot, version, and pending paths remain unchanged. Direct owner `CoreResult` conversions outside the hook use `CoreError::from(error)`.
- **Typed/raw ownership and invocation**: The resolver returns an owned `T` only to the owning field conversion. The owner validator explicitly reads raw candidate fields and calls its statically selected resolver during the existing startup `HOOK_CONFIG_VALIDATE` pass and both desired/effective reload passes (the effective pass runs only when raw-different); `rcode-core` only dispatches those existing validators and never discovers resolvers, invokes a registry, or normalizes a raw document. `config_loader.path` may also use its own static resolver in its pre-candidate source-selection bootstrap, then remains owner-validated; this does not add a core registry or make the loader aware of other schemas. `ConfigSnapshot::section<T>` remains ordinary raw serde deserialization and performs no special-type resolution. Typed owner config/runtime state is separate from the raw config type and is owned/version-bound by that owner; validators do not cache or publish typed values. No resolved value is written into `ConfigDocument`, `ConfigSnapshot`, comparator input, reload outcome, or event.
- **Failure timing**: Every resolver/typed-validation failure for a candidate is observed before commit. In particular, checkpoint `ExpandHome` with no injected home rejects during startup and desired/effective validation, not at backend open or restart; the checkpoint comparator remains lexical and I/O-free. Loader-originated `!command` output is resolved before owner validation; direct `ConfigStore` producers do not acquire loader command behavior.
- **Unchanged execution boundary**: `ConfigStore`, `ConfigSnapshot`, `ConfigComparator`, hook signatures, restart declarations, reload transaction ordering, events, and snapshot pinning do not change. Core adds no `EngineBuilder`/`ConfigStore` service or registry and does not retain typed values; this API remains synchronous, domain-free, side-effect-free, and within the existing core dependency and non-test LOC limits.

## Event & Hook Conventions

### `CTR-EVT-01`: Typed `EventTopic<T>`, `EventEnvelope<T>`, & Delivery Semantics

All events published on `EventBus` MUST use compile-time typed `EventTopic<T>` constants with namespaced `<domain>.<event>` names, wrapped in `EventEnvelope<T>`:

```rust
// Spec: CTR-EVT-01
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DeliveryMode {
    /// Bounded backpressure channel; critical control/state transitions MUST NOT be silently dropped.
    Reliable,
    /// High-throughput read-only broadcast (`Arc<T>`); slow observers receive lag warnings without blocking producers.
    Broadcast,
}

pub struct EventTopic<T: Send + Sync + 'static> {
    name: &'static str,
    delivery: DeliveryMode,
    _marker: std::marker::PhantomData<fn() -> T>,
}

impl<T: Send + Sync + 'static> EventTopic<T> {
    pub const fn name(&self) -> &'static str;
    pub const fn delivery(&self) -> DeliveryMode;
}

#[derive(Debug, Clone)]
pub struct EventEnvelope<T: Send + Sync + 'static> {
    pub id: u64,
    pub correlation_id: Option<String>,
    pub scope_id: ScopeId,
    pub scope_lineage: Arc<[ScopeId]>,
    pub topic: &'static str,
    pub source: String,
    pub timestamp_ms: u64,
    pub payload: Arc<T>,
}
```

- **Zero-Subscriber Safety**: Publishing to a topic with zero active subscribers MUST succeed with `Ok(event_id)`, returning the generated event ID assigned to that publication (essential for headless presets without CLI or observability extensions).
- **Drain-Time Publication Semantics**: Checkpoint drain ordering is extension-owned (`CTR-INV-02`): the bus adds no shutdown admission latch, drain barrier, or delivery confirmation, and no publish/receive API changes. Compliant publishers are ordered before their consumers and join their publication futures before `DrainProducers` returns, so their already-admitted publications and pre-seal queued events are drained without loss. The bus cannot distinguish enqueue time relative to an extension's `DrainObservers` seal: for a non-compliant publisher racing that seal-to-fence window, the event may be routed, drained/captured, or lost, `publish` may still return `Ok`, and no deterministic outcome is promised. Once the receiver's final fence has completed and its run loop is frozen, later publications to it are not routed or dispatched. Zero-subscriber publications still return `Ok(event_id)` during and after the drain window.
- **Read-Only Isolation**: Payloads are wrapped in `Arc<T>`; multiple subscribers receive shared immutable handles with zero deep copy and zero cross-subscriber mutation (`DIR-INV-02`).
- **Scoped Filtering**: Subscribers MAY filter events globally (`ScopeFilter::All`), by exact `ScopeId` (`ScopeFilter::Exact(id)`), or by subtree (`ScopeFilter::Subtree(id)` — matches when `id` appears in `scope_lineage`).
- **Non-Blocking Observer Subscription & Cleanup**: Even for `DeliveryMode::Reliable` topics, read-only observer extensions (such as `observability`) MUST subscribe via `EventBus::subscribe_observer` (lossy/non-blocking ring with lag tracking) rather than `subscribe` so a slow observer NEVER exerts backpressure on critical producers (`DIR-INV-02`). `EventBus` automatically prunes closed subscriber channels to prevent memory leaks across dynamic sessions and RPC connections.

- **Payload Correlation Ownership**: Correlation identity carried by a typed event payload is defined by that payload's canonical owner; `EventEnvelope::correlation_id` is not an implicit alias for a payload field. The event registry references the owning contract rather than duplicating its concrete DTO schema.
- **Incremental Tool Output Chunks**: `tool.call.output_chunk` is an optional observational stream: only a tool with a genuine incremental output source publishes it, each event identifies the originating `call_id` and pipe via `stream` (`"stdout"`/`"stderr"`), and no synthetic or deferred whole-output chunks are emitted. Chunk text is decoded incrementally per stream so a multi-byte code point split across reads is reassembled; definitively invalid byte sequences are replaced with U+FFFD, while a sequence still incomplete at the budget cutoff is discarded. The aggregate UTF-8 byte length of one call's `chunk` values MUST NOT exceed that call's captured `max_output_bytes`, and chunk publication is best-effort: it never alters `ToolCallResult` output/`truncated` semantics or call completion.

### `CTR-EVT-02`: Registered Event Topics

Canonical `EventTopic<T>` constants and payload DTOs live in `rcode-protocol` (`PROTO-API-03`, `PROTO-API-09`) except `config.*`, whose generic reload notifications live in `rcode-core` (`CORE-API-07`).

| Topic | Delivery | Payload Type | Producer(s) | Description |
| :--- | :--- | :--- | :--- | :--- |
| `config.reloaded` | `Broadcast` | `ConfigReloadedEvent` | `rcode-core` (`ConfigStore`) | Effective config snapshot committed atomically (old/new version, raw changed top-level sections; representation-only changes at comparator-equivalent paths included); published after the synchronous post-commit observer chain (or its panic-stop point) and the commit gate release, and still published normally for the committed version when an observer panics |
| `config.reload.failed` | `Broadcast` | `ConfigReloadFailedEvent` | `rcode-core` (`ConfigStore`); `rcode-config-loader` for source parse/read failures | Desired/effective candidate validation, comparator, or source parse/read failure; active snapshot/version/pending set unchanged; value-free reason (comparator IDs/paths allowed, raw values never); never published for an observer panic because that transaction committed |
| `config.restart_required` | `Broadcast` | `ConfigRestartRequiredEvent` | `rcode-core` (`ConfigStore`) | Complete pending restart-required path set changed; value-free version + sorted full segment arrays (empty set on clear); also published after an observer panic when pending membership changed |
| `session.created` | `Reliable` | `SessionCreatedEvent` | `rcode-agent-runtime` | New concurrent session initialized with its `Session Scope` |
| `session.closed` | `Reliable` | `SessionClosedEvent` | `rcode-agent-runtime` | Session closed and its scope tree cancelled/drained |
| `session.turn.submitted` | `Reliable` | `TurnSubmittedEvent` | Any frontend (`frontend_cli`, `frontend_daemon`, user extensions) | User or external trigger submits input to a target `SessionId` |
| `session.turn.started` | `Broadcast` | `TurnStartedEvent` | `rcode-agent-runtime` | Turn execution began under a pinned `ConfigSnapshot` |
| `session.turn.completed` | `Reliable` | `TurnCompletedEvent` | `rcode-agent-runtime` | Turn finished (completed, cancelled, max-iterations, or error) |
| `agent.subagent.spawned` | `Reliable` | `SubagentSpawnedEvent` | `rcode-agent-runtime` | Child subagent forked under parent `AgentContext Scope` |
| `agent.subagent.completed` | `Reliable` | `SubagentCompletedEvent` | `rcode-agent-runtime` | Subagent finished with final output, status, and token summary |
| `agent.mailbox.message` | `Reliable` | `AgentMailboxMessage` | `rcode-agent-runtime`, user extensions | Scoped asynchronous coordination message between parent/child or sibling agents |
| `llm.request.sent` | `Broadcast` | `LlmRequestSentEvent` | `rcode-agent-runtime` | Request dispatched to a resolved `LlmProvider` |
| `llm.response.chunk` | `Broadcast` | `LlmResponseChunkEvent` | `rcode-agent-runtime` | Incremental streamed answer text from the provider |
| `llm.thinking.chunk` | `Broadcast` | `LlmThinkingChunkEvent` | `rcode-agent-runtime` | Live, explicitly identified readable thinking for one agent turn; separate from answer text (`PROTO-API-03`) |
| `llm.response.completed` | `Broadcast` | `LlmResponseCompletedEvent` | `rcode-agent-runtime` | Single LLM call assembled (message, finish reason, usage, tool calls); carries the committed assistant message, including any readable thinking and provider-native continuation metadata (`PROTO-API-01/03/05`) |
| `llm.error` | `Broadcast` | `LlmErrorEvent` | `rcode-agent-runtime` | LLM request or stream error / cancellation |
| `tool.batch.requested` | `Broadcast` | `ToolBatchRequestedEvent` | `rcode-tool-runtime` | Observational notice that a batch of 1..N tool calls began executing |
| `tool.call.started` | `Broadcast` | `ToolCallStartedEvent` | `rcode-tool-runtime` | Individual tool invocation started (observation only) |
| `tool.call.output_chunk` | `Broadcast` | `ToolOutputChunkEvent` | `rcode-tool-runtime` | Optional real incremental stdout/stderr chunk from a running streaming tool (`execute_command` among the built-ins); `stream` labels the originating pipe, text is decoded per stream with invalid bytes replaced and a budget-ending incomplete tail discarded, a call's aggregate `chunk` UTF-8 bytes never exceed its captured `max_output_bytes`, and tools without an incremental source emit none (`CTR-EVT-01`) |
| `tool.call.completed` | `Broadcast` | `ToolCallCompletedEvent` | `rcode-tool-runtime` | Individual tool invocation completed (success or error) |
| `tool.batch.completed` | `Broadcast` | `ToolBatchCompletedEvent` | `rcode-tool-runtime` | Observational notice with ordered `Vec<ToolCallResult>` after a batch finishes |
| `frontend.output.display` | `Broadcast` | `FrontendOutputDisplayEvent` | Any extension / user extension | Arbitrary user-visible notice or formatted output targeting a session |
| `status_bar.updated` | `Broadcast` | `StatusBarUpdatedEvent` | Any extension owning a registered status provider for provider-value changes; `rcode-agent-runtime` for the runtime invalidations below | Existing provider-value updates retain their optional session/key scope/item meanings (`None` indicates a global/all-item refresh); the runtime-owned live-count and session-scoped invalidations below are not provider values. |


For `llm.response.chunk` and `llm.response.completed`, per-call identity is payload-local and specified by `rcode-protocol` (`PROTO-API-03`); these topics remain `Broadcast`, retain their existing event envelope scope and payload session/agent/turn lineage, and gain no stronger delivery or scope-routing guarantee. The approved daemon owner (`DMN-API-03`) specifies the daemon's optional chunk identity and new accepted-call metadata-only completion notification; the concrete daemon wire schema is owned there and is not duplicated in this registry.

The runtime-owned root/global live-count invalidation remains exactly `StatusBarUpdatedEvent { session_id: None, key: Some("live_session_count") }`, published under the root `Scope` only for observable process-local live-membership changes. It carries no session IDs or count and adds no provider/shared status value, registry item, persistence, polling, or synchronous registry I/O. The existing global daemon routing is unchanged: `status.updated` reaches every connected client (`DMN-API-03`).

Session-domain status changes independent of a user's selected top/bottom status template MUST be covered by either a canonical session-scoped `status_bar.updated` invalidation or an already specified lifecycle-to-status bridge for that same change. A direct session-scoped invalidation MUST use the affected existing `Session Scope` for its `EventEnvelope` (`scope_id` and `scope_lineage`), and `session_id: Some(...)` MUST be that scope's unchanged `SessionMeta.session_id`; `key: Some(name)` invalidates that item and `key: None` invalidates all items. This value-free invalidation reaches the normal matching session-level daemon `status.updated` path (`DMN-API-03`). In particular, a real runtime attach MUST publish `StatusBarUpdatedEvent { session_id: Some(attached_session_id), key: None }` after it joins the live set, in addition to the separate root/global `live_session_count` invalidation; an already-live attach no-op emits neither attach invalidation nor `session.created`. Existing lifecycle-to-status bridges for the same change suffice, so no duplicate `status_bar.updated` is required.

On an actual change of the runtime worker's authoritative queued-or-running busy boolean (`idle`↔`busy`), `rcode-agent-runtime` MAY use the existing topic with `StatusBarUpdatedEvent { session_id: Some(session_id), key: Some("session_state") }` as a value-free invalidation under that exact session's `Session Scope`. The payload carries no busy boolean or state value. Such an invalidation is not gated on a selected template, a bar watch, or a registered provider; a bar watch may derive a repaint from the canonical scoped event but MUST NOT replace it. Existing lifecycle-to-status coverage for that same transition needs no duplicate event. Session-scoped invalidations remain best-effort per `CTR-EVT-01`; local presentation-only events and global `config.reloaded` notifications remain distinct and do not substitute for a session-domain invalidation.

An `outcome_unknown` message persisted in a conversation history is not a `ToolCallResult`, provider response, event payload, or metric observation, and introduces no event topic. Cancellation settlement MUST NOT synthesize `tool.*`/`llm.*` completion events, output chunks, or observations for calls whose outcomes were not observed; published events continue to report only genuine runtime observations.

### `CTR-HOOK-01`: Typed `HookKey<P>`, Ordering, Control Flow, & Failure Isolation

Hooks MUST be declared as compile-time typed `HookKey<P>` constants named `<domain>.<phase>_<action>`:

```rust
// Spec: CTR-HOOK-01
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookOutcome {
    /// Proceed to the next registered hook in priority order.
    Continue,
    /// Legitimately halt remaining hooks (e.g., policy denial, cache hit, command handled) without treating it as an error.
    ShortCircuit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HookErrorPolicy {
    /// Gatekeeper hook: first `Err(CoreError)` aborts the remaining chain and propagates `CoreError::HookExecutionFailed`.
    FailFast,
    /// Observer/cleanup hook: errors (and panics when guarded) are logged via `tracing` and remaining hooks continue.
    IsolateAndLog,
}

pub struct HookKey<P: Send + 'static> {
    name: &'static str,
    error_policy: HookErrorPolicy,
    _marker: std::marker::PhantomData<fn(&mut P)>,
}

impl<P: Send + 'static> HookKey<P> {
    pub const fn name(&self) -> &'static str;
    pub const fn error_policy(&self) -> HookErrorPolicy;
}
```

- **Deterministic Ordering**: Registered async hook handlers execute in strictly ascending `priority: i32`, tie-broken by registration order.
- **Explicit Payload Access**: Each hook receives `(&Scope, &mut P)` so handlers inspect/transform the exact in-flight payload (or set a rejection reason before returning `HookOutcome::ShortCircuit`) without mutating unrelated global state (`DIR-INV-02`).
- **Domain-Free Core Policy**: Failure policy (`FailFast` vs. `IsolateAndLog`) is carried by `HookKey<P>` metadata rather than hardcoded hook-name string matching inside `rcode-core` (`ARCH-INV-01`).

### `CTR-HOOK-02`: Registered Hooks

`config.validate` and `signal.interrupt` are owned by `rcode-core` (`CORE-API-07`, `CORE-API-08`); all core domain `HookKey<P>` constants and hook payload structs are owned by `rcode-protocol` (`PROTO-API-03`). Additional feature-domain hooks MAY live in independent `*-contract` crates (`CTR-API-04`).

| Hook Name | Payload Type `P` | Policy | Owner | Invocation Point |
| :--- | :--- | :--- | :--- | :--- |
| `config.validate` | `ConfigValidationPayload` | `FailFast` | `rcode-core` | Startup validation pass (after all `init`, before registry freeze and `post_init`), then at most two serialized reload passes: the full desired candidate first, then the effective candidate when it raw-differs from desired. Per-path comparator evaluation occurs after the desired pass and before effective derivation; a comparator `Err` rejects value-free without a validation pass. Either validation rejection aborts the whole reload. Validators are side-effect-free and MUST NOT declare restart paths or mutate the store |
| `signal.interrupt` | `InterruptSignalPayload` | `FailFast` | `rcode-core` | Dispatched by preset entrypoint on interactive interrupt (`SIGINT` / `Ctrl+C`); `ShortCircuit` means an extension handled it (e.g., cancelled an active turn) and root shutdown is skipped |
| `session.before_turn` | `TurnInputHookPayload` | `FailFast` | `rcode-agent-runtime` | Before a submitted turn enters `AgentLoop` (may normalize, enrich, or short-circuit) |
| `session.after_turn` | `TurnCompleteHookPayload` | `IsolateAndLog` | `rcode-agent-runtime` | After a turn finishes, before emitting `session.turn.completed` |
| `agent.before_subagent_spawn` | `SubagentSpawnHookPayload` | `FailFast` | `rcode-agent-runtime` | Before forking a subagent scope (may enforce quotas, narrow tools, or deny) |
| `agent.after_subagent_complete` | `SubagentResultHookPayload` | `IsolateAndLog` | `rcode-agent-runtime` | After a subagent completes and before returning its result to the parent |
| `llm.before_request` | `LlmRequestHookPayload` | `FailFast` | `rcode-agent-runtime` | Before dispatching messages/tools/params to `LlmProvider`; the hook sees neither persisted display metadata nor native continuation in the request messages (`PROTO-API-03`, `AGT-API-04`) |
| `llm.after_response` | `LlmResponseHookPayload` | `FailFast` | `rcode-agent-runtime` | After provider returns a complete message and before committing to `SessionStore`; the hook does not receive native continuation (`PROTO-API-03`, `AGT-API-04`) |
| `llm.on_error` | `LlmErrorHookPayload` | `IsolateAndLog` | `rcode-agent-runtime` | When an LLM call fails after retries or is cancelled |
| `tool.before_execute` | `ToolExecuteHookPayload` | `FailFast` | `rcode-tool-runtime` | Before executing each validated `ToolCallRequest` (security guards/approvals can short-circuit) |
| `tool.after_execute` | `ToolResultHookPayload` | `FailFast` | `rcode-tool-runtime` | After tool execution completes (may redact/post-process `ToolCallResult`) |
| `tool.on_error` | `ToolErrorHookPayload` | `IsolateAndLog` | `rcode-tool-runtime` | When validation, policy check, timeout, or tool execution fails |
| `frontend.on_output_display` | `FrontendOutputHookPayload` | `IsolateAndLog` | Frontends | Before rendering output to a user terminal or transport |

For `agent.after_subagent_complete`, the runtime settles child data/history, the terminal-metrics attempt, and mailbox teardown before invoking the hook; it releases the child's quota permit before the hook while retaining the same-child execution claim through hook return/drop. The hook cannot change the actual child `AgentId` to retarget history or registration. An unknown-outcome history message does not itself create a tool-result hook invocation.

## Execution Model

- **`CTR-INV-01` (Async Runtime, Shutdown Intent & Hierarchical Work Cancellation)**: The workspace uses `tokio` + `tokio_util::sync::CancellationToken`. `Extension` lifecycle methods (`init`, `post_init`, `quiesce`, `run`, `shutdown`) are dyn-compatible async methods (`async-trait`); `post_init` and `quiesce` default to no-ops. Every root owns **two** independent tokens (`CORE-API-03`): a hierarchical work `CancellationToken` (`cancellation()`) and a graceful shutdown-intent `CancellationToken` (`shutdown_signal()`). Child scopes inherit work cancellation via `child_token()`; the shutdown-intent token is root-owned and shared unchanged by every descendant (never a child token). Cancelling a `Turn Scope` aborts only that turn; cancelling an `AgentContext Scope` aborts that agent and its descendants; cancelling a `Session Scope` aborts that session. `Scope::request_shutdown()` from any scope cancels only the root shutdown-intent token and never aborts in-flight work; `Engine::run` reacts by quiescing, checkpointing, and only then cancelling root work. Root work cancellation (`Scope::request_forced_shutdown()` or a root `cancel()`) is forced/non-graceful and skips checkpointing. A forced cancellation caused by a terminal config observer panic is still surfaced as the latched `ConfigObserverPanicked` by the Engine.
- **`CTR-INV-02` (Two-Phase DAG + Concurrent Supervisor Lifecycle)**:
  - Extensions declare hard dependencies (`depends_on() -> &[&str]`) and optional ordering hints (`after() -> &[&str]`).
  - `EngineBuilder::build()` validates unique names, missing hard dependencies (`CoreError::MissingDependency`), cycles across the combined dependency + present-`after` graph (`CoreError::DependencyCycle`), the mandatory root checkpoint participation (`CoreError::Config`; `CORE-API-09`), and participant-ID validity. The builder never registers or defaults a checkpoint backend.
  - `Engine::init()` runs `Extension::init(&Scope)` sequentially in topological order, then executes a startup `HOOK_CONFIG_VALIDATE` pass across all registered validators against the loaded initial `ConfigSnapshot`, then freezes the core restart-required config registry, then runs `Extension::post_init(&Scope)` sequentially in topological order, then completes checkpoint restore before entering `Initialized`: resolve the singular root `dyn CheckpointBackend` (missing → `CoreError::ServiceMissing`, never a silent disable), `load_latest()` (fail closed on any corruption/incompatibility; never fall back to an older generation), validate format/scalar layout and the exact declared participant set, run every `prepare_restore` (no live or external mutation), then run `apply_restore` only after **every** prepare succeeded. Any extension `init`, startup validation, `post_init`, backend lookup, load, prepare, or apply failure runs `shutdown` in reverse order for all initialized extensions, force-cancels the root work token, and leaves the `Engine` terminal `ShutDown` with no `run` started and no external work ever admitted; a failed startup validation never freezes the registry. Core `Services`, hook handlers, `EventBus` subscriptions, and restart-path declarations registered before the failure may remain visible in the cancelled root `Scope`; external effects cannot be rolled back. Restore uses the current effective configuration and never restores old configuration or overwrites newer external data; a participant whose referenced external state drifted outside its declared acceptance predicate, as observed at its `prepare_restore` preflight, fails closed (`CTR-INV-08`).
  - `Engine::run()` spawns all extensions' `Extension::run(Scope)` concurrently in a supervised `tokio::task::JoinSet`. A graceful shutdown signal (`Scope::request_shutdown()` or every `run` task exiting `Ok` naturally) triggers checkpoint preparation exactly once before any destructive cancellation: sample the dedicated preparation deadline once, run the three quiesce phases below in order, capture every declared participant, `stage` under the same deadline, and then perform one non-cancellable atomic `commit` awaited without timeout, `select!`, cancellation, `JoinSet` race, or retry. Only after `commit` returns (success or error) does `Engine` cancel the root work token, await remaining tasks up to the ordinary shutdown timeout, and guarantee reverse-topological `Engine::shutdown()`. A fatal `run` error/panic observed before `stage` returns, or a forced root work cancellation observed before `commit` begins, aborts preparation and skips the checkpoint; once commit begins it is never aborted. Checkpoint preparation/commit failures are the run-phase error and follow the existing error precedence (reverse-shutdown error first, then the terminal config latch, then the run-phase error).
    - **`StopIngress` (reverse topological order, prompt)**: each extension closes the external ingress it owns — listeners/RPC framing, terminal/user input, timers, filesystem watchers, signal-triggered triggers, and reload sources — and makes the refusal durable before returning. It does not wait for already-admitted work and does not seal trusted in-process entry points. No new external-origin connection/frame, input line, timer tick, watcher reload, or signal-triggered reload is dispatched after it returns; already-admitted work keeps running.
    - **`DrainProducers` (reverse topological order, one complete global pass)**: each extension waits for its admitted producers (turns, workers, subagents, queued handler work, and the publication/call futures those producers own) to reach a clean boundary without cancelling scopes or emitting destructive close events. Trusted internal admission — turn submission from an already-admitted caller, mailbox delivery, session-controller calls, and manual configuration reload — remains open during this pass; work admitted through it is tracked and MUST also complete before that extension's `DrainProducers` returns. The phase relies on the trusted ordering and joining below; it is not a poll-until-quiet loop, and core does not verify quiescence. A producer that never finishes is bounded only by the preparation deadline.
    - **`DrainObservers` (topological order, seal before drain)**: at the start of its callback, each extension seals its remaining internal admission gates and applies its final queue fence, so no new trusted internal call or producer publication is admitted afterwards; the fence stops new admission without discarding work or events already queued for this extension. It then drains every owned observer receiver to empty so derived state reflects every event actually delivered during producer drain, counts lossy-subscription lag, and never fabricates or replays events. A non-compliant publication racing the seal-to-fence window may be routed, drained/captured, or lost, and `publish` may still return `Ok`; no deterministic outcome is promised for that race. Once the fence completes and the read loop is frozen, later publications to this extension are not routed or dispatched. Capture begins only after every `DrainObservers` callback returned. An extension that owns an internal admission gate or queue but no observer still implements this phase to perform its seal; the default no-op is valid only when it owns neither.
  - **Trusted producer ordering and joining (cooperative, not kernel-enforced)**: an extension that can publish an event consumed by another extension, or call into another extension, during the drain window MUST order itself before that counterpart through the existing `depends_on()`/`after()` graph — native extension publishers therefore declare the existing `after(consumer)` edge — so reverse-topological drain invokes its `DrainProducers` first, and MUST stop starting new independent producer work and await/join every producer, publication, and outbound call future it owns before that callback returns. The root composition obeys the same discipline. Core does not verify the join and `EventBus` exposes no shutdown admission latch, drain barrier, or delivery confirmation: a publication delayed past its producer's return, or a publisher ordered after its consumer, may be silently lost even though `publish` returned `Ok`, and a zero-subscriber publication still returns `Ok(event_id)` (`CTR-EVT-01`). A violating caller can also be admitted in the gap between the global `DrainProducers` pass and the target's own `DrainObservers` seal, where it is not part of the trusted capture boundary; a violating publication racing the seal-to-fence window is likewise non-deterministic and may be routed/captured or lost (`CTR-EVT-01`). Generation correctness therefore depends on trusted extension behavior, bounded only by the preparation deadline; no new `EventBus` admission API, `QuiescePhase`, participant hook, or error variant is introduced.
  - **Root-owned publishers**: the root participant has no `quiesce` hook, so the kernel never drains a root-owned publisher. A composition that owns publishers outside a registered `Extension` (for example a preset-spawned task or a detached publication future) MUST stop and join them before requesting graceful shutdown, or encapsulate them in an ordered registered `Extension` whose `DrainProducers` joins them; capture cannot drain them retroactively.
  - The checkpoint preparation window is the dedicated `EngineBuilder::with_checkpoint_preparation_timeout` (absent means unbounded), independent of `EngineBuilder::with_shutdown_timeout`, which bounds only the post-cancellation run-task drain. The three presets configure `30,000 ms` for preparation and `5,000 ms` for the ordinary drain. Deadline expiry before `stage` returns drops preparation, aborts any staging handle, and never commits or retries; an OS/disk stall after the atomic commit has begun is awaited to its real result even if total shutdown exceeds the preparation window. The preparation deadline never bounds restore or ordinary run-task drain.
  - A terminal config store caused by a panicking synchronous commit observer (`CORE-INV-08`, `CTR-ERR-01`) is an Engine-observable failure even when the reload caller catches the error: the store force-cancels the invoking root's work token before releasing the commit gate (never a graceful shutdown request, so no checkpoint is attempted), normal reverse shutdown still runs, and `init`/`run`/`shutdown` return the latched `ConfigObserverPanicked` when they observe it. `Engine::run` gives the latch precedence over other supervised errors because root cancellation can mask the panic as a generic cancellation; a genuine `post_init` or shutdown error may still win during startup rollback or reverse shutdown.
  - Preset entrypoints wire OS signals centrally: `SIGTERM` directly calls `root_scope.request_shutdown()` (graceful intent only); `SIGINT` (`Ctrl+C`) invokes `HOOK_SIGNAL_INTERRUPT` on `root_scope` and only calls `root_scope.request_shutdown()` if hooks return `HookOutcome::Continue` (`CORE-API-08`). Hard abort paths, if any, use `request_forced_shutdown()` and never rely on the graceful signal.
- **`CTR-INV-03` (Hierarchical `Scope` & Interior Mutability)**: `Scope` is `Clone + Send + Sync + 'static` (internally `Arc`-backed) so extensions can freely clone and move it into spawned async tasks. Local state uses concurrent interior mutability with atomic closure updates (`update_local`), eliminating `&mut Context` borrow conflicts and read-clone-write races.
- **`CTR-INV-04` (Layered Configuration Startup, Restart-Aware Atomic Reload & Turn Pinning)**:
  - `ConfigStore` manages layered immutable `Arc<ConfigSnapshot>` active values (precedence: `Built-in Defaults < PresetDefaults (config_loader startup service) < Config File (TOML) < Preset Overrides (existing preset-override initial config) < Environment Variables < Runtime Session/Agent Overrides`). A store starts startup-open at version `1`; the layered startup merge via `replace_initial` is startup-only, keeps the version, and emits no reload event.
  - Preset defaults are supplied by an optional `rcode-config-loader`-owned `PresetDefaults` startup service registered as `Arc<PresetDefaults>` on the root `Services` (`Engine::root_scope()`) by the preset before `Engine::init`. `rcode-config-loader` reads it once during `init`, retains the `ConfigDocument` for the startup merge and every reload merge, and applies it as the layer immediately below TOML; registration after `init` begins is not observed. An absent service or an empty defaults document is an empty layer. When `rcode-config-loader` is absent the service is unread and has no effect, and no core `EngineBuilder`/`ConfigStore` API is added for it. The layer is subject to the same validation, restart-required, and secret-redaction rules as every other configuration source.
  - During `init`, extensions declare restart-required configuration field paths (non-empty object-key segment arrays) in the core-owned registry. Each declaration carries a pure, non-capturing `ConfigComparator` (`CORE-API-07`) and a stable non-empty `&'static str` comparator ID; `declare_restart_required` is the built-in exact raw-JSON comparator with ID `core.exact`, while `declare_restart_required_with_comparator` registers a schema/default-normalized or otherwise path-local equivalence. Duplicate `(path, ID)` declarations are idempotent and retain the first comparator; a different ID for the same path, or an empty ID, is rejected with `CoreError::Config`. `Engine::init` freezes the registry and observer set after the successful startup validation pass and before `post_init`; a standalone `Scope::new_root` startup MUST call `freeze_startup` explicitly to enable reload. Reload before freeze fails with `CoreError::ConfigStoreNotReady`; both declaration forms, `register_observer`, or `replace_initial` after freeze fail with `CoreError::ConfigStoreStartupClosed`. Config validators are side-effect-free and never declare paths. Comparators are pure, inspect only their path's value and schema defaults, perform no I/O or filesystem/symlink resolution, return value-free errors, and define a path-local equivalence relation.
  - Every public reload path, including `ConfigReloader::reload_now`, runs the same transaction serialized by the reload mutex: validate the full desired candidate through `config.validate` first; evaluate each registered path's comparator with `(active document, desired document, path)` and abort value-free on any comparison error; derive the effective candidate by raw-reverting exactly the comparator-non-equivalent paths to their active value or absence, replacing/removing the whole subtree including descendants and nested declared values; validate the effective candidate through `config.validate` when it raw-differs from desired; and recompute the pending set against the effective document as the prospective new active. Any validation rejection or comparison error aborts the entire transaction (active snapshot, version, and pending set unchanged) and publishes `config.reload.failed` with a value-free reason.
  - During `init`, extensions may also register synchronous post-commit observers under unique non-empty stable IDs (conventionally `<feature>.<name>`; `ConfigStore::register_observer`). The observer set is frozen by `freeze_startup` with the restart-path registry, so `post_init`, `run`, validators, and reload paths cannot change it; observer registration cannot be deferred to `post_init` even though service/hook registration can, because freeze precedes it. Empty, whitespace-only, or duplicate IDs fail with `CoreError::Config`, and after freeze every registration returns `ConfigStoreStartupClosed`. An observer receives `(previous, effective)` immutable `ConfigSnapshot` references in registration order and runs only when an effective document raw-change is actually committed (never for `replace_initial`, a rejected transaction, `Unchanged`, or a pending-only `Partial` with an unchanged effective snapshot). It runs synchronously under the commit gate after the effective snapshot and pending set are installed and before any `config.reloaded`/`config.restart_required` publication; store-internal registry/pending locks and the active-snapshot swap are completed before callbacks so only the gate remains held. Callbacks are short, bounded, blocking-/I/O-/`.await`-free, non-reentrant, and MUST NOT call `propose_reload`, `admit`, registration/freeze/startup-replacement APIs, publish events, or log raw values; core enforces no callback timeout, so a blocking observer stalls commits and gated admissions until it returns.
  - Proposal serialization is unchanged: the async reload mutex still serializes every proposal, and validation/publication stay outside the gate. A separate synchronous `std::sync::RwLock<()>` commit gate covers, only when an effective swap occurs, the in-memory effective-swap install, pending-set install, and synchronous observer chain; it is acquired after validation awaits, never held across `.await`, and released before `config.reloaded`/`config.restart_required`. `ConfigStore::admit` takes the read guard, rejects a terminal store before invoking its closure, and runs a short synchronous, blocking-/I/O-/`.await`-free, non-reentrant closure over the active snapshot; it gives derived-state consumers (for example per-connection rate accounting under `DMN-API-04`) one linearization point against commits, while `current()`, `subscribe()`, `Scope::config()`, pinned scopes, and pending/registry accessors remain lock-independent. Readers that do not use `admit` may observe a committed snapshot before the observer chain completes; only `admit` provides that linearization point, and startup `replace_initial`/freeze are not admission boundaries. Extension locks touched by observers and admission closures MUST be acquired in a consistent order because both run while the gate is held.
  - A commit-observer panic is caught and payload-discarded by `ConfigStore` (never formatted, inspected, logged, or returned by it, and never placed in the error/events/`tracing` output): the remaining observers stop, the already-committed effective snapshot/version and pending set are preserved, and while still holding the gate write guard the store records a store-wide terminal latch (`observer_id`, committed version) and cancels the root of the `scope` passed to the panicking `propose_reload` through `Scope::request_forced_shutdown()` (never graceful `request_shutdown()`, so checkpoint preparation is skipped). Terminality is that explicit latch, never `std` mutex/gate poisoning. After gate release it publishes the normal value-free `config.reloaded` for the committed version and then `config.restart_required` when pending membership changed, never `config.reload.failed`; the call returns `ConfigObserverPanicked { observer_id, version }` without a `ConfigReloadOutcome`. Every later `propose_reload` and `admit` returns the same latch before validation/closure execution, while snapshot reads remain available and pinned scopes keep their pinned snapshots. `ConfigStore` has no owning-root back-reference: for the supported one-store-per-scope-tree model the invoking root is the owning root, but a store manually shared across independent root scopes cancels only the invoking tree's root and the Engine of another root cannot observe the latch without holding that store handle (documented limitation; no multi-root ownership API is added).
  - On success, only comparator-equivalent and unmarked raw differences are applied atomically, including representation-only changes at semantically equivalent restart paths; those bump the version and report `Applied` with no pending path. If the effective document is raw-equal to active, the version stays unchanged and no `config.reloaded` is published; otherwise the version increases exactly once and `config.reloaded` reports the raw changed top-level sections. The complete pending set is the registered paths whose desired value is comparator-non-equivalent to the new active value; it is reported in full, sorted, and cleared by raw reversion or semantic equivalence.
  - Reload returns status (`Applied` = effective raw-changed with no pending, `Partial` = pending paths remain whether or not the effective state changed, `Unchanged` = effective raw-equal to active with no pending, including clearing pending by reversion or equivalence), the post-transaction version (bumped only when the effective state raw-changed), and the full sorted pending paths. Whenever the membership of the pending set changes, including clearing to empty, `ConfigStore` publishes `config.restart_required` with the post-transaction version and sorted full path segments only — never values, secrets, or comparator IDs. No restart event is emitted for a rejected reload or an unchanged pending set. `config.reloaded` precedes `config.restart_required` when both occur.
  - Every `Turn Scope` and every pinned child scope retains its pinned `Arc<ConfigSnapshot>` across applied, partial, rejected, and startup-replacement transactions, so in-flight work never observes desired, effective, or pending values and never sees torn configuration.

- **`CTR-INV-08` (Mandatory, Fail-Closed Checkpoint/Restore)**: Every `Engine` composition registers exactly one `dyn CheckpointBackend` root service (`CTR-API-02`); a missing backend is a startup error (`CoreError::ServiceMissing`) and is never silently disabled, and core never auto-installs one. Production compositions use a durable backend; isolated tests use `rcode_core::InMemoryCheckpointBackend` explicitly. Restore validates the newest generation in full and never falls back to, repairs, truncates, or deletes it; the stored participant set must exactly equal the current declarations, every `prepare_restore` must succeed before any `apply_restore`, and no external admission occurs before all applies succeed and `run` starts. Restore uses the current effective configuration and never restores old configuration values. A participant validates any referenced external data at its own `prepare_restore` preflight under the participant-declared acceptance predicate and any held external lease; this is a point-in-time check, not a guarantee that external files stay unchanged until later participants apply or `Engine::init` returns. Missing, corrupt, or drifted data observed at that preflight outside the declared predicate fails closed; later external changes are accepted live multiwriter behavior, are not revalidated against the checkpoint, and are never overwritten, repaired, truncated, or recreated by restore. Accepted idle-session delete/recreate ABA adds no new protocol/Core API, incarnation token, or turn-entry metadata recheck. Concrete external-state algorithms are owned by the component specs: JSONL lease ordering/release and metadata/history verification are `extensions/session_store/spec.md` `STR-API-06`; live-handle metadata, mailbox/artifact restoration, and accepted idle ABA details are `extensions/agent_runtime/spec.md` `AGT-API-08` (with the store side in `STR-API-06`). For a same-path file-backed input-history restore the predicate may accept only the exact captured backing-file baseline or the exact canonical bytes that the participant's own ordinary persistence has written for the captured entries after capture, disabled persistence and `history_file = None` are never captured, and a changed history path follows current configuration without migration (`CLI-API-05`). Participant payloads are opaque, participant-redacted bytes (`CTR-INV-06`) that may embed complete serialized state, including arbitrary user-authored messages/prompts, session metadata, and an enabled, successfully loaded file-backed input history; that user-authored content is preserved verbatim even where a user pasted a secret, and the system does not classify or strip unknown secrets inside it, so the content's author remains responsible for it. Checkpoint capture is provenance-based: application-managed credential, configuration, and environment sources are never captured, and payload bytes are never scanned for or matched against managed secret values, so an identical byte sequence occurring inside verbatim user-authored content is not itself a violation. Raw credentials, raw configuration documents, environment values, and rendered output/transcript history never enter a manifest, log, or error; manifests, logs, and errors stay value-free, and core never logs, formats, or returns participant payload bytes. Graceful publication is one atomic, non-cancellable commit awaited to its real result; failures before publication leave the previous generation authoritative, a crash cannot expose a partial generation, and fatal run errors, forced work cancellation, or preparation expiry never publish a partial or stale-as-fresh generation. Capture follows the trusted drain boundary (`CTR-INV-02`): it starts only after `StopIngress` sealed external sources, the complete global `DrainProducers` pass returned, and every `DrainObservers` sealed internal admission and drained observers; the guarantee that no compliant publication or internal call remains is an extension contract rather than a kernel-verified bus property, so no-loss is guaranteed only for compliant, already-admitted work and pre-seal queued events. A non-compliant publication racing a receiver's seal-to-fence window may be routed/captured or lost; one arriving after the final fence completes and the read loop is frozen is not routed into the generation, and nothing is retroactively flushed.

- **`CTR-INV-09` (Configuration Value Purity & Pre-Commit Lifecycle)**: Shared configuration value typing and resolution is a `rcode-core`-owned, domain-free, synchronous, side-effect-free contract (`CTR-API-05`). It uses an immutable caller-injected `ConfigResolutionContext` and returns `ConfigValueError` without raw values. Each field owner statically opts in to a built-in (`PathResolver` + `ExpandHome`, `DurationResolver`, `ByteSizeResolver`) or custom pure `ConfigResolver` policy; there is no automatic type detection, no global loader resolver/schema registry, and no raw-document normalization. Resolution runs after loader `!command` resolution in the startup validation pass and in both desired/effective reload validation passes before commit; any value error rejects the reload transaction value-free (or aborts startup) with the active snapshot, version, and pending set unchanged. Raw `ConfigDocument` / `ConfigSnapshot` access, `ConfigComparator`, restart declarations, reload outcomes, events, and snapshot pinning remain raw and I/O-free; typed values are never written back. Resolvers MUST NOT perform I/O, await, network access, shell/process execution, or ambient lookup, and `config_loader` remains schema-agnostic. `rcode-core` gains no dependency on `rcode-protocol`, any extension, preset, or shared component, no new `EngineBuilder` / `ConfigStore` service and no change to their existing signatures, and remains within `CORE-INV-01`'s non-test LOC ceiling. Checkpoint home resolution is strict at startup and desired/effective validation; a missing injected home rejects before commit while its raw lexical comparator stays I/O-free.

## Workspace & Dependency Policy

- **`CTR-INV-05` (Workspace Layout & Toolchain)**:
  - The workspace-root `rcode/Cargo.toml` `[workspace]` manages `core`, `build_support`, `protocol`, `checkpoint_support`, `extensions/*`, and `user_extensions/*`.
  - Each `presets/<name>/` is a standalone Cargo project outside the `rcode/Cargo.toml` `[workspace]` with its own `Cargo.toml` and `build.rs` invoking `rcode-build`.
  - Common third-party crate versions are centralized in `rcode/Cargo.toml` `[workspace.dependencies]`.
  - All crates target Rust edition `2021`. `rcode/rust-toolchain.toml` selects the `stable` channel (`channel = "stable"`) instead of pinning one exact toolchain, and the minimum supported Rust version `1.99` is declared once via Cargo `rust-version` in `rcode/Cargo.toml` `[workspace.package]`; workspace members inherit that workspace minimum, while standalone `presets/<name>/` projects declare their own `rust-version`. `rust-version` is a minimum compiler requirement, not a major-version upper bound, so any newer stable toolchain remains valid.
- **`CTR-INV-06` (Crate Naming, Static TLS, Logging, & Secret Redaction)**:
  - Official package mapping:
    - `core/` → `rcode-core`
    - `build_support/` → `rcode-build`
    - `protocol/` → `rcode-protocol`
    - `checkpoint_support/` → `rcode-checkpoint-support` (root-level shared component: may implement `Extension` but has no `[package.metadata.rcode]`, is never discovered by `rcode-build`, and is registered explicitly by the composition)
    - `extensions/agent_runtime/` → `rcode-agent-runtime`
    - `extensions/session_store/` → `rcode-session-store`
    - `extensions/llm_providers/` → `rcode-llm-providers`
    - `extensions/tool_runtime/` → `rcode-tool-runtime`
    - `extensions/config_loader/` → `rcode-config-loader`
    - `extensions/frontend_cli/` → `rcode-frontend-cli`
    - `extensions/frontend_daemon/` → `rcode-frontend-daemon`
    - `extensions/observability/` → `rcode-observability`
  - All HTTP/TLS clients MUST use pure-Rust `rustls` (`default-features = false` on `reqwest` with `rustls-tls-webpki-roots` and the `ring` crypto provider rather than `aws-lc-rs`/CMake or system CA reliance) so static cross-platform and minimal-container binaries work out of the box; native OpenSSL (`openssl-sys`) and `native-tls` are strictly prohibited (`DIR-INV-03`, `DIR-EXC-03`).
  - Structured logging across the workspace uses the `tracing` facade; only `rcode-observability` or preset entrypoints install a global `tracing` subscriber.
  - API keys and credentials MUST use `secrecy::SecretString` or environment-variable references and MUST NEVER appear in `Debug`, `Display`, serialized config snapshots, event payloads, or logs. `ConfigSnapshot`'s `Debug` MUST hide the entire raw document (only `version`/`updated_at_ms` MAY remain), even though trusted extensions may explicitly read the raw `ConfigDocument` via `document()`/`raw_section()`; `ConfigValidationPayload`'s `Debug` MUST inherit that safe snapshot rendering. Raw credentials MUST NOT enter logs, events, or serialized snapshots. **Application-managed credentials** — secret material the application itself obtains from provider configuration, configuration documents, environment variables, or credential sources (for example provider API keys/tokens, authentication headers, and secret-bearing endpoint options) — MUST NOT be captured into checkpoints and MUST NOT enter manifests, logs, or errors; raw configuration documents and environment values are never checkpointed, logged, or published. That exclusion covers application-managed material only: checkpoint recovery preserves arbitrary user-authored messages/prompts, session metadata, and an enabled, successfully loaded file-backed CLI input history verbatim (`CTR-INV-08`), so a secret a user pasted into that content may persist in a checkpoint. Checkpoint capture is provenance-based — managed credential, configuration, and environment sources are never captured, and payload bytes are never scanned for or matched against managed secret values — not a guarantee that a secret's bytes can never occur anywhere in a checkpoint: user-authored content may contain the exact same byte sequence as a configured provider key and is still preserved verbatim. The system does not classify, scan for, or strip unknown secrets inside user-authored content, MUST NOT be specified or presented as providing such a guarantee, and leaves responsibility for authored content with its author. This boundary never relaxes the preexisting prohibitions: credentials, raw configuration/environment material, and payload bytes stay out of logs, events, serialized snapshots, errors, and `Debug`/`Display` output exactly as before, and core never logs, formats, or returns participant payload bytes (`CORE-INV-09`). Restart-required pending paths, `ConfigReloadOutcome`, and `config.restart_required` payloads carry only segment arrays, status, and versions — never configuration values. All `config.reload.failed` reasons MUST be value-free; comparator IDs and declared paths MAY appear, but raw documents, values, and credentials MUST NOT. `ConfigObserverPanicked` and `ConfigStore::terminal_error()` carry only the stable observer ID and committed version; panic payloads/messages and raw configuration values MUST NOT appear in errors, logs, events, or outcomes.

## Testing & Isolation Policy

- **`CTR-INV-07` (Deterministic, Isolated Unit Testing)**:
  - **Zero-Coupling Component Tests**: Every crate MUST be unit-testable in isolation without booting sibling extensions (`ARCH-INV-02`). Tests inject mock `LlmProvider`, `ToolExecutor`, `SessionStore`, `SubagentSpawner`, `MetricsReader`, `ConfigReloader`, or `CheckpointBackend` implementations into `Scope` via `Scope::new_root(...)` (`CORE-API-03`) or `EngineBuilder::new().register(...)`. An isolated `Engine` test MUST declare root checkpoint participation (`EngineBuilder::with_root_checkpoint_participation(CheckpointParticipation::Stateless)`) and register `rcode_core::InMemoryCheckpointBackend` explicitly on the root before `init` (`CORE-API-10`); neither is auto-installed, so a test that omits them proves the mandatory-backend failure rather than silently disabling checkpointing.
  - **No Global Process State Mutation**: Tests MUST NOT mutate process-wide environment variables (`std::env::set_var`/`remove_var`, which is `unsafe` in modern Rust and races under parallel `cargo test`), current working directory, or global stdin/stdout. Crates reading env vars or terminal streams MUST keep an injectable internal source (`env` lookup closure/map, `AsyncBufRead`/`AsyncWrite`) for deterministic tests.
  - **No Hardcoded Ports or Shared Temp Paths**: Network listener tests (daemon transports, mock HTTP/SSE servers) MUST bind ephemeral loopback ports (`127.0.0.1:0`) and read back the bound `SocketAddr`; filesystem tests MUST use unique per-test temporary directories (e.g., `tempfile::TempDir`).
  - **Pure-Logic + Thin Integration Split**: Heavy external/toolchain interactions (e.g., `cargo metadata` in `rcode-build`, filesystem watchers in `config_loader`, HTTP/SSE adapters in `llm_providers`) MUST separate pure transformation/parsing logic for fast deterministic unit tests from a minimal set of offline loopback/temp-dir integration tests (`*ACC-*`).
  - **No-Sleep Async Synchronization**: Async tests MUST synchronize on `EventBus` envelopes, channels, `Notify`, or `CancellationToken` rather than arbitrary `tokio::time::sleep` delays (except explicit timeout/debounce tests with tight bounded durations).
  - **Global Tracing Safety**: Any code installing a global `tracing` subscriber MUST use `try_init()` so parallel unit tests never panic on duplicate subscriber initialization.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `CTR-DEC-01` | Structured `CoreError` (`thiserror`) covering lifecycle, service, hook/event/state type safety, limits, timeout, and config reload | `anyhow::Error` in library contracts | Enables deterministic matching and clean error classification across extensions and hooks. |
| `CTR-DEC-02` | Compile-time typed `StateKey<T>`, `HookKey<P>` (with `HookOutcome` & `HookErrorPolicy`), and `EventTopic<T>` (with `DeliveryMode`) | Untyped string topics/hooks; boolean/unit-only hooks; core string-matching `"cli.on_session_end"` | Eliminates runtime topic/hook payload mismatches, supports legitimate short-circuiting without fake errors, isolates faulty observer hooks, and keeps `rcode-core` domain-free. |
| `CTR-DEC-03` | Separate `Services` (read-only `TypeId` capabilities) from scoped mutable `State` with `Single-Writer` + atomic `update_local` | Single flat mutable `Context` KV map | Prevents accidental runtime overwriting of shared registries and eliminates read-clone-write races under concurrent sessions and subagents. |
| `CTR-DEC-04` | Dual delivery modes (`Reliable` backpressure vs. `Broadcast` `Arc<T>`) + `ScopeFilter` routing on `EventBus` | Single `tokio::broadcast` channel for everything | Prevents silent dropping of critical turn/tool/subagent state transitions while keeping high-frequency streaming deltas non-blocking and scope-isolated. |
| `CTR-DEC-05` | Startup-frozen core restart-required path registry with pure per-path semantic comparators and stable IDs + dual desired/effective `config.validate` passes + raw-subtree atomic partial apply with per-turn snapshot pinning and value-free `config.restart_required` notification | Unvalidated hot swap; whole-config restart-only behavior; rejecting every reload that touches a restart-only field; raw-only restart comparison without schema/default normalization; enforcing markers only in `config_loader`; value-bearing restart events | Guarantees zero torn turns, applies all safe raw changes immediately (including representation-only changes at semantically equivalent restart paths), and gives every reload producer one core-owned restart signal with stable pending/version semantics without leaking configuration values. |
| `CTR-DEC-06` | `tracing` facade across workspace + `rustls` everywhere + `secrecy` redaction | `log` crate; `native-tls`/OpenSSL; plaintext `String` keys | Enables dynamic log-level reloading in `rcode-observability`, static cross-platform release builds, and defense-in-depth secret safety. |
| `CTR-DEC-07` | Execute tool batches directly via `dyn ToolExecutor` service under caller's `&Scope` while keeping `tool.batch.*` as observational `Broadcast` events | Route tool execution asynchronously through `EventBus` without `Scope` handles | Preserves exact caller `Turn Scope` / `AgentContext Scope` (narrowed `WorkspacePolicy`, `allowed_tools`, turn `CancellationToken`, subagent parent ancestry) with zero `batch_id` race or scope-retention leaks. |
| `CTR-DEC-08` | Decentralize new feature-domain hooks/topics/state keys/services into thin `*-contract` crates (`CTR-API-04`) and add `extra` extension maps on core DTOs | Centralize every future feature's keys inside `contracts.spec.md` and `rcode-protocol` | Eliminates the need to edit `protocol/` or `contracts.spec.md` when introducing new features or hooks targeting them (`DIR-INV-04`). |
| `CTR-DEC-09` | Provide `HOOK_SIGNAL_INTERRUPT` in `rcode-core` for cooperative `SIGINT` handling and `EventBus::subscribe_observer` for non-blocking observation | Let `main.rs` and `frontend_cli` race on `SIGINT`; let observers backpressure `Reliable` channels | Eliminates process-wide `Ctrl+C` races while keeping `rcode-core` domain-free, and guarantees read-only observers can never stall producers (`DIR-INV-02`). |
| `CTR-DEC-10` | Codify workspace-wide unit test isolation rules (`CTR-INV-07`), standalone `Scope::new_root`, and ephemeral `port: 0` daemon binding | Rely on ad-hoc test helpers, global env mutation, or fixed test ports | Prevents parallel `cargo test` flakes, eliminates `unsafe std::env::set_var` races, and lets every extension verify its `ACC` criteria offline and deterministically. |
| `CTR-DEC-11` | Startup-frozen synchronous config commit observers under unique stable IDs + a separate `std` commit gate with a gated synchronous `ConfigStore::admit` API + a committed-version-specific terminal latch (`ConfigObserverPanicked`) that preserves the commit, force-cancels the invoking root work token before gate release, publishes normal value-free events, and is surfaced by the Engine | Async post-publication observers; gating ordinary snapshot reads; exposing the store/scope to callbacks; propagating panic payloads or emitting `config.reload.failed` for a committed transaction; rolling back the committed snapshot/pending set | Gives derived-state consumers (notably daemon rate/transport caches under `DMN-API-04`) a single linearization point against commits without slowing normal reads, and turns an observer panic into a deterministic terminal restart signal rather than a torn commit, a silent `Ok`, or a misreported rejection. |
| `CTR-DEC-12` | Core-orchestrated checkpoint lifecycle over a singular generic `dyn CheckpointBackend`: required participant declarations, separate graceful shutdown-intent vs. forced work-cancellation tokens, trusted three-phase quiescence (prompt external seal, producer drain with internal admission still open, internal seal plus observer drain), a dedicated preparation timeout, all-prepare-then-all-apply restore before admission, one fail-closed newest-generation load, and one non-cancellable atomic commit | Checkpoint I/O in core; auto-registered backends; a single conflated root cancellation; capture before drain; timeout/retry/race around commit; progressive restore or admission before restore completes; falling back to older generations; a kernel-enforced bus drain barrier or unbounded yield-until-quiet polling | One domain-free, I/O-free core contract that every composition and test can implement, with a clean separation between graceful drain and destructive cancellation and a single durable publication boundary that crashes and failures cannot partially expose. |
| `CTR-DEC-13` | A domain-free `rcode-core` configuration value contract with immutable injected `ConfigResolutionContext`, owner-static opt-in, built-in `PathResolver` + `ExpandHome`, `DurationResolver`, `ByteSizeResolver`, custom pure `ConfigResolver`s, and value-free `ConfigValueError`s; raw snapshots/comparators/events and loader schema-agnosticism unchanged | Loader-owned schema/type registry; automatic type detection from JSON shape; global raw-document normalization; protocol-owned value types; per-extension duplicated parsers; I/O/async/network/shell resolvers | Gives every config owner consistent typed semantics and exact checked conversions while preserving the zero-torn reload, raw restart comparator, and turn-pinning contracts and keeping `rcode-core` domain-free. |
