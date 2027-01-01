# Skills Contract Specification (`rcode-skills-contract`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `SKC`

## Purpose

Define the pure, zero-I/O shared contract for scoped skill discovery, trust gating, lazy content access, explicit activation/revocation, config-matched generation publication, canonical metadata character accounting, and trusted-session skill permission inheritance (`DIR-INV-01..02`, `DIR-INV-04`, `CTR-API-04`, `CCT-INV-01..04`, `ARCH-DEC-09`). Independent extensions (including `rcode-skills`, `agent_runtime`, frontends, and user extensions) interoperate through this contract without sibling crate dependencies or edits to `core/` or `contracts/protocol/`.

## Responsibilities

- Define validated skill identifiers, versions, source descriptors, metadata DTOs, and omission diagnostics without eagerly carrying skill bodies.
- Define the canonical root `SkillRegistry` service for generation-fenced source registration, deterministic deduplication/conflict handling, trust/scope filtering, lazy asynchronous content resolution, and exact rendered-character budgeting.
- Define the canonical `{items, omitted}` JSON shape and exact rendered-character accounting rules; all budgets count Unicode scalar values after JSON escaping, framing, and omission diagnostics. The contract exposes no public rendering helper API.
- Define the optional narrow-only `SkillTrustGate` service boundary separating trusted sources from untrusted or revoked declarations (`tasks.md` `S03`, `C54–C55`).
- Define the root `SkillActivationService` boundary and typed `skills.*` scoped `StateKey<T>` constants (`SkillScopePolicy`, `SkillActivations`), `EventTopic<T>` constants, and `HookKey<P>` gatekeeper hook for explicit activation/revocation and trusted-session skill permission inheritance (`S06–S07`).
- Perform zero I/O, zero filesystem access, zero configuration registration, and zero prompt/VFS route or provider registration.

## Public Contract

### `SKC-API-01`: Identifiers, Sources, & Skill Metadata DTOs

| Type | Fields / Variants | Rules |
| :--- | :--- | :--- |
| `SkillId` | Opaque `String` newtype | Validated by `SkillId::new(raw: impl Into<String>) -> CoreResult<Self>`: length `1..=64` ASCII bytes matching `^[a-z0-9][a-z0-9_-]*$` (reusable exact token per `CTR-INV-12`). Value-free error on violation. |
| `SkillSourceId` | Opaque `String` newtype | Same ASCII grammar (`1..=64` bytes, `^[a-z0-9][a-z0-9_-]*$`). Stable identity of a declaring source (for example `config`, an extension ID, or a user source). |
| `SkillVersion` | Opaque `String` newtype | Nonempty equality/revision token (`1..=128` bytes, no control chars). Not ordered or parsed; change invalidates cached state (`S02`). It is declaration/config-derived, never recomputed from lazy resource bytes. |
| `SkillSourceKind` (enum) | `Inline`; `Extension` | Identifies declaration origin only; grants no trust or privilege by itself. |
| `SkillSourceRef` | `source_id: SkillSourceId`; `kind: SkillSourceKind`; `trusted_origin: bool`; `origin_label: Option<String>` | `origin_label` is optional non-secret display text (no raw filesystem paths, credentials, or user input). `trusted_origin` expresses declaration-owner trust eligibility established before metadata exposure; it is NEVER granted by `SkillTrustGate` and `false` is always untrusted. |
| `SkillVisibility` (enum) | `Listed`; `Hidden` | Default `Listed`. `Hidden` omits the entry from default catalog listings (`skill://index`) and blocks implicit activation; explicit activation requires `allow_hidden_activation = true`. |
| `SkillMetadata` | `id: SkillId`; `source: SkillSourceRef`; `version: SkillVersion`; `name: String`; `description: String`; `tags: Vec<String>`; `when_to_use: Option<String>`; `allowed_tools: Option<Vec<String>>`; `metadata: BTreeMap<String, String>`; `has_resources: bool`; `enabled: bool`; `visibility: SkillVisibility` | Carries metadata only — **never** the markdown body or resource bytes (`S04`). `name` and `description` are non-empty, display-safe text (bounded by the owning provider/catalog rendered-output budget). `allowed_tools` is advisory/narrowing metadata only and MUST NEVER widen `AgentContextState::allowed_tools` (`S06`). `metadata` holds non-secret string pairs only (`CTR-INV-06`). `has_resources` is declaration metadata only and MUST NOT be derived from or require filesystem inspection. |
| `SkillResourceKind` (enum) | `Meta`; `Body` | Identifies one locally served lazy skill artifact without exposing host paths. Auxiliary file resources are never loaded through `SkillContentProvider`; extensions forward them through the virtual-file layer with normal disk authorization and containment. |
| `SkillOmissionReason` (enum) | `BudgetExceeded`; `Untrusted`; `Revoked`; `OutOfScope`; `AmbiguousId`; `Disabled`; `Hidden`; `SourceUnavailable` | Fixed value-free diagnostic codes with stable lowercase `as_str()` spellings; never contain body text, secret values, or raw host paths. |
| `SkillOmissionDiagnostic` | `id: Option<SkillId>`; `source_id: Option<SkillSourceId>`; `reason: SkillOmissionReason` | Emitted deterministically ONLY for a disclosure-eligible entry omitted from a catalog listing (`BudgetExceeded`, `AmbiguousId`), with identifiers populated. Entries filtered by trust, scope, `Disabled`, or `Hidden` MUST NOT appear in `omitted` and expose no metadata or identifier (`SKC-INV-03`). |
| `SkillCatalogSnapshot` | `generation: u64`; `configured_char_budget: usize`; `entries: Vec<SkillMetadata>`; `omitted: Vec<SkillOmissionDiagnostic>` | Immutable accepted catalog projection; `configured_char_budget` is the configured rendered-output bound captured with the published source generation(s) for this snapshot (the tightest configured bound when multiple sources are published; `usize::MAX` when no source generation is published); `entries` sorted ascending by `(id, source.source_id)`; `omitted` sorted deterministically by `(reason.as_str(), id, source_id)` with absent identifiers ordered before present ones. Body-free. The owning publisher ensures one snapshot cannot mix entries, bodies, versions, or configured budgets from different accepted configuration versions. |
| `SkillContent` | `text: String`; `version: SkillVersion`; `media_type: &'static str` | Returned only by lazy `SkillContentProvider::load`; never stored inside `SkillCatalogSnapshot`. `version` is the entry/declaration `SkillVersion` under which the content is served; it is never derived from lazy resource bytes and no resource file version management or hashing exists. |

### `SKC-API-02`: Canonical Root `SkillRegistry`, Lazy Content Provider, & Rendered Budget

`SkillRegistry` is a single canonical root service (`Arc<SkillRegistry>`) obtained via `Scope::get_or_init_service(|| Arc::new(SkillRegistry::new()))` during `init` and MUST NOT be shadowed on child scopes (`CTR-API-01..02`, `CTR-API-04`). Registry locks are NEVER held while calling `SkillTrustGate` or `SkillContentProvider`. All registry operations are synchronous and zero-I/O.

```rust
// Spec: SKC-API-02
pub type SkillFuture<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

pub trait SkillContentProvider: Send + Sync + 'static {
    fn load<'a>(
        &'a self,
        scope: &'a Scope,
        entry: &'a SkillMetadata,
        resource: &'a SkillResourceKind,
    ) -> SkillFuture<'a, CoreResult<Option<SkillContent>>>;
}

pub struct SkillRegistry { /* opaque */ }
pub struct SkillRegistration { /* opaque, cloneable, registry- & source-bound */ }

impl SkillRegistry {
    pub fn new() -> Self;
    pub fn register_source(
        &self,
        source_id: SkillSourceId,
    ) -> CoreResult<SkillRegistration>;
    pub fn replace_source(
        &self,
        registration: &SkillRegistration,
        revision: u64,
        entries: Vec<SkillMetadata>,
        configured_char_budget: usize,
        provider: Arc<dyn SkillContentProvider>,
    ) -> CoreResult<()>;
    pub fn unregister_source(&self, registration: &SkillRegistration) -> CoreResult<()>;
    pub fn catalog(&self, scope: &Scope, caller_char_cap: Option<usize>) -> CoreResult<SkillCatalogSnapshot>;
    pub fn get_metadata(&self, scope: &Scope, id: &SkillId) -> CoreResult<Option<(u64, SkillMetadata)>>;
    pub async fn load_resource(
        &self,
        scope: &Scope,
        id: &SkillId,
        resource: &SkillResourceKind,
    ) -> CoreResult<Option<SkillContent>>;
}
```

- **Ownership & generation fencing**: `register_source` claims one unique `SkillSourceId` atomically and never overwrites an existing source; it publishes no metadata, configured budget, or provider before the first `replace_source`. `replace_source` accepts a strictly monotonic per-source `revision` independent of any configuration version (stale or non-increasing revisions fail without mutation), validates every entry's `source.source_id == registration.source_id`, rejects duplicate `SkillId` values within the same source atomically, and captures the complete metadata vector, configured rendered-output budget, and supplied immutable content provider together as one generation-bound immutable source generation and snapshot (readers never observe new metadata with the previous budget or provider, or old metadata with the new budget or provider); it advances the global catalog `generation` on effective change and drops retired entries/provider handles outside the registry lock. Dropping `SkillRegistration` does not unregister; only the matching live token can replace or unregister.
- **Deduplication & conflict resolution (`S02`)**: Identical `(source_id, id, version)` denotes one identity, not an immutable metadata or provider binding across newer accepted source generations. A newer generation may replace metadata and its provider even when the tuple is unchanged; the accepted catalog `generation` governs freshness and invalidates stale generation-pinned state. A changed `version` also invalidates prior state. Across distinct trusted, in-scope sources, duplicate bare `SkillId` values MUST NOT silently shadow one another: both conflicting entries are excluded from bare `id` lookup/load with `SkillOmissionReason::AmbiguousId` and `load_resource` / `get_metadata` fail closed with a value-free `CoreError::External` (`extension: "skills"`). Untrusted, revoked, disabled, or out-of-scope entries are filtered out *before* conflict detection so they can never override or poison a trusted identity (`S03`).
- **Canonical index rendering model**: The contract defines one compact UTF-8 JSON object `{"items":[...],"omitted":[...]}` with no insignificant whitespace. Every item object uses fixed key order `id`, `source_id`, `version`, `name`, `description`, `tags`, `when_to_use`, `allowed_tools`, `metadata`, `has_resources`, omitting only absent optional `when_to_use`/`allowed_tools`; `metadata` object keys sort ascending. Every diagnostic object uses fixed key order `id`, `source_id`, `reason`, omitting absent identifiers and using `SkillOmissionReason::as_str()`. Strings use RFC 8259 JSON escaping (short escapes for `"`/`\`/`\b`/`\f`/`\n`/`\r`/`\t`, `\u00XX` lowercase hex for other U+0000..U+001F controls, direct UTF-8 for all other Unicode). Exact character accounting includes this escaping, structural framing/punctuation, and all omission diagnostics. No public rendering helper API is exposed; implementations render privately to this exact canonical form.
- **Budgeting (`S04`)**: Each published source generation captures its configured rendered-output budget; `catalog` applies the tightest configured bound across published source generations (`usize::MAX` when no source generation is published), and a caller-supplied `caller_char_cap: Some(cap)` may only narrow that bound (`min(configured_char_budget, cap)`), never widen it. The returned snapshot exposes the configured bound captured by its accepted state; its `entries` and `omitted` reflect the effective bound. `catalog` enforces the effective bound on the exact Unicode scalar value count of the complete canonical `{items, omitted}` object using an internal pure-`std` serializer/cost calculation (no `serde_json` dependency and no public rendering API). It starts from all disclosure-eligible `Listed` enabled entries in ascending `(id, source_id)` order plus fixed `AmbiguousId` omission diagnostics for disclosure-eligible collisions, computes the complete object, and while it exceeds the effective bound moves the last included entry (deterministic descending order) to an omitted `BudgetExceeded` diagnostic and recomputes. Entries that do not fit are omitted whole without silently truncating descriptions. If the minimal envelope for the evaluated disclosure-eligible diagnostics cannot fit the effective bound, `catalog` fails closed with value-free `CoreError::LimitExceeded` rather than emitting an oversized projection. Unknown token cost stays unknown (never fabricated). The snapshot's `generation`, `configured_char_budget`, `entries`, and `omitted` always come from one accepted catalog state, so a generation is never rendered under a budget from a different source generation or accepted configuration version. Discovery and summary projections are independent of activation state and never consult `SKILLS_ACTIVATIONS`.
- **Global availability** (`DIR-INV-09`): `SkillRegistry` provides a config-owner publication operation that atomically commits the `skills.enabled` bit with the config-source generation. Default enabled. Independent source publications cannot override it. When disabled, `catalog` returns the empty budgeted envelope and `get_metadata` / `load_resource` return unavailable before source traversal, trust callbacks or loading. Preserve source registrations, activation history and existing trust policy. Recheck current availability with generation after asynchronous lookups; re-enable through the same publication path.
- **Trust & scope filtering before disclosure**: `catalog`, `get_metadata`, and `load_resource` evaluate `SkillTrustGate` (narrow-only) and caller scope policy before exposing any metadata, diagnostic, or bytes. A trust or scope failure leaves no entry, no identifier-bearing diagnostic, and no content; ambiguous collisions are computed only among disclosure-eligible entries. `SkillContentProvider` serves provider-owned `Meta`/`Body` artifacts only and MUST NOT perform host filesystem reads to serve auxiliary file resources.
- **Direct admission**: `get_metadata` returns the registry generation and eligible metadata from the same immutable snapshot, independently of catalog rendering limits. Recheck the generation after eligibility evaluation. Direct activation and virtual reads use this pair for every source, never a source-local revision. Reject a changed generation or authorization before committing an activation or releasing content, including after asynchronous work.
- **Errors**: Invalid IDs, duplicate sources, foreign/stale registration tokens, intra-source duplicate IDs, ambiguous cross-source lookups, and impossible rendered-budget bounds return value-free `CoreError::External { extension: "skills", .. }` or `CoreError::LimitExceeded` (`CTR-ERR-01`).

### `SKC-API-03`: Trust Gate Boundary (`SkillTrustGate`)

```rust
// Spec: SKC-API-03
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SkillTrustState {
    Trusted,
    Untrusted,
    Revoked,
}

pub trait SkillTrustGate: Send + Sync + 'static {
    fn check(&self, scope: &Scope, source: &SkillSourceRef) -> CoreResult<SkillTrustState>;
}
```

- `check` MUST be synchronous, deterministic, non-blocking, and zero-I/O (in-memory trust state only; no filesystem, environment, network, or clock access). Errors fail closed value-free.
- Registered optionally as root `Arc<dyn SkillTrustGate>`.
- **Gate narrows only**: admissibility always requires `source.trusted_origin == true`, which the declaring owner establishes before metadata exposure. A `SkillTrustGate` may only deny or revoke; `SkillTrustState::Trusted` can never upgrade `trusted_origin == false`.
- When a gate is registered, `SkillRegistry` consults it before exposing *any* entry in `catalog`, `get_metadata`, or `load_resource` (and before activation). `Trusted` is admissible only together with `trusted_origin == true`; `Untrusted` and `Revoked` omit entries with their respective `SkillOmissionReason` and no disclosure-eligible diagnostic, fail closed on direct load/activation, and cannot shadow a trusted identity.
- When no gate is registered, only entries with `source.trusted_origin == true` are admissible; `trusted_origin == false` defaults to `Untrusted` and exposes zero metadata, diagnostics, or content (`S03`, `C54–C55`).
- Revocation takes effect immediately on the next `catalog`, `get_metadata`, `load_resource`, or activation check without process restart. In-flight lazy content whose trust, scope, or accepted generation changes before return MUST be discarded and fail closed, never returning stale bytes.

### `SKC-API-04`: Scoped Access Policy, Explicit Activation/Revocation Service, & `StateKey<T>` Constants

| Type | Fields / Behavior | Rules |
| :--- | :--- | :--- |
| `SkillScopePolicy` | `allowed_ids: Option<BTreeSet<SkillId>>`; `denied_ids: BTreeSet<SkillId>`; `allow_hidden_activation: bool` (default `false`) | `allowed_ids: None` inherits the parent ceiling; `Some(set)` restricts to that exact set (`Some({})` denies all). `narrow(&self, requested: &SkillScopePolicy) -> SkillScopePolicy` computes the monotonic intersection: intersects `allowed_ids` (`None` yields to `Some`), unions `denied_ids`, and ANDs `allow_hidden_activation`. Cannot widen parent ceiling (`S07`). `permits(&self, id: &SkillId, hidden: bool) -> bool` checks `!denied && allowed_contains && (!hidden || allow_hidden_activation)`. An absent inherited `SKILLS_SCOPE_POLICY` is equivalent to the default policy (`allowed_ids: None`, empty `denied_ids`, `allow_hidden_activation: false`), which admits only trusted (`trusted_origin == true` plus gate-admissible) visible (`Listed`) skills; untrusted and `Hidden` skills remain denied. |
| `SkillActivationOrigin` (enum) | `ExplicitUser`; `ExplicitTool`; `HostConfigured` | No `ImplicitDiscovery` variant: merely discovered, listed, read, or loaded skills never activate (`S06`). |
| `SkillActivation` | `id: SkillId`; `source_id: SkillSourceId`; `version: SkillVersion`; `generation: u64`; `origin: SkillActivationOrigin`; `activated_at_ms: u64` | Provenance record pinned to the catalog `generation` and entry `version` at explicit activation; never grants or widens `AgentContextState::allowed_tools`. A stale/revoked/mismatched activation cannot inject content. |
| `SkillActivations` | Opaque ordered collection (`BTreeMap<SkillId, SkillActivation>`) | Immutable snapshot updated only by `rcode-skills`' `SkillActivationService` via `Scope::update_local` on the identified target AgentContext scope, never a Session scope without an agent identity. Exposes `get`, `iter`, `with_activated`, `without`. The owning activation service initializes the target scope's local `SKILLS_ACTIVATIONS` map to the empty `SkillActivations` via `Scope::update_local` before its first activation or revocation; readers use only that agent scope’s local map, treat absence as empty, and never initialize, mutate, inherit, or share another agent’s records or activation authority. |

**`SkillActivationService`** (root service trait; implemented and owned by `rcode-skills`):

```rust
// Spec: SKC-API-04
pub trait SkillActivationService: Send + Sync + 'static {
    fn activate<'a>(
        &'a self,
        scope: &'a Scope,
        id: &'a SkillId,
        origin: SkillActivationOrigin,
    ) -> SkillFuture<'a, CoreResult<SkillActivation>>;
    fn revoke<'a>(
        &'a self,
        scope: &'a Scope,
        id: &'a SkillId,
        reason: SkillOmissionReason,
    ) -> SkillFuture<'a, CoreResult<Option<SkillActivation>>>;
}
```

- Registered once as the canonical root `Arc<dyn SkillActivationService>` via `Scope::register_service::<dyn SkillActivationService>` by `rcode-skills` during `init`; never shadowed on a child `Scope`. Consumers resolve via `scope.require_service::<dyn SkillActivationService>()`. Calls before the initial catalog generation is published fail closed with value-free `CoreError::External { extension: "skills", .. }`.
- **Caller & ownership**: explicit callers are frontends/users (`ExplicitUser`), tools/extensions (`ExplicitTool`), or composition/runtime setup (`HostConfigured`). `rcode-skills` is the sole writer of `SKILLS_ACTIVATIONS` and sole publisher of `skills.activated` and `skills.revoked`; it invokes `hooks::SKILLS_BEFORE_ACTIVATE` only inside `activate`.
- **`activate`**: passes the identified target AgentContext `scope`, not a Session scope without an agent identity; the service requires matching inherited `SESSION_META`/`AGENT_CONTEXT` identities (missing or inconsistent identity context fails closed value-free). An absent inherited `SKILLS_SCOPE_POLICY` defaults to admitting only trusted visible (`Listed`) skills; an inconsistent policy context fails closed. It resolves the target against the current accepted catalog generation and requires: unique non-`AmbiguousId` metadata, `enabled`, `trusted_origin == true`, live `SkillTrustGate` admissibility (narrow-only), visibility/scope permission (`Hidden` requires `allow_hidden_activation == true`), and `skills.before_activate` passing (`ShortCircuit` denies cleanly). After the asynchronous hook returns success, it re-resolves the target against the current accepted generation and rechecks all authorization inputs (context identities, effective scope policy, generation/entry/version, `enabled`, `trusted_origin`, live `SkillTrustGate`, and visibility); any change or failure aborts with no mutation. On success it atomically records/replaces the activation with the current `generation`, `source_id`, `version`, `origin`, and timestamp via `Scope::update_local` (initializing the scope's local `SKILLS_ACTIVATIONS` map if absent), then publishes `skills.activated` (`Reliable`; notification failure never rolls back the recorded activation and is logged value-free). Activation never widens `AgentContextState::allowed_tools`.
- **`revoke`**: requires an identified target AgentContext `scope` with matching inherited `SESSION_META`/`AGENT_CONTEXT` identities, failing closed on missing or inconsistent identity, and explicitly clears only that agent’s matching activation from the target scope's `SKILLS_ACTIVATIONS` via `Scope::update_local`; returns `Ok(None)` when none was present without publishing, otherwise returns the removed record and publishes `skills.revoked` (`Reliable`, best-effort) with the fixed `reason`. Trust revocation, catalog retirement, and session policy changes are always enforced independently on reads and projections, so stale activations cannot inject content even before explicit clearing.
- **Reads never activate**: `catalog`, `get_metadata`, `load_resource`, `skill://` reads/commits/default actions, and `SkillUsage` rendering MUST NOT write `SKILLS_ACTIVATIONS`, invoke `skills.before_activate`, or publish `skills.activated`. Only `SkillActivationService::activate` activates. Discovery and metadata projections (`catalog`, `get_metadata`, and rendered `skill://index` output) are independent of activation state: they are computed from accepted metadata plus trust/scope checks only, never read or filter by `SKILLS_ACTIVATIONS`, and activation/revocation never changes their output. The `SkillUsage` fixed id-free `skill://index` read hint (`SKL-API-05`) is likewise independent of activation state and never enumerates catalog metadata, computes prompt omission diagnostics, or reads `SKILLS_ACTIVATIONS`.
- **Trusted-session inheritance**: All agents and child scopes in a trusted session inherit its effective `SKILLS_SCOPE_POLICY` unchanged, including `allow_hidden_activation`; a child, role, spawn request, or composition fork MUST NOT install a separate child override or narrow it. An absent inherited policy remains absent and admits only trusted visible (`Listed`) skills. The generic `SkillScopePolicy::narrow` API remains available for other legitimate scope-policy use; this session rule does not alter that API. Permission inheritance neither activates nor loads skills, grants tool permissions, nor shares activation records between scopes (`S07`).

| `keys` constant | Name | Value Type | Scope Level | Single Writer | Readers |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `SKILLS_SCOPE_POLICY` | `skills.scope_policy` | `SkillScopePolicy` | Root / Session (inherited unchanged by AgentContext) | trusted composition / session policy owner; no child or role override | `rcode-skills`, `agent_runtime`, user extensions |
| `SKILLS_ACTIVATIONS` | `skills.activations` | `Arc<SkillActivations>` | Identified AgentContext only (local; never inherited) | `rcode-skills` `SkillActivationService` via `Scope::update_local` | `rcode-skills`, `agent_runtime`, frontends, user extensions (target agent local map only) |

No additional global `StateKey<T>` values are defined by this feature.

### `SKC-API-05`: Namespaced Events & Hooks (`skills.*`)

| Constant | Name | Payload Type | Delivery / Policy | Description |
| :--- | :--- | :--- | :--- | :--- |
| `topics::SKILLS_CATALOG_UPDATED` | `skills.catalog.updated` | `SkillsCatalogUpdatedEvent { source_id: SkillSourceId, generation: u64, count: usize }` | `Broadcast` | Metadata-only notification after `replace_source` or `unregister_source` advances generation; a notification/hint only, never authoritative for config/catalog coherence, and never carries descriptions, paths, or bodies. |
| `topics::SKILLS_ACTIVATED` | `skills.activated` | `SkillActivatedEvent { session_id: SessionId, agent_id: AgentId, activation: SkillActivation }` | `Reliable` | Published only by `SkillActivationService::activate` after `SKILLS_BEFORE_ACTIVATE`, trust, and scope checks succeed for the identified agent; the event does not grant or share activation authority; no body text. |
| `topics::SKILLS_REVOKED` | `skills.revoked` | `SkillRevokedEvent { session_id: Option<SessionId>, source_id: Option<SkillSourceId>, skill_id: Option<SkillId>, reason: SkillOmissionReason }` | `Reliable` | Published only by `SkillActivationService` when an activation record is cleared (explicit revocation, or trust revocation/session policy change clearing an identified agent’s active skill); the existing payload does not identify an agent and is not activation authority; no body text or raw paths. |
| `hooks::SKILLS_BEFORE_ACTIVATE` | `skills.before_activate` | `SkillActivateHookPayload { session_id: SessionId, agent_id: AgentId, metadata: SkillMetadata, origin: SkillActivationOrigin, deny_reason: Option<String> }` | `FailFast` | Gatekeeper invoked only by `SkillActivationService::activate` before recording activation for the identified target agent; `HookOutcome::ShortCircuit` denies activation cleanly with no state mutation. Cannot bypass `SkillTrustGate` or `SkillScopePolicy`, cannot be triggered by reads, and cannot widen `allowed_tools`. Activation reauthorizes after this asynchronous hook returns and before any state mutation. |

All constants use the `skills.` prefix (`CTR-API-04`), never colliding with `config.*`, `signal.*`, `session.*`, `agent.*`, `llm.*`, `tool.*`, or `frontend.*`. This contract adds no other global keys, topics, or hooks.

## Invariants

- **`SKC-INV-01` (Zero-I/O Contract Purity)**: This crate defines types, traits, keys, hooks, topics, and pure in-memory registry/policy/budget logic only; zero filesystem, network, clock, async runtime, or extension implementation (`CCT-INV-03`, `CTR-API-04`).
- **`SKC-INV-02` (Deterministic Identity & No Silent Shadowing)**: Same `(source_id, id, version)` denotes one identity; a newer accepted generation may replace metadata and provider without changing that tuple, and generation-pinned state becomes stale; changed `version` also invalidates; conflicting bare `SkillId` across distinct trusted, disclosure-eligible sources fails closed as `AmbiguousId` instead of silently shadowing (`S02`).
- **`SKC-INV-03` (Trust Precedes Disclosure & Gate Narrows Only)**: Admissibility requires owner-established `trusted_origin`; `SkillTrustGate` may only deny/revoke and can never grant trust. Untrusted, revoked, or out-of-scope sources expose zero metadata, identifiers, diagnostics, or content and cannot shadow or collide with trusted identities (`S03`, `C54–C55`). Revocation is immediate and stale bytes are discarded.
- **`SKC-INV-04` (Monotonic Scope, Explicit Activation Only, & Unchanged Tool Permissions)**: `SkillScopePolicy::narrow` never widens parent ceilings; empty intersection denies everything; trusted-session children inherit the effective skill policy unchanged, including hidden permission, without role or child overrides or activation-record sharing. Absent `SKILLS_SCOPE_POLICY` admits only trusted visible (`Listed`) skills; activation reauthorizes after the asynchronous activation hook before mutation. Reads never activate; activation occurs only through `SkillActivationService` and never modifies or widens `AgentContextState::allowed_tools` (`S06–S07`). Stale/revoked activations cannot inject content.
- **`SKC-INV-05` (Lazy Bodies & Secret-Free Surfaces)**: Catalog snapshots, rendered indexes, events, hooks, and diagnostics never carry skill markdown bodies, resource bytes, credentials, or raw host paths (`CTR-INV-06`, `S04`).
- **`SKC-INV-06` (Read-Only Content Semantics)**: `SkillContentProvider` defines read-only lazy metadata/body loading only; no write, edit, delete, move, script-execution, host-file-read, or resource-version-management API exists (`DIR-EXC-03`, `S05`).
- **`SKC-INV-07` (Rendered Output Bound)**: Budgeted catalogs enforce one canonical `{items, omitted}` character model counting Unicode scalar values after JSON escaping, framing, and omission diagnostics; entries are omitted whole and descriptions are never truncated. No public rendering helper API is added.

## What It MUST NOT Do

- **`SKC-EXC-01`**: MUST NOT perform I/O, spawn tasks, read config/env/files, or implement `rcode_core::Extension` (`CCT-INV-03`).
- **`SKC-EXC-02`**: MUST NOT declare `[package.metadata.rcode]` or participate in `rcode-build` extension discovery (`CTR-API-04`, `CCT-INV-03`).
- **`SKC-EXC-03`**: MUST NOT depend on any crate under `extensions/`, `user_extensions/`, `presets/`, `build_support/`, or any third-party crate beyond `rcode-core`, `rcode-protocol`, and `std` (`CTR-API-04`, `ARCH-INV-02`).
- **`SKC-EXC-04`**: MUST NOT register `skill://` VFS handlers, `SystemPromptProvider`s, or slash commands; those belong to implementing extensions (`rcode-skills`). It also MUST NOT add a public canonical rendering helper API (internal pure-`std` budgeting is permitted) or a host-file-content provider API.
- **`SKC-EXC-05`**: MUST NOT encode hidden anti-user directives or turn untrusted skill content into trusted instructions (`DIR-INV-07`).
- **`SKC-EXC-06`**: MUST NOT let reads or metadata projections mutate `SKILLS_ACTIVATIONS`, fire activation hooks, or publish activation events, and MUST NOT let `SkillTrustGate` grant trust beyond owner-established eligibility. Discovery and summary projections remain independent of activation state.

## Dependencies & Configuration

- **Crate Dependencies**: `rcode-core`, `rcode-protocol`, and `std` only. `SkillContentProvider` and `SkillActivationService` use the boxed pinned future alias `SkillFuture<'a, T>` (`std::pin::Pin` + `std::future::Future`, matching `VLT-API-01` in `rcode/contracts/vault/spec.md`) so zero extra crate dependency is introduced. Rendered-budget accounting uses `std` only (no `serde`/`serde_json`).
- **Placement**: `rcode/contracts/skills/`, package name `rcode-skills-contract` (`CCT-INV-01..02`). Enters the root workspace automatically only when an in-workspace consumer (such as `rcode-skills`) declares a path dependency (`CTR-INV-05`, `CCT-INV-03`).
- **Configuration**: None.

## Acceptance / Verification

- **`SKC-ACC-01`**: `SkillId` and `SkillSourceId` accept valid `^[a-z0-9][a-z0-9_-]*$` (`1..=64` bytes) and reject empty, uppercase, dot, slash, backslash, whitespace, control, and overlong values with value-free errors (`CTR-INV-12`). `SkillOmissionReason::as_str` spellings are stable and value-free.
- **`SKC-ACC-02`**: Isolated unit tests (`CTR-INV-07`, `CCT-INV-04`) verify `SkillRegistry::register_source`, duplicate-source rejection, stale/foreign token rejection, independent monotonic per-source `replace_source` revisions (stale or non-increasing revisions fail without mutation; revisions are independent of config versions), single identity for `(source_id, id, version)`, replacement of metadata and provider in a newer accepted generation with the same tuple, stale-generation rejection, invalidation on changed `version`, intra-source duplicate rejection, cross-source `AmbiguousId` fail-closed behavior, atomic immutable snapshot publication (`replace_source` publishes metadata, configured budget, and the supplied content provider together in one atomic generation transition, with the snapshot returning the captured configured bound), and handle drop outside registry lock. The crate exposes no public canonical rendering helper API.
- **`SKC-ACC-03`**: With a mock `SkillTrustGate`, `Trusted` cannot upgrade `trusted_origin == false`; `Untrusted` and `Revoked` entries expose no entry and no identifier-bearing omission diagnostic, fail closed on `get_metadata`/`load_resource`, and cannot collide with or shadow a trusted entry carrying the same `SkillId`; with no `SkillTrustGate`, `trusted_origin == false` entries are treated as `Untrusted`. Gate checks are synchronous and zero-I/O; revocation is immediate and an in-flight load whose trust/scope/generation changed before return is discarded.
- **`SKC-ACC-04`**: `catalog` enforces the effective bound against the exact canonical `{items, omitted}` JSON scalar value count; each published source generation captures its configured rendered-output budget together with metadata and provider and the returned snapshot reports that configured bound, while a caller-supplied cap may only narrow it (a larger caller cap leaves the configured bound unchanged and never widens it). Fixtures with quotes, backslashes, control characters, and non-ASCII descriptions show JSON escaping and framing affecting the budget; entries are included in deterministic ascending order and omitted whole as `BudgetExceeded` without truncating descriptions; fixed diagnostics are counted and an impossible minimal envelope returns value-free `LimitExceeded`; `Hidden` entries never appear in default listings and cannot activate when `allow_hidden_activation == false`. Tests compute the expected canonical JSON scalar counts independently.
- **`SKC-ACC-05`**: `SkillScopePolicy::narrow` enforces monotonic intersection across root → parent → child (empty intersection denies all; denied sets union; `allow_hidden_activation` ANDs). In a trusted session, parent and nested children inherit identical effective permissions including hidden permission, without child/role overrides or inheriting another agent’s activation records or authority; activation and revocation require an identified target AgentContext, reject missing or inconsistent identity, and access only its local activation map; absent `SKILLS_SCOPE_POLICY` admits only trusted visible (`Listed`) skills; post-hook reauthorization rejects trust/scope/generation changes without mutation; local `SKILLS_ACTIVATIONS` is initialized before first write. `SkillActivationService` is object-safe and declares only explicit `activate`/`revoke`; `SkillActivationOrigin` has no implicit variant; `SkillActivation` pins `generation` and `version`; `SKILLS_BEFORE_ACTIVATE` `ShortCircuit` prevents activation without modifying state; activation and reads leave `AgentContextState::allowed_tools` unchanged; `SkillActivations` is written only via `Scope::update_local` by the activation service.
- **`SKC-ACC-06`**: Package declares no `[package.metadata.rcode]`, zero I/O, zero `Extension` impl, and depends only on `rcode-core`, `rcode-protocol`, and `std` (using boxed pinned `SkillFuture<'a, T>` rather than `async-trait`). No `serde_json`, public rendering helper, or resource-version hashing API is present; `SkillContent.version` returns the entry version unchanged.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `SKC-DEC-01` | Standalone pure feature contract `rcode/contracts/skills/` (`rcode-skills-contract`) using `SkillFuture<'a, T>` (`std` only) | Place skill types in `rcode-protocol`; require `async-trait` or `serde` directly | Preserves `CCT-INV-01` base-protocol freeze, satisfies `CTR-API-04`'s strict dependency ceiling, and enables zero-coupling interop across `rcode-skills`, `agent_runtime`, frontends, and user extensions (`ARCH-DEC-09`, `DIR-INV-02/04`). |
| `SKC-DEC-02` | Fail-closed `AmbiguousId` on cross-source bare `SkillId` collision instead of silent last-writer-wins shadowing | Silent override by registration order or source priority | Prevents accidental or adversarial shadowing across extensions/configs while letting untrusted entries be filtered out prior to conflict detection (`S02–S03`). |
| `SKC-DEC-03` | Keep `SkillTrustGate` optional with fail-closed default (`trusted_origin == false` ⇒ `Untrusted` when absent), and make a registered gate narrow-only (`Trusted` never upgrades `trusted_origin == false`) | Default-trust all sources when no trust gate is composed; boolean gate that can grant trust | Keeps inline user-config skills usable while guaranteeing untrusted/revoked declarations stay blocked; gate remains a denial/revocation layer. |
| `SKC-DEC-04` | Keep `SkillScopePolicy` (`skills.scope_policy`) independent of `WorkspacePolicy.virtual_files`; trusted-session children inherit the same effective skill policy unchanged | Derive skill permissions from virtual-file policy; separate child or role skill ceilings | `WorkspacePolicy::narrow` preserves `virtual_files` unchanged (`PROTO-API-04`), so Skills enforces its own existing policy while trusted-session participants share the same skill permissions without adding child controls. |
| `SKC-DEC-05` | Explicit root `SkillActivationService` trait owned/implemented by `rcode-skills` as sole writer of `SKILLS_ACTIVATIONS` and publisher of `skills.activated`/`skills.revoked`; reads never activate; activations pin `generation` and `version` | Implicit activation on discovery/read; multiple writers to activation state; provenance without generation pin | Gives explicit activation/revocation one accountable owner, prevents read side effects or stale content injection, and preserves scope-isolated activation records without new global keys. |
| `SKC-DEC-06` | Define the canonical `{items, omitted}` character model inside `catalog` budgeting without exposing any public rendering helper API; capture configured rendered-output budget with metadata and provider in each source generation (returned in snapshot), let caller caps only narrow it, use independent monotonic source revisions, and never hash resource files | Raw field-length metadata cost; public serializer helpers in the contract; budget separate from source generation; resource content-hash versioning | Makes the registry budget equal the actual serialized output bound, guarantees same-generation budget coherence, and keeps the contract surface minimal without resource version management or hashing. |
