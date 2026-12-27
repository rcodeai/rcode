# Configuration Contract Specification (`rcode-config-contract`)

- **Status**: `Approved`
- **Tier**: `Component`
- **ID Prefix**: `CQC`

## Purpose

`rcode-config-contract` is the pure, explicitly composed boundary for owner-local typed configuration facts, declared dependencies, safe read-only presentation, and an optional caller-bound editor. It lets independent owners share final typed facts without making `rcode-core`, `rcode-config-loader`, or a shared runtime the owner of domain schemas or defaults (`DIR-INV-06`, `ARCH-INV-06`, `CTR-API-04..05`).

This contract uses existing owner registration in `Extension::init`, `HOOK_CONFIG_VALIDATE`, Core's restart freeze, and `post_init`; it adds no Core lifecycle or configuration-store behavior (`CORE-API-01..02`, `CORE-API-07`, `ARCH-DEC-04`).

## Responsibilities

- Define owner-static typed facts, defaults, validation inputs, dependency edges, restart metadata, disclosure policy, and separate persistence sensitivity.
- Bind only explicitly registered facts and validate the complete composition graph before evaluation.
- Give each callback only the exact candidate, its bound context, and its statically declared typed inputs.
- Define the canonical `config_contract.presentation` hook for safe owner-projected output.
- Define an optional object-safe `ConfigEditor` implemented by `rcode-config-loader` and consumed through the trusted shared configuration command and CLI reload hint.

## Public Contract

### `CQC-API-01`: Owner Declarations, Typed Facts, and Candidate Evaluation

Each owner registers one `OwnerDeclaration` and its statically selected fact producers during its existing `Extension::init`. The declaration identifies the owner and namespace, existing validator, field identities and exact paths, owner-specific absent/null/partial/unknown policies, final and optional default facts, apply timing, restart comparator, disclosure policy, and independent persistence sensitivity. It describes owner behavior; it is not a schema for deserializing, merging, defaulting, or applying raw documents. Owners retain their existing validator and decide candidate validity.

`FactKey<T>` is a stable namespaced semantic ID with one Rust type, never a config path or user-derived value. A producer is synchronous, deterministic, side-effect-free, and statically selected by its owner. It reads only declared raw fields—including every branch condition—from the exact supplied snapshot, uses its immutable producer-bound `ConfigResolutionContext`, and reads other owners' values only through declared typed inputs. It cannot substitute its context, read a different or scope-global snapshot, use ambient state, or read an undeclared fact. Its raw-field closure receives Core's document and exact static path for trusted owner code; CQC exposes no raw-value type or arbitrary path lookup.

| Policy type | Named variants |
| :--- | :--- |
| `SectionAbsent` | `Defaults`, `Empty`, `Reject`, `OwnerSpecific(&'static str)` |
| `SectionNull` | `TreatAsAbsent`, `Reject`, `OwnerSpecific(&'static str)` |
| `PartialSection` | `FillFieldDefaults`, `RequireComplete`, `OwnerSpecific(&'static str)` |
| `UnknownFields` | `Reject`, `Ignore`, `OwnerSpecific(&'static str)` |
| `FieldAbsent` | `Required`, `DefaultFact`, `Optional`, `OwnerSpecific(&'static str)` |
| `FieldNull` | `Reject`, `TreatAsAbsent`, `ExplicitNone`, `OwnerSpecific(&'static str)` |
| `DisclosurePolicy` | `Withhold`, `OwnerSafeProjection` |
| `PersistenceSensitivity` | `Ordinary`, `Sensitive`, `Credential` |
| `ApplyTiming` | `Immediate`, `NextUse`, `NextTurn`, `NewSession`, `Restart`, `OwnerDefined(&'static str)` |

`FieldKey` names one owner-declared field; `FieldPath` represents its exact static configuration path as static segments. `OwnerDeclaration.fields` contains `FieldDeclaration`s; each `FieldDeclaration.path` is the path for its `key`. Ownership is by that exact path, not a namespace or subtree prefix; duplicate exact paths are invalid. A field declaration also exposes `final_value`, optional `default_value`, `absent`, `null`, `apply`, optional `restart`, `disclosure`, and `persistence_sensitivity`. A `RestartDeclaration` contains `path`, stable non-empty `comparator_id`, and Core `ConfigComparator`. `OwnerDeclaration` contains `owner`, `namespace`, `validator_id`, section policies, and its fields.

The typed access boundary is:

```rust
impl Candidate<'_> {
    pub fn with_raw_field<R>(
        &self,
        field: &FieldKey,
        read: impl FnOnce(&rcode_core::ConfigDocument, &FieldPath) -> CoreResult<R>,
    ) -> CoreResult<R>;
    pub fn context(&self) -> &ConfigResolutionContext;
}

impl DeclaredInputs<'_> {
    pub fn get<T: Send + Sync + 'static>(&self, key: &FactKey<T>) -> CoreResult<Arc<T>>;
    pub fn optional<T: Send + Sync + 'static>(
        &self, key: &FactKey<T>,
    ) -> CoreResult<Option<Arc<T>>>;
}
pub type Compute<T> =
    for<'a> fn(&Candidate<'a>, &DeclaredInputs<'a>) -> CoreResult<T>;
```

`FactKey::new` and `FieldKey::new` accept static names; `FieldPath::new` accepts static path segments and `segments()` returns them. `InputDeclaration::{required, optional}` bind a typed key to an explicit edge policy; `FactDeclaration::new` binds a key, immutable context, raw-field and input declarations, and `Compute<T>`. `DeclaredInputs::get` accepts only a declared required edge; `optional` accepts only a declared optional edge. An optional missing producer yields `None`, never a business default. Wrong keys, types, or edge policies fail with value-free configuration errors.

`OwnerRegistration` is an opaque, registry-issued proof bound to exactly one `OwnerDeclaration` in exactly one `BindingRegistry`; an owner name or a registration from another registry is not a substitute. It is bound to that owner's declared fields and provides `register_fact`, `register_presentation`, and `evaluation(graph, snapshot)`. `OwnerEvaluation::get` returns only that owner's final/default facts. A composition obtains exactly one root `BindingRegistry` through existing `Services`; every owner registers directly during `init`, and registration is closed by contract once all `init` callbacks return. There is no inventory/linker/build-time discovery, owner-name lookup, second registry, Protocol registration, or new lifecycle signal.

Before any facts are evaluated, each owner validator calls read-only `BindingRegistry::verify()` in its existing `HOOK_CONFIG_VALIDATE` callback. Every verification checks the entire graph, including disconnected facts, and returns immutable `BindingGraph`; it does not mutate the registry or cache the graph. Graph errors are placed in the existing validation payload as a fixed value-free reason with stable IDs, then returned as `Ok(HookOutcome::ShortCircuit)`, which Core maps to `ConfigReloadRejected` for startup or reload. They are not hook errors and do not promise `CoreError::Config`.

| `BindingGraphErrorKind` variants |
| :--- |
| `InvalidDeclaration`, `DuplicateOwner`, `DuplicateField`, `DuplicateProducer`, `MissingRequiredProducer`, `TypeMismatch`, `DependencyCycle`, `DuplicatePresentationKey`, `DuplicatePresentationPath` |

Verification rejects invalid or duplicate owner/namespace/field declarations, duplicate exact paths or presentation identities, duplicate fact producers (including a second registration by the same owner), missing required producers, type mismatches, and cycles before any callback runs. For an identical invalid graph, kind and sorted owner/field/fact/presentation IDs are registration-order independent. Each `OwnerEvaluation` memoizes only within that exact candidate evaluation; it is discarded afterward and never keyed by version, hash, or reload event.

Core continues to own raw `ConfigDocument`/`ConfigSnapshot`, validation, restart comparators, effective-candidate derivation, outcomes/events, and snapshot pinning (`CORE-API-07`, `CTR-API-05`). Loader source selection, file/environment reads, merge precedence, and existing `!command` resolution remain in `config_loader::init` before validation (`CFG-API-01..02`). For reload, desired and raw-different effective candidates get separate evaluations; effective validation uses Core's restart-reverted candidate. A candidate's version is not its identity. Runtime consumers use the effective snapshot or their existing pinned snapshot, never a later active value.

### NewSession capture (`CQC-INV-90`)

The existing verified owner registry automatically includes every `NewSession` field, keyed by canonical qualified path. Each owner supplies a typed persistence projection and validates stored values. Evaluate against one supplied effective snapshot including owner defaults, never presentation rows or a raw document. Expose capture and typed, read-only session lookup through the config contract. No owner-specific logic in generic coordination or loader. `OwnerRegistration::register_session_field` binds a declared final fact to a safe encoder and stored-value validator. `BindingGraph::capture_session_settings` consumes an effective `Arc<ConfigSnapshot>` and returns `CoreResult<ConfigDocument>`. `BindingGraph::validate_session_settings` checks registered values while preserving unknown paths. `session_setting` reads a qualified path from that document, distinguishing absence and null. Encode segments without collisions. No Protocol or editor dependency required. No new discovery mechanism.

`BindingGraph::session_settings_complete` checks registered paths without evaluation. `capture_missing_session_settings` takes one effective snapshot and the existing document and returns only absent fields without evaluating present projections.

An owner may register a selection projection on a live field with `register_session_selection`. It binds the same verified final fact, dependency closure and stored-value validator as session fields, but encodes only the selected typed value at that qualified path. `capture_session_settings_with_selection` passes an explicit qualified path and borrowed string selection to that encoder only. Reject unknown selection paths, conflicting registrations and invalid selections atomically. Normal capture and missing-only initialization supply no selection, encoding an explicit absence. The source field retains its live apply policy; only its selection is immutable. No ambient selection or owner-specific input in the graph.


Only ordinary persistence-safe fields with safe declared dependencies may participate. Reject unclassified, sensitive, credential-bearing, incomplete or conflicting registrations and malformed stored values without disclosing contents. Distinguish missing keys from present empty or null values. Capture failure must not publish partial settings. Reject missing projections and secret-bearing composites. Trust the owner’s persistence classification, independently of presentation visibility. A resolved `!command` value follows exactly the same rules as any other input to that field. Do not inspect its source or infer sensitivity from its content. Capture validated domain values, never the raw configuration document. Snapshot storage and missing-only initialization follow `PROTO-API-06`.


Owners register restart paths/comparators through Core's existing startup-only API during `init`, confined to their namespace. They declare the full raw-input and dependency closure for restart-bound resources and must prove comparator equivalence preserves the actual resource's operation, not merely typed output. Dependencies that can change a restart-only resource must be covered by an equivalent restart path or rejected before activation. The config-loader file selector rejects trailing separators and final `/.` or `/..` before lexical comparison; equivalence for other spellings is unchanged. Only Core's actual comparison and pending-path set determine `pending`; typed desired facts never drive an active resource.

Configuration-dependent external resources activate only in existing `post_init`, after startup validation succeeds and Core freezes restart metadata. Registrations, source bootstrap, validators, comparators, and early service identities needed during initialization remain in `init`, including `agent_runtime`'s `SubagentSpawner`. No new Core phase or signature is introduced (`CORE-API-01..02`, `ARCH-DEC-04`).

### `CQC-API-02`: Safe Presentation and the Canonical Hook

The sole shared hook is `CONFIG_CONTRACT_PRESENTATION`, keyed by `config_contract.presentation` with `FailFast` policy. Owners register static `PresentationDeclaration`s and fixed callbacks during `init`. Each declaration names direct fact and raw-field roots, including branch conditions; every direct root must belong to that registering owner. A cross-owner fact is reachable only through an explicit required or optional typed graph edge, never as a direct root or by owner-name lookup; the verified closure may cross owners only through those edges. The target field and every field in the complete transitive raw-field closure must have a disclosure policy other than `Withhold`, or the presentation is invalid. Verified metadata supplies the complete fact, raw-field, and restart-path closure. This local hook is output-only—not validation, resolution, source ingress, save serialization, reload, or Core policy. Owner-declared configuration settings are public by default through their typed projections. Owners explicitly mark hidden fields or opaque subtrees, including members of nested tables, arrays and dynamic maps. Internal raw dependencies do not constitute additional settings. An explicit hide takes precedence over value disclosure. List protected names in private inspection by declaration, without reading their values or testing whether they are configured. For dynamic maps instantiate the schema under each independently authorized public identifier; opaque nodes terminate traversal. Never enumerate dynamic children for completion or callback lookup. Only the registering owner decides disclosure, including the public members of a typed collection at a static key. Shared configuration code MUST NOT hardcode visibility by field, path, name pattern, owner or domain. It enforces declarations and evidence uniformly. A projection may include explicitly approved dynamic identifiers and typed members, never arbitrary descendants; excluded members must not influence projected values or reveal their presence. An owner may instead declare a static member selection for one exact owned field with no fact roots. Validate literal object members, map-key or array-item iteration and scalar terminals as a closed tree. Dynamic keys are data only. Reject invalid or overlapping selections and access to independently withheld values; allow an isolated member-only declaration below its own internal withheld raw dependency. Only the matched owner and key may read the restricted typed tree after evidence admission; no access to enclosing raw data, unselected members or full-field facts through this projection.

| Surface | Observable contract |
| :--- | :--- |
| `PresentationKey` | Static `name` and exact `FieldPath`; `new`, `name()`, and `path()` |
| `PresentationDeclaration` | Optional static syntax hint set by owner builder; public `key`, `description: &'static str`, fact roots, and raw-field roots; `new` takes these in that order |
| `PresentationMetadata` | `key()`, `description() -> &'static str`, `fact_closure()`, `field_closure()`, `restart_paths()`; verified keys may carry an optional static input syntax hint: boolean, quoted string, finite string choices or arrays of those atoms. Validate display-safe unique choices. Hints do not authorize reads or writes. |
| `PresentationView` | `Effective`, `Pinned` |
| `PresentationRequest` | Public `view` and selected `metadata` |
| `Disclosure<T>` | `Known(T)`, `Withheld` |
| `SafeDisplayValue` | Owner-projected typed TOML display: strings (including paths and enums), booleans, numbers, arrays and inline tables retain type and escaping. Non-values use distinct, fixed, unquoted display markers. Expose `spans()` over `as_str()` with constructor-assigned roles for strings, booleans, numbers, inline keys and markers, including nested collection elements. Spans are ordered, nonoverlapping UTF-8 byte ranges of the escaped display text; gaps are punctuation or spacing. Preserve typed table entries and array children for borrowed traversal. Never parse free-form projection text to infer types. |
| `SourceFlags` | Public booleans `built_in_default`, `preset_default`, `file`, `preset_override`, `environment_override`, `extension_override`, `temporary_overlay`, `session_override`, `agent_override` |
| `PresentationRow` | Public `key`, `default: Disclosure<Option<SafeDisplayValue>>`, `effective: Disclosure<SafeDisplayValue>`, `apply: Disclosure<ApplyTiming>`, `pending` and `origin` as independently disclosed optional `SafeDisplayValue`s, `source: Disclosure<SourceFlags>` and separately proven auxiliary source flags bound to each returned auxiliary value |

Every presentation owner supplies concise, single-line, display-safe text explaining what its field controls. Graph verification rejects blank descriptions and control characters as `InvalidDeclaration`, without including the text in errors. A description is static metadata, independent of key identity and lookup order. It must not contain configured or default values, source details, user input, or secrets. Reading it never evaluates a fact or a presentation callback and never authorizes a row, even if a field is suggested for completion.

`DeclaredField` exposes its `key()` and `path()`. `EvidenceSet` provides `source(field)` and `pending()`. `FieldSourceEvidence` carries public `path` and `source`. `PendingObservation::from_core_admission` binds a selected `Arc<ConfigSnapshot>` to paths sampled under Core admission. `PresentationEvidence::{from_exact_view, unknown}` and `PresentationInput::from_selected_view` bind evidence to one selected view. `ConfigPresentationPayload` is an owner-proven projection for exactly one selected key, carrying that key's request, input, verified closure, and evidence. It provides `new`, `request`, per-key `evaluation(&owner, &key, &fact)`, `evidence`, and `push(&owner, row)`; evaluation and push require the same registry-issued `OwnerRegistration` proof for the key's owner. It has no public `dispatch` or `rows`; pushing stages a row only inside the batch.

`PresentationBatch` is the canonical hook payload and sole output gate:

```rust
impl PresentationBatch {
    pub fn new(
        entries: Vec<(PresentationRequest, PresentationInput)>,
        graph: BindingGraph,
    ) -> CoreResult<Self>;
    pub fn for_owner(
        &mut self,
        owner: &OwnerRegistration,
        project: impl FnMut(&mut ConfigPresentationPayload) -> CoreResult<()>,
    ) -> CoreResult<()>;
    pub async fn dispatch(self, scope: &Scope) -> CoreResult<Vec<PresentationRow>>;
}
```

`new` rejects duplicate presentation identities, mixed snapshot identities, mixed views, or a request/input view mismatch. Every entry retains its own verified closure and evidence; one key's proof never authorizes another. Empty entries are valid. In canonical `Scope` order, `for_owner` visits only selected exact keys bound to that owner proof, in stable `(PresentationKey.name, PresentationKey.path)` order, invoking `project` once per key. Missing or unsafe per-key proof/evidence withholds only that key; an unmatched or foreign proof exposes no key. Projection errors or panics poison the batch. `dispatch` invokes the canonical hook once; successful `Continue` releases the staged zero-or-more rows, while `ShortCircuit` returns `Ok(Vec::new())` and invalidates the batch. Hook errors or a poisoned batch return `Err` without rows; unwind drops the batch and staged rows. No partial output is accessible.

Presentation input holds one selected snapshot and evidence for that exact view. Evidence is usable only when `Arc::ptr_eq` proves identity. Complete evidence for the key's entire verified closure is a gate: until it is present and checked, no fact is evaluated, no value is passed to a callback, and no row is constructed. Missing, mismatched, unknown, or ambiguous evidence withholds the affected projection except for independently attested source-free defaults. Loader creates Effective pending evidence only inside `ConfigStore::admit`, after proving that the selected `Arc` is the active snapshot and sampling Core's complete pending-path set there. A pinned view never borrows the active pending set; pending may be disclosed only with independent evidence proven for that exact pin. Callbacks receive neither the snapshot nor arbitrary raw access and must not perform a second `Scope` read.

Inspection filters verified metadata by complete decoded path segments, including the exact key and all registered descendants. Only the resulting exact keys enter dispatch. No aliases, arbitrary callback lookup or dynamic schema. Each fixed callback emits only for its declared key and owner. Loader dispatches one `PresentationBatch` through the canonical hook for all selected keys; only the batch's successful `Continue` releases rows. Duplicate keys/paths/rows fail deterministically, and any hook failure, short circuit, panic, or poison invalidates the whole batch. Plain and TUI render through this same hook and only the typed safe projection for the exact key.

Each projected view is disclosable only when complete transitive evidence covers every input affecting its value, default, apply/pending/source metadata, and every branch condition. Disclosure-sensitive (independent of persistence classification), executable, unknown, stale, or unproven inputs withhold the affected view; no value is evaluated or disclosed before that evidence is complete. Unknown or foreign reads are not evidence and cannot contribute a value; cross-owner reads are permitted only through explicit typed graph edges. Callbacks never substitute defaults or expose partial flags that reveal a hidden branch. Equal bytes do not prove provenance: `!command` output is not disclosable even when equal to a literal. Uncorrelated inputs, unknown field values, secrets, owner-withheld members, environment source names/contents, and unproven source evidence are withheld. For selected members, prove the approved membership, shape, order, ancestors, selected inputs and branch dependencies for each view independently. Excluded siblings do not participate in authorization, source flags or lower-value selection. Unsafe selected inputs or unproven structure withhold the affected view; an executable confined to an excluded member must not suppress a proven projection. Other declarations still require whole-field evidence.

Owners supply safe defaults and apply timing; CQC injects neither. `source` flags come only from matching value-free evidence. They must never be inferred, fabricated, or defaulted: missing evidence withholds the row rather than emitting `false` or empty flags. `source` contains only known value-free flags, never names, paths, or values. Without Loader, config-derived rows are withheld unless an owner proves they are independent of configuration inputs; the frontend never falls back to raw snapshots or synthesized defaults. `ConfigEditor::inspect` selects only the root Effective view. `pending` is the accepted desired value only for an admitted restart difference. `origin` is the next lower supplying layer below the active winner, omitting implicit built-in defaults and absent layers. Both are auxiliary projections attached to the admitted root, evaluated by the same owner and declared closure in the same batch against independently proven private views. Never substitute desired provenance for active evidence, skip an unsafe lower supplier, or execute commands. Distinguish proven absence from withheld values; expose no hidden branch condition. Inspection also lists unrecognized paths by name only from the admitted effective snapshot, never their values. This exception permits structural key traversal only, not exposing command-derived names, inspecting opaque subtrees, echoing user selectors or inferring secret presence. Keep array boundaries distinct from literal keys. Without an admitted snapshot only the static inventory is available. Metadata must belong to the verifying graph and exact owner/key; descriptions and hints are not evidence. Unproven auxiliary data never suppresses a proven effective value. Pinned views never borrow pending values. Capture one immutable accepted proof across all selected keys and views, even if a later transaction retains the same active snapshot. Expected typed-value rejection during auxiliary evaluation withholds only that projection; unexpected hook failures still invalidate the batch. Resolve accepted alternative raw representations through owner validation, never JSON-kind equality.

Without Loader an owner may attest a source-independent built-in default in the same selected, owner-proven batch, without evidence from actual configuration. A default-only projection supplies only that default and its registered key. Effective, apply, pending and source stay withheld; a conditional or unprovable default yields no row. This grants no fallback read, fact evaluation against unknown inputs or raw snapshot access.

### `CQC-API-03`: Optional `ConfigEditor` (feature `editor`)

`ConfigEditor` is an optional root service implemented by `rcode-config-loader`. The shared command implementation (`CCM-API-01..04`) consumes it on behalf of the CLI or a daemon connection (`DMN-API-03`); the CLI can also sample status for reload notices. No transport exposes the service directly. Loader owns source selection, overlays, TOML parsing/persistence, candidate construction, Core submission and save safety (`CFG-API-02..04`, `CFG-API-09`); the shared descriptor lives in `CMD-API-01`. Absence of Loader does not authorize reading the snapshot.

The service is object-safe and uses standard-library futures:

```rust
pub type EditorFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, EditorError>> + Send + 'a>>;

pub struct EditorReply<T> {
    pub operation_id: Option<rcode_protocol::OperationId>,
    pub outcome: Result<T, EditorError>,
}
pub type EditorMutationFuture<'a, T> =
    Pin<Box<dyn Future<Output = EditorReply<T>> + Send + 'a>>;

pub trait ConfigEditor: Send + Sync + 'static {
    fn inspect<'a>(&'a self, path: Option<String>) -> EditorFuture<'a, Inspection>;
    fn status<'a>(&'a self) -> EditorFuture<'a, EditorStatus>;
    fn complete_path<'a>(&'a self, prefix: &'a [String])
        -> EditorFuture<'a, Vec<SafePathCandidate>>;
    fn set<'a>(&'a self, path: String, raw_toml_value: String, source: OperationSource)
        -> EditorMutationFuture<'a, EditOutcome>;
    fn unset<'a>(&'a self, path: String, source: OperationSource)
        -> EditorMutationFuture<'a, EditOutcome>;
    fn save<'a>(&'a self, confirmation: Option<SaveConfirmation>, source: OperationSource)
        -> EditorMutationFuture<'a, SaveOutcome>;
```

| Surface | Observable variants and fields |
| :--- | :--- |
| `EditorError` | `InvalidPath`, `InvalidInput`, `ValidationRejected(ConfigDiagnostic)`, `SourceUnavailable`, `Conflict`, `InvalidConfirmation`, `SaveFailed`, `Cancelled`, `TerminalObserverPanic { observer_id: &'static str, effective_version: u64 }` |
| `OverrideHint` | `None`, `Present`, `Unknown` |
| `SaveStatus` | Public `unsaved_entries`, `saved_but_masked_entries` counts of visible names only and private-reply `unsaved_paths`, `saved_but_masked_paths` lists (`Vec<ConfigPath>`) |
| `EditorStatus` | Public `effective_version`, `pending_paths`, `override_hint`, `save` |
| `Inspection` | Public `rows: Vec<PresentationRow>` with a separate protected name inventory per `CQC-API-02` and `unavailable: Option<InspectionUnavailable>`; `InspectionUnavailable::{Unregistered, Withheld}` distinguishes missing owner metadata from unavailable evidence without guessing values |
| `SafePathCandidate` | Public `path: ConfigPath`, `key: PresentationKey`, optional `syntax`, `description: &'static str` |
| `SaveWarning` | `PlaintextCredential`, `PlaintextSensitiveValue`, `UnknownSetting`, `MaskedEntry`, `TargetMetadataChanged`, `ReplacedValueFormattingLoss` |
| `SaveOutcome` | `Saved { entry_count, saved_but_masked }`; `ConfirmationRequired { token, warnings, paths: Vec<ConfigPath>, masked_paths: Vec<ConfigPath> }`; `NoEntries` |
| `EditOutcome` | Public `reload: ConfigReloadOutcome` |

`SaveConfirmation` is opaque, private, non-`Clone`, and one-shot; `issue()` returns it with an opaque `SaveConfirmationKey` (`Clone + Eq + Hash`), and consuming it yields that key. Errors are value-free; `ValidationRejected` preserves the owner diagnostic from `CORE-API-07` and `TerminalObserverPanic` carries its stable observer ID and diagnostic effective version, which is never commit attribution.

The non-serializable `EditorReply` carries the owner-issued identity for admitted mutations, including admitted failures. Non-actions and preflight failures have `None`. Do not reconstruct an identity from presentation data or publish editor data as activity. This contract grants no completion authority.
`source: OperationSource` (the trusted `source_id`) on `set`, `unset`, and `save` is trusted invocation metadata supplied by the shared command from the active client instance; it is opaque, is not parsed or authorized by Loader, and MUST NOT be populated from command/RPC input. It is forwarded unchanged only to the corresponding Protocol `operation.message`. The Loader remains the operation-ID issuer and completion owner as specified by `CFG-API-09`; `EditorReply` retains its existing `operation_id` and `outcome` contents. The feedback message is a separate global safe summary, not an editor result or presentation receipt, and never contains editor rows, submitted values/paths, warnings, raw errors, or confirmation capabilities. This contract adds no `is_self` field or server-side viewer comparison.


Before every operation, including save, Loader checks Core's terminal latch. A latched `ConfigObserverPanicked` maps to `TerminalObserverPanic` and permanently disables editor/save. The shared editor path parser decodes TOML dotted keys; only show accepts one optional final separator outside quotes; parse failures are `InvalidPath`. A rejected validation leaves accepted overlay bookkeeping unchanged. Only the exact `propose_reload` call's `Ok(ConfigReloadOutcome)` authorizes updating that bookkeeping, regardless of outcome status or version. A latched observer panic may predate the current proposal and cannot attribute it; Loader preserves prior bookkeeping, claims neither success nor rollback, latches terminal state, and stops all editor operations. No version, snapshot comparison, or event proves the current call's result.

`inspect` selects the root Effective view and filters registered metadata by segment prefix before dispatch; unknown/unsafe paths return no value. Apply the selector to the name-only inventory too, without broadening dispatch. `status` exposes only Core's effective version and authorized pending paths, a display-time value-free Loader source-participation hint, and unsaved/saved-but-masked lists restricted to authorized public names; count only visible names, with a fixed marker independent of hidden membership; unknown provenance is `Unknown`, not `None`. `complete_path` returns only owner-declared safe static paths and keys with each exact key's verified description and optional static syntax hint, never actual values.

`set` accepts a raw path and one TOML value expression as strings; nested values introducing executable `!command` expressions are rejected. It submits one candidate through Core. `unset` removes only the selected temporary overlay entry, revealing the current lower-priority source; it is not a TOML deletion. Raw editor submissions, including malformed input, must not be echoed, logged or published. The originating frontend may retain the live draft and provide process-local recall of the full submission. Value-bearing edits and malformed or ambiguous editor input must never enter persistent input history or checkpoints. Only valid forms without a raw value argument may opt into durable history. A path-bearing form additionally requires an exact match of the decoded path to verified safe metadata; apply this restriction at admission and at file and checkpoint import. This does not authorize persisting any editor result, configuration source or confirmation capability.

`save` is one all-or-nothing plan for all accepted overlay entries. It writes only the active selected TOML file, never a pending desired path, creates no missing file, and has no fallback destination. It serializes only raw literal values explicitly submitted through `set`, never `!command`, environment, or source/effective-derived values. It never calls `propose_reload`, validates a candidate, resolves commands, changes effective snapshot/version/pending state, or emits reload events.

Persistence sensitivity is independent of presentation disclosure. Loader uses only `BindingRegistry::persistence_sensitivity(path)`; an unowned leaf is `UnknownSetting`. `Sensitive` and `Credential` require their plaintext warnings. `Ordinary` needs exact metadata proving every scalar leaf in the submitted TOML subtree is Ordinary; a table-root classification alone does not cover children. Arrays with nested containers or unclassifiable elements are not proven ordinary and require `UnknownSetting`. Loader traverses only TOML shape and exact paths, never scalar contents or inferred types. Any sensitive, credential, unknown, or incomplete subtree requires exact-plan plaintext warning and explicit user confirmation. Ordinary fields are not prohibited merely because presentation withholds them.

A warning-free first save may publish; otherwise it returns the plan's warnings and a one-shot token. Loader retains the immutable plan keyed by the token's `SaveConfirmationKey`; `save(Some(token))` consumes it and publishes that same plan without replanning. The plan binds active path identity, accepted source bytes, overlay generation/entries, mask decisions, target metadata observation, and staged output. Relevant changes invalidate it; stale/reused tokens fail with `InvalidConfirmation`. Confirmation cannot authorize partial publication, unsafe path/type races, or overwriting a byte change detected before publication.

The invoking frontend owns a separate continuation for each CLI instance or daemon connection. Only the original caller may consume its exact one-shot capability. Disconnect drops that caller's capability; no token is sent over RPC; `command.confirmation_ready` conveys delivery readiness only. A save always covers the entire accepted process overlay, not a client-local subset.

Saved-but-masked entries remain live and counted internally; only unmasked entries proven source-equivalent are removed. An editor result is not an activity/effect receipt: save results, versions, and reload status do not report runtime effects or substitute for a separate value-free operation-completion signal. Only authoritative owner events report runtime effects; CQC results do not become command-output receipts. Reload-notice `override_hint` is sampled when displayed: applicable preset-initial, environment, extension, or temporary override yields `Present`, none yields `None`, and unknown provenance yields `Unknown`; it contains no source names or values.
Admitted Loader editor mutations publish their one owner-authored Protocol `operation.message` as specified by `CFG-API-09`; the CQC direct reply remains private and its existing DTO contents do not become a global presentation. `inspect`, `status`, completion, previews, and pre-admission feedback remain private/direct only. No owner may derive or broadcast operation feedback by replaying CQC rows, `EditorReply`, versions, or Core configuration events.


### `CQC-API-04`: Owner-scoped extension overrides

Available without the editor feature. All extensions and user extensions can write in the asynchronous `CORE-API-01` preparation pass and retain their own runtime handle even if initially empty. No provider callbacks, implicit reads or extension-name arguments on the consumer API. Core supplies the owner; one extension cannot clear another's contributions through its handle. After initialization an owner may not change its raw contribution at frozen restart paths, including masked or conflicting changes, subtree replacement, removal and clear. Compare final per-owner state with its accepted contribution. Reject a runtime batch atomically with a value-free error. During a full reload retain that owner’s prior contribution, report the rejection and continue other owners and user sources (`CFG-API-10`).

```rust
/// Explicit immutable, raw source read; never routes through presentation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ConfigLayer { PresetDefaults, Toml, PresetInitial, Environment }
pub enum LowerSource { Layer(ConfigLayer), Mixed, Bootstrap }
pub struct LowerConfig { /* immutable, shared, no value-leaking Debug */ }
impl LowerConfig {
    pub fn for_source(ctx: &SourceContext<'_>) -> Option<Arc<Self>>;
    pub fn current(scope: &Scope) -> Option<Arc<Self>>;
    pub fn layer(&self, layer: ConfigLayer, path: &ConfigPath) -> Option<&ConfigValue>;
    pub fn merged(&self, path: &ConfigPath) -> Option<(&ConfigValue, LowerSource)>;
}
pub enum OverrideOp { Set(ConfigPath, ConfigValue), Remove(ConfigPath), Clear }
pub struct ConfigOverrides { /* cloneable, owner-bound runtime writer */ }
impl ConfigOverrides {
    pub fn for_source(ctx: &SourceContext<'_>) -> CoreResult<Self>;
    pub fn stage(ctx: &mut SourceContext<'_>, ops: Vec<OverrideOp>);
    pub async fn apply_batch(&self, ops: Vec<OverrideOp>) -> CoreResult<ConfigReloadOutcome>;
    pub async fn set(&self, path: ConfigPath, value: ConfigValue) -> CoreResult<ConfigReloadOutcome>;
    pub async fn remove(&self, path: ConfigPath) -> CoreResult<ConfigReloadOutcome>;
    pub async fn clear(&self) -> CoreResult<ConfigReloadOutcome>;
}
pub trait ConfigOverrideSink: Send + Sync {
    fn apply(&self, owner: &str, ops: Vec<OverrideOp>) -> BoxFuture<'_, CoreResult<ConfigReloadOutcome>>;
}
pub fn install_override_sink(scope: &Scope, sink: Weak<dyn ConfigOverrideSink>) -> CoreResult<()>;
```

`stage` appends a typed `Vec<OverrideOp>` to the current context. Multiple batches in a pass share one subsequent validation/commit and preserve their order. Preparation code must use this method instead of awaiting a re-entrant runtime submission. Runtime single-operation helpers use the same batch API. A private, per-root link binds the optional Loader sink once and weakly; a missing, unready or expired Loader cannot execute a runtime write. No values in Debug, diagnostics or completion notices. Loader owns all evaluation, transaction and persistence policy (`CFG-API-10`).

Explicit lower reads (`CQC-API-04`): `for_source` selects the same immutable raw view throughout the current preparation pass regardless of owner order. `current` selects that startup view during init and thereafter the latest accepted lower sources. No Loader means no view. Distinguish missing paths from present null. Single-layer lookup returns the original parsed, structured value, including hidden entries. Merged lookup uses Loader precedence and reports the winning layer, Mixed for multi-source objects, Bootstrap for selected path. Loader supplies the documents and provenance; CQC performs no selection, I/O, precedence calculation, or command evaluation. No Rust defaults, extension, temporary or session overrides. No output, debug, log, serialized receipt or event may disclose these private inputs.

## What It MUST NOT Do

- **`CQC-EXC-01`**: Create a central schema/default catalog, infer types, discover owners, normalize documents, or dispatch resolvers/callbacks by arbitrary paths. Graphs are explicit typed wiring; owners retain field policies and business defaults.
- **`CQC-EXC-02`**: Change Core, add a lifecycle phase/API, alter raw storage/comparators/pending/events/pinning, or turn the graph into a Core resolver/validator registry.
- **`CQC-EXC-03`**: Let callbacks perform I/O, await, access ambient state, mutate shared configuration, read undeclared facts, use a different candidate/pin, or cache by version across evaluations.
- **`CQC-EXC-04`**: Expose raw snapshots/values, secrets, command sources/results, unknown field values, or unproven branch/source evidence through presentation, editor responses, hooks, events, logs, or diagnostics. Private replies may name the canonical paths of the caller’s requested fields or process overlay entries, not their unverified values.
- **`CQC-EXC-05`**: Own source precedence, file/environment access, TOML persistence, save-target selection, overlay transaction state, or command grammar; these belong to Loader and the shared command contracts.

## Dependencies & Configuration

- **Runtime dependencies**: `rcode-core` and Rust `std`. Only the non-default `editor` feature enables editor types and adds optional `rcode-protocol` for `OperationId` and optional workspace `toml_edit` for dotted keys. No command contract, extension, preset or other third-party dependency. The declaration, graph, presentation and evidence APIs do not require `editor`.
- **Placement**: `rcode/contracts/config/`, package `rcode-config-contract`; pure contract only, with no `Extension`, I/O, or `[package.metadata.rcode]` (`CCT-INV-01..03`, `CTR-API-04`). Workspace membership occurs only when an existing workspace consumer adds it as a path dependency; no `contracts/*` glob, explicit member/exclude, or dummy crate.
- Config owners add a direct dependency. `rcode-checkpoint-support` uses the owner graph and presentation only (`CTR-API-04`, `ARCH-INV-02`). `agent_runtime`, `frontend_cli`, and `config_loader` may use `rcode-command-contract`; this crate does not.
- Core retains `ConfigResolutionContext`, raw documents/snapshots, validation, comparators, candidates, outcomes/events, and pins (`CORE-API-07`, `CTR-API-05`). Loader retains source precedence and persistence. Owner specs remain authoritative for defaults, accepted values, unknown-field behavior, and apply timing.
- This contract adds no configuration values, defaults, source layers, environment variables, or deployment settings.

## Acceptance / Verification

- **`CQC-ACC-01`**: Registration occurs only during existing `init` and closes by contract when all `init` calls return. Each `OwnerRegistration` is a registry-issued proof for one declaration and is not replaced by an owner name or a handle from another registry. Whole-graph read-only verification runs inside the existing validation hook before any fact evaluation; no Core hook is added.
- **`CQC-ACC-02`**: Verification checks all declarations and graph components, including unreachable facts, and rejects duplicates, missing required producers, type mismatches, and cycles before callbacks. Diagnostics are value-free, fixed-kind, stable-ID-sorted, and registration-order independent. Graph errors use `Ok(HookOutcome::ShortCircuit)` and map to `ConfigReloadRejected`, never a hook error or promised `CoreError::Config`.
- **`CQC-ACC-03`**: Producers use their own bound immutable context and declared typed inputs. `Candidate::with_raw_field` admits only a declared static `FieldKey` and lends Core's document plus exact `FieldPath` to trusted owner code; no raw-value type, arbitrary path, or resolver/callback dispatch is added.
- **`CQC-ACC-04`**: Repeated dependency reads within one `OwnerEvaluation` use its local memo. Desired and effective evaluations are separate even at equal Core versions; effective validation sees raw restart reversion. A later pinned evaluation sees its old snapshot after active config changes. Nothing crosses candidate, context, evaluation, or pin boundaries.
- **`CQC-ACC-05`**: Declarations reject empty/duplicate IDs, duplicate exact paths, missing final producers, invalid default references/comparator IDs, and incomplete dependency/restart closure. Parent namespaces are not field claims. Persistence sensitivity is exact and independent of disclosure; unknown leaves remain unowned. CQC neither supplies/applies defaults nor normalizes owner policies.
- **`CQC-ACC-06`**: Restart integration uses Core's existing comparators and actual pending set. Owners prove operational comparator equivalence for the resource. Config-loader rejects trailing separators and final `/.` or `/..` selector spellings before lexical comparison; all other accepted equivalence stays unchanged. Uncovered hot dependencies are rejected before activation.
- **`CQC-ACC-07`**: Registration, source bootstrap, and required early service identities remain in `init`; failed startup validation prevents config-dependent `post_init` activation and uses Core rollback. Source reads and command resolution are not claimed to follow validation. No Core phase or signature is added.
- **`CQC-ACC-08`**: Every per-key evaluation and row insertion uses the same registry-issued `OwnerRegistration` proof for that key's owner. Each key has its own verified closure and evidence bound to the batch's single selected snapshot by exact `Arc` identity and one view; no second `Scope` read is permitted. Complete evidence is checked before evaluating facts or passing values to callbacks; missing or unsafe proof/evidence withholds the affected projection for that key. Unknown, mismatched, foreign, or ambiguous evidence cannot contribute a value. Effective pending evidence comes from one Core admission; pinned pending is withheld unless independently proven for that exact pin. Sensitive, executable, unknown, branch, dependency, or source evidence withholds output. Literal and equal-byte `!command` output remain distinguishable; without Loader, config-derived rows are withheld.
- **`CQC-ACC-09`**: Before dispatch, Loader queries only registered safe metadata by exact `ConfigPath`, yielding exact keys and a separate complete fact/raw-field/restart closure for each. Targets and closure fields with `Withhold` are invalid; direct roots belong to the registering owner, and cross-owner reads require explicit typed graph edges. One `PresentationBatch` carries all selected entries and invokes the canonical hook once, including when no key is selected. Owner callbacks follow deterministic `Scope` order; keys for each owner are visited in stable exact-key order. Only successful `Continue` releases zero or more rows. Short-circuit, hook failure, panic, or poison invalidates the whole batch and exposes no partial output. `ConfigPresentationPayload` has no public dispatch or partial-row getter. Unknown or ambiguous matches yield no values. Test quoted dots, segment boundaries, trailing separators, protected inventory independence, auxiliary-view isolation and typed TOML literals. Duplicate metadata/rows fail deterministically.
  - Verify that metadata and completion preserve the exact owner's field description, that blank and control-bearing text is rejected, and that the metadata neither changes key identity nor bypasses row evidence requirements.
- **`CQC-ACC-10`**: With Loader, exactly one optional root `dyn ConfigEditor` is registered and callers share its command projection; without Loader it is absent. Inspection/status expose only safe rows, effective version, actual pending paths, value-free override hint, and aggregate unsaved/saved-but-masked counts. Verify exact admission IDs on success and failure, no identity for reads, warnings or preflight failures, and connection-local one-shot confirmation.
- **`CQC-ACC-11`**: Every editor operation preflights Core's terminal latch; only the exact call's `Ok(ConfigReloadOutcome)` authorizes bookkeeping. An unattributed `ConfigObserverPanicked` preserves prior bookkeeping, is not inferred from versions/events, latches terminal state, and disables editor/save.
- **`CQC-ACC-12`**: Save atomically covers all accepted overlay entries and serializes only submitted raw literals—not command/environment/source-derived values. Sensitive/credential, unknown, and not-wholly-ordinary subtrees need exact-plan plaintext warning and confirmation. The one-shot token identifies a Loader-retained immutable plan and cannot replan; stale/reused tokens fail. Detected byte changes conflict, but the documented last-check-to-rename race remains.
- **`CQC-ACC-13`**: At notice display time, applicable preset-initial, environment, extension, or temporary overrides yield only `Present`; none yields `None`; uncorrelated/unknown provenance yields `Unknown`. No source value or name is returned.
- **`CQC-ACC-14`**: Editor outcomes and versions are not activity/effect receipts. Runtime effects are reported only through authoritative owner events; CQC creates no command-output receipt.
- **`CQC-ACC-15`**: Verify root and owner isolation, ordered stage writes, acquisition with no initial writes, atomic runtime batches and unavailable sink rejection without the editor feature.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `CQC-DEC-01` | Explicit owner-static typed producers and composition-bound edges | Loader schema; automatic inference; path-dispatched callbacks | Preserves owner responsibility and domain-free Core/Loader boundaries (`DIR-INV-06`, `ARCH-INV-06`, `CTR-API-05`). |
| `CQC-DEC-02` | Register only in existing `init`; validators verify the whole graph read-only before evaluation | Core lifecycle phase; validator mutation/finalization; validation-time discovery | Uses existing lifecycle, checks all edges first, and reports through existing `ShortCircuit`. |
| `CQC-DEC-03` | Memoize only inside one exact candidate evaluation with producer-bound context | Cache by version, event, hash, consumer context, or field name | Desired, effective, and pinned candidates may differ without a version change. |
| `CQC-DEC-04` | Require complete selected-view evidence; withhold unknown/partial output; map safe paths exactly | Second Scope read; equal-value provenance; arbitrary-path projection | Equality cannot prove source/view/branch provenance; partial flags leak hidden inputs. |
| `CQC-DEC-05` | Loader owns persistence/precedence, command contract owns syntax, the shared handler owns projection | Put file/edit policy or grammar here | Preserves layer ownership and avoids dependency cycles and sibling coupling. |
| `CQC-DEC-06` | Private caller-bound editor, owner-issued operation correlation and one-shot exact-plan confirmation | Unrestricted service RPC; partial saves; replan on confirm; source-derived serialization | Keeps feedback private, makes plaintext persistence explicit, and preserves optimistic file conflict checks. |
