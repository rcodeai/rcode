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

Owners MUST register each independently configurable, statically named setting at its exact leaf path, with its own field and public presentation declaration where publicly discoverable. MUST NOT collapse independent settings into a section-level object or substitute object-member syntax for those declarations. Shared deserialization and cross-field validation do not change registration granularity. A genuinely atomic structured value, collection, or dynamic-key map may remain one setting; do not synthesize static keys from runtime members. Preserve owner disclosure restrictions for every field.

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


Only ordinary persistence-safe fields with safe declared dependencies may participate. Reject unclassified, sensitive, credential-bearing, incomplete or conflicting registrations and malformed stored values without disclosing contents. Distinguish missing keys from present empty or null values. Capture failure must not publish partial settings. Reject missing projections and secret-bearing composites. Trust the owner’s persistence classification, independently of presentation visibility. A resolved `!command` value follows exactly the same rules as any other input to that field. Do not inspect its source or infer sensitivity from its content. Capture validated domain values, never the raw configuration document. Captured-session-settings storage and missing-only initialization follow `PROTO-API-06`.


Owners register restart paths/comparators through Core's existing startup-only API during `init`, confined to their namespace. They declare the full raw-input and dependency closure for restart-bound resources and must prove comparator equivalence preserves the actual resource's operation, not merely typed output. Dependencies that can change a restart-only resource must be covered by an equivalent restart path or rejected before activation. The config-loader file selector rejects trailing separators and final `/.` or `/..` before lexical comparison; equivalence for other spellings is unchanged. Only Core's actual comparison and pending-path set determine `pending`; typed desired facts never drive an active resource.

Configuration-dependent external resources activate only in existing `post_init`, after startup validation succeeds and Core freezes restart metadata. Registrations, source bootstrap, validators, comparators, and early service identities needed during initialization remain in `init`, including `agent_runtime`'s `SubagentSpawner`. No new Core phase or signature is introduced (`CORE-API-01..02`, `ARCH-DEC-04`).

### `CQC-API-02`: Safe Presentation and the Canonical Hook

The sole shared hook is `CONFIG_CONTRACT_PRESENTATION`, keyed by `config_contract.presentation` with `FailFast` policy. Owners register static `PresentationDeclaration`s and fixed callbacks during `init`. Each declaration names direct fact and raw-field roots, including branch conditions; every direct root must belong to that registering owner. A cross-owner fact is reachable only through an explicit required or optional typed graph edge, never as a direct root or by owner-name lookup; the verified closure may cross owners only through those edges. The target field and every field in the complete transitive raw-field closure must have a disclosure policy other than `Withhold`, or the presentation is invalid. Verified metadata supplies the complete fact, raw-field, and restart-path closure. This local hook is output-only—not validation, resolution, source ingress, save serialization, reload, or Core policy. Owner-declared configuration settings are public by default through their typed projections. Owners explicitly mark hidden fields or opaque subtrees, including members of nested tables, arrays and dynamic maps. Internal raw dependencies do not constitute additional settings. An explicit hide takes precedence over value disclosure. List protected names in private inspection by declaration, without reading their values or testing whether they are configured. For dynamic maps instantiate the schema under each independently authorized public identifier; opaque nodes terminate traversal. Never enumerate dynamic children in static metadata, definitions, or callback lookup; completion may suggest configured map-key identifiers only for an owner-opted-in public map presentation and only from its released effective presentation row (`CQC-API-03`), never from raw configuration or an unproven lookup. Only the registering owner decides disclosure, including the public members of a typed collection at a static key. Shared configuration code MUST NOT hardcode visibility by field, path, name pattern, owner or domain. It enforces declarations and evidence uniformly. A projection may include explicitly approved dynamic identifiers and typed members, never arbitrary descendants; excluded members must not influence projected values or reveal their presence. An owner may instead declare a static member selection for one exact owned field with no fact roots. Validate literal object members, map-key or array-item iteration and scalar terminals as a closed tree. Dynamic keys are data only. Reject invalid or overlapping selections and access to independently withheld values; allow an isolated member-only declaration below its own internal withheld raw dependency. Only the matched owner and key may read the restricted typed tree after evidence admission; no access to enclosing raw data, unselected members or full-field facts through this projection.

| Surface | Observable contract |
| :--- | :--- |
| `PresentationKey` | Static `name` and exact `FieldPath`; `new`, `name()`, and `path()` |
| `PresentationDeclaration` | Optional recursive static input syntax hint (`InputSyntax` below) set by owner builder; public `key`, `description: &'static str`, fact roots, and raw-field roots; `new` takes these in that order; `with_guide(self, guide: &'static str) -> Self` attaches optional public usage Markdown |
| `PresentationMetadata` | `key()`, `guide() -> Option<&'static str>`, `description() -> &'static str`, `fact_closure()`, `field_closure()`, `restart_paths()`; verified keys may carry an optional recursive static input syntax hint (`InputSyntax` below) and its map-key completion opt-in. Validate display-safe unique choices, ordered explicit numeric and length bounds, map key rules, object unknown-field policy, and display-safe static rule text. Hints do not authorize reads, writes, validation, or defaults. |
| `PresentationView` | `Effective`, `Pinned` |
| `PresentationRequest` | Public `view` and selected `metadata` |
| `Disclosure<T>` | `Known(T)`, `Withheld` |
| `SafeDisplayValue` | Owner-projected typed TOML display: strings (including paths and enums), booleans, numbers, arrays and inline tables retain type and escaping. Non-values use distinct, fixed, unquoted display markers. Expose `spans()` over `as_str()` with constructor-assigned roles for strings, booleans, numbers, inline keys and markers, including nested collection elements. Spans are ordered, nonoverlapping UTF-8 byte ranges of the escaped display text; gaps are punctuation or spacing. Preserve typed table entries and array children for borrowed traversal. Never parse free-form projection text to infer types. |
| `SourceFlags` | Public booleans `built_in_default`, `preset_default`, `file`, `preset_override`, `environment_override`, `extension_override`, `temporary_overlay`, `session_override`, `agent_override` |
| `PresentationRow` | Public `key`, `default: Disclosure<Option<SafeDisplayValue>>`, `effective: Disclosure<SafeDisplayValue>`, `apply: Disclosure<ApplyTiming>`, `pending` and `origin` as independently disclosed optional `SafeDisplayValue`s, `source: Disclosure<SourceFlags>` and separately proven auxiliary source flags bound to each returned auxiliary value |

Every presentation owner supplies concise, single-line, display-safe text explaining what its field controls. Graph verification rejects blank descriptions and control characters as `InvalidDeclaration`, without including the text in errors. A description is static metadata, independent of key identity and lookup order. It must not contain configured or default values, source details, user input, or secrets. Reading it never evaluates a fact or a presentation callback and never authorizes a row, even if a field is suggested for completion.

#### Static input syntax (`InputSyntax`)

**Usage guides**: During registration an owner may attach immutable public Markdown to an exact presentation. Verify nonblank text of at most 8,000 Unicode scalar values, rejecting control characters other than LF and tab with value-free `InvalidDeclaration`. Guides may share text and use pure built-in declarations. They MUST NOT contain configured data, secrets, hidden members, environment details or runtime-derived identifiers. Only the guide body may include synthetic public examples, explicitly illustrative rather than defaults. Guides are neither validation nor authorization. Official owners MUST document settings whose grammar, precedence, interactions or lifecycle cannot be understood from the type and description alone. Keep simple self-explanatory fields and external owners optional.

`InputSyntax` is recursive, owner-static completion and definition metadata. It is not an input schema, validator, default source, authorization, or evidence; it adds no read/write authority and never substitutes for owner validation. `MemberSelection` remains the closed projection/visibility tree and is not an input-schema source. The existing six variants retain their names and payloads unchanged; additional nodes carry `&'static` constraint references so `InputSyntax` stays `Copy` and owns no values, configured identifiers, or hidden members:

```rust
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InputSyntax {
    Bool,
    String,
    Enum(&'static [&'static str]),
    BoolArray,
    StringArray,
    EnumArray(&'static [&'static str]),
    ConstrainedString(&'static str),
    Integer(&'static IntegerSyntax),
    Float(&'static FloatSyntax),
    Array(&'static ArraySyntax),
    Map(&'static MapSyntax),
    Object(&'static ObjectSyntax),
    OneOf(&'static OneOfSyntax),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IntegerSyntax {
    pub min: Option<i64>,
    pub max: Option<i64>,
    pub rule: Option<&'static str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FloatSyntax {
    /// Canonical finite decimal text for the lower bound, or `None`.
    pub min: Option<&'static str>,
    /// Canonical finite decimal text for the upper bound, or `None`.
    pub max: Option<&'static str>,
    pub finite: bool,
    pub rule: Option<&'static str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ArraySyntax {
    pub items: InputSyntax,
    pub min_items: Option<usize>,
    pub max_items: Option<usize>,
    pub unique: bool,
    pub rule: Option<&'static str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectFieldSyntax {
    pub name: &'static str,
    pub required: bool,
    pub syntax: InputSyntax,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectSyntax {
    pub fields: &'static [ObjectFieldSyntax],
    pub unknown_fields: UnknownFields,
    pub rule: Option<&'static str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MapKeySyntax {
    pub non_empty: bool,
    pub rule: Option<&'static str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MapKeyCompletion {
    None,
    ConfiguredIds,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct MapSyntax {
    pub key: MapKeySyntax,
    pub value: InputSyntax,
    pub key_completion: MapKeyCompletion,
    pub rule: Option<&'static str>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OneOfSyntax {
    pub alternatives: &'static [InputSyntax],
    pub rule: Option<&'static str>,
}
```

Graph verification validates the complete syntax tree read-only before evaluation and rejects any invalid node as `InvalidDeclaration` with the existing value-free, stable-ID-sorted diagnostics. Verification walks static syntax references with a visited-address path set and rejects any reachable cycle as `InvalidDeclaration` before recursively comparing, hashing, rendering, serializing, or comparing metadata; shared non-cyclic subtrees are allowed, and cycle detection uses node address identity rather than recursive `PartialEq`. Existing `Enum`/`EnumArray` choices keep their non-empty, non-blank, display-safe, unique validation. `ConstrainedString` requires non-blank, single-line, display-safe static rule text with no control characters or U+2028/U+2029; like descriptions it states owner constraints only and never contains configured or default values, source details, user input, or secrets. `Integer`/`Float` bounds are explicit and when both are present `min <= max`; `Float` bounds are finite canonical decimal static strings (no NaN, infinity, whitespace, or non-decimal text) validated numerically and emitted as their corresponding finite JSON numbers in definitions, while `finite` states whether the value must be finite; this representation keeps `FloatSyntax` and `InputSyntax` `Eq` with no NaN value in the type. `Array` requires `min_items <= max_items` when both are present and recursively valid items. `Object` requires non-blank display-safe unique field names, the explicit `required: bool` on every named field, recursively valid field syntax, and a declared `unknown_fields` policy reusing the existing `UnknownFields::{Reject, Ignore, OwnerSpecific}` variants. `Map` requires valid key rules, recursively valid values, and a declared key-completion opt-in. `OneOf` requires a non-empty list of recursively valid alternatives. Every `rule: Option<&'static str>` when present and the `ConstrainedString` rule are non-blank, single-line, display-safe static text with no control characters or U+2028/U+2029; they state owner constraints only and never contain configured or default values, source details, user input, or secrets. Rule text is displayed only and is never executed by this contract.

Syntax describes public shape only. Verification statically checks independently withheld paths/subtrees (`DisclosurePolicy::Withhold`) and any existing `MemberSelection` in parallel with the syntax tree through `Object` named fields, `Map` values, `Array` items, and `OneOf` alternatives, and rejects any syntax branch naming or reaching an independently withheld member, a `MemberSelection::Hidden` member, or an opaque node as `InvalidDeclaration`. `OneOf` checks every alternative against the same parallel selection node. That check reads only static declarations, never infers syntax or `MemberSelection` from the other, and never inspects raw or default values. Hidden members are never derived into syntax or exposed in definitions or completion, and `MemberSelection` is never used to infer an input schema. Syntax hints are optional: an owner that omits `with_syntax`—including an external/user-extension owner—retains its verified exact path/key, description, and path completion with `syntax: None` (`"syntax": null` in definitions); no syntax is inferred from values, `MemberSelection`, defaults, or raw shape. External owners use the same declaration and verification path with no special handling or extra registration. In official main-project compositions, every verified public presentation of a main-project owner, including all TUI/frontend/CLI presentations, supplies non-null recursive syntax; `None`/`null` remains valid only for owners that omit hints, such as external/user-extension owners.

Only the root `InputSyntax::Map` of a verified public presentation may set `key_completion: MapKeyCompletion::ConfiguredIds`; nested maps use `None`, and verification rejects any other opt-in as `InvalidDeclaration`. Shared code never hardcodes owner or key names; owners opt in through their declarations, and in this release only the `llm_providers.providers` and `llm_balancer.providers` owner presentations opt in (owner specs are authoritative). Configured identifiers are never stored in `InputSyntax`, metadata, or definitions. Completion may obtain them only through a released exact `Effective` presentation row (`CQC-API-03`), only when relevant; user-supplied map keys remain accepted and owner-validated even without configured identifiers or evidence. The fixed recursive kind-discriminated definitions wire is specified by `CFG-API-11`; it keeps the six existing JSON forms unchanged and contains no configured identifiers. These types use only existing core contract types and `std`, introduce no Protocol type, sibling import, or new dependency, and remain static metadata only; Protocols project their own pure completion representation from them.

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

Inspection filters verified metadata by complete decoded path segments, including the exact key and all registered descendants. Only the resulting exact keys enter dispatch. No aliases, arbitrary callback lookup or dynamic schema. Each fixed callback emits only for its declared key and owner. Loader dispatches one `PresentationBatch` through the canonical hook for all selected keys; only the batch's successful `Continue` releases rows. Duplicate keys/paths/rows fail deterministically, and any hook failure, short circuit, panic, or poison invalidates the whole batch. Plain and TUI render through this same hook and only the typed safe projection for the exact key; Loader's config virtual-file projection may expose a single released value only under the Loader-specific constraints below.

Each projected view is disclosable only when complete transitive evidence covers every input affecting its value, default, apply/pending/source metadata, and every branch condition. Disclosure-sensitive (independent of persistence classification), executable, unknown, stale, or unproven inputs withhold the affected view; no value is evaluated or disclosed before that evidence is complete. Unknown or foreign reads are not evidence and cannot contribute a value; cross-owner reads are permitted only through explicit typed graph edges. Callbacks never substitute defaults or expose partial flags that reveal a hidden branch. Equal bytes do not prove provenance: `!command` output is not disclosable even when equal to a literal. Uncorrelated inputs, unknown field values, secrets, owner-withheld members, environment source names/contents, and unproven source evidence are withheld. For selected members, prove the approved membership, shape, order, ancestors, selected inputs and branch dependencies for each view independently. Excluded siblings do not participate in authorization, source flags or lower-value selection. Unsafe selected inputs or unproven structure withhold the affected view; an executable confined to an excluded member must not suppress a proven projection. Other declarations still require whole-field evidence.

Owners supply safe defaults and apply timing; CQC injects neither. `source` flags come only from matching value-free evidence. They must never be inferred, fabricated, or defaulted: missing evidence withholds the row rather than emitting `false` or empty flags. `source` contains only known value-free flags, never names, paths, or values. Without Loader, config-derived rows are withheld unless an owner proves they are independent of configuration inputs; the frontend never falls back to raw snapshots or synthesized defaults. `ConfigEditor::inspect` selects only the root Effective view. `pending` is the accepted desired value only for an admitted restart difference. `origin` is the next lower supplying layer below the active winner, omitting implicit built-in defaults and absent layers. Both are auxiliary projections attached to the admitted root, evaluated by the same owner and declared closure in the same batch against independently proven private views. Never substitute desired provenance for active evidence, skip an unsafe lower supplier, or execute commands. Distinguish proven absence from withheld values; expose no hidden branch condition. Inspection also lists unrecognized paths by name only from the admitted effective snapshot, never their values. This exception permits structural key traversal only, not exposing command-derived names, inspecting opaque subtrees, echoing user selectors or inferring secret presence. Keep array boundaries distinct from literal keys. Without an admitted snapshot only the static inventory is available. Metadata must belong to the verifying graph and exact owner/key; descriptions and hints are not evidence. Unproven auxiliary data never suppresses a proven effective value. Pinned views never borrow pending values. Capture one immutable accepted proof across all selected keys and views, even if a later transaction retains the same active snapshot. Expected typed-value rejection during auxiliary evaluation withholds only that projection; unexpected hook failures still invalidate the batch. Resolve accepted alternative raw representations through owner validation, never JSON-kind equality.

Without Loader an owner may attest a source-independent built-in default in the same selected, owner-proven batch, without evidence from actual configuration. A default-only projection supplies only that default and its registered key. Effective, apply, pending and source stay withheld; a conditional or unprovable default yields no row. This grants no fallback read, fact evaluation against unknown inputs or raw snapshot access.

#### Loader config virtual-file projection

A `config_loader`-owned virtual-file provider may expose configured values and verified static metadata through its existing Loader transaction machinery, but exclusively through the verified CQC metadata, evidence, and released-row gates below. It uses no second registry, catalog, schema, hook, public `ConfigEditor` method, or Core API, and its `config` prefix registration and virtual-file transport belong to Protocol/Loader, not this contract. Metadata queries never evaluate a fact or callback and never authorize a row; only a released row can supply a value. Value queries select one exact registered `PresentationKey`; prefixes, aliases, dynamic schema, callback lookup, and path-driven resolver dispatch are not allowed. `BindingRegistry::verify()` supplies one immutable `BindingGraph`; `BindingRegistry::presentation_for_path(&ConfigPath)`, `BindingRegistry::presentation_metadata()`, `BindingGraph::select_presentation_metadata(&[String])`, and `BindingGraph::presentation_metadata_iter()` filter only exact decoded public keys. Unknown, protected, withheld, or ambiguous keys yield no value, list entry, or definition. Group lists expose only static verified `PresentationKey` name/exact-path segments and `description()`. Per-key definitions add the optional guide URI and static `syntax()` hint used by CFG's fixed definitions shape (`CFG-API-11`). Neither surface reads or emits values, defaults, examples, apply/source/pending data, `member_schema()`, `field_closure()`, `fact_closure()`, `restart_paths()`, or `member_selection()`.

A single value read uses the same one-selected-`Effective`-snapshot pipeline as inspection: one `ConfigStore::admit` proof that `Arc::ptr_eq` matches the selected active snapshot and captures Core's complete pending set, `PendingObservation::from_core_admission`, complete per-key `FieldSourceEvidence` closure, `PresentationEvidence::from_exact_view`, `PresentationInput::from_selected_view` with the independently attested pending auxiliary view (`AuxiliaryRole::Pending`/`AuxiliaryInput`) when a verified restart path applies, and one `PresentationBatch` through `config_contract.presentation`. A row is used only after successful `Continue`. Loader consults only `PresentationRow::effective` and `PresentationRow::pending`; both must be `Disclosure::Known`, or the key remains unproven and yields no value. If `pending` is `Known(Some(value))`, the accepted desired restart value wins; otherwise `pending` must be `Known(None)` and `effective` is used. `default` is never a fallback or substitute: owner defaults are already part of the owner's final typed projection in `effective` (and in the pending projection when pending applies), and CQC injects neither. The selected `SafeDisplayValue` must contain no `DisplayRole::Marker` in `spans()`; a non-value marker is not a TOML literal and yields no value. The released owner projection, including the owner's `effective` defaults and the attested pending projection, is the sole content source; Loader never selects or synthesizes content from a raw document or raw target-path pending membership, parses it to infer types, or consults another snapshot or manually supplied path. View selection comes solely from the released row's independently attested pending/effective projection; target-path pending status is a separate state reported only when authorized.

Persistence sensitivity independently gates this surface. Loader queries only exact declared paths through `BindingRegistry::persistence_sensitivity(&ConfigPath)`: the target `PresentationKey` path and every projected value-bearing leaf path reachable by exact inline-table segments (`SafeDisplayValue::table_entries()`, `array_items()`). Arrays containing nested containers or unaddressed elements are not proven ordinary. A target key or projected leaf/subtree that is `Sensitive`, `Credential`, or an enclosing aggregate exposing one is hard-coded Write-only for config virtual files: Read and Edit are rejected regardless of presentation disclosure, virtual-file policy, or approval, while Write preimages expose only presence and an opaque provider version that is never derived from the secret value, never reveals it, and is never returned to the model. Unknown, unowned, or unproved paths yield no read value and are never converted into Write-only authorization; where a protected, unknown, or unproved Write is admitted, it follows the generic value-free confirmation rule below. Any Write or ordinary Edit accepted for this surface applies only through Loader's existing temporary-overlay transaction, its existing candidate validation/publication, and the existing serialized transaction boundary; the provider compares its opaque version against pending and reload state inside that same transaction before validation/publication, and no delete or move is allowed. Such a Write or Edit itself performs no persistence. Accepted overlay entries, including those from the config virtual-file surface, remain ordinary accepted entries eligible for a later explicit `save` under `CQC-API-03`'s all-entry plan and standard warnings/confirmations, with no special save restriction. For a `Sensitive`/`Credential` key, such an enclosing aggregate, or any write whose safe value/status is not proven public, a successful Write returns only generic value-free success confirmation that does not distinguish `Applied` from `Unchanged` and never reveals whether the submitted value equaled the prior value; it returns no secret, secret-derived version, value, `actual_text`, raw content diff, or value-bearing feedback, and reports pending only when independently authorized for public disclosure. For an `Ordinary` key proven by exact metadata, a successful Write or ordinary Edit may return the actual owner-projected safe typed value together with applied/pending state only when the same accepted version's safe text is proven; otherwise it reports accepted status only and emits no content, diff, snapshot, or credit, and a feedback value field never substitutes for authoritative `actual_text`. Failures on this surface remain value-free. This subsection adds no new CQC API and does not weaken `CQC-API-02` or `CQC-API-03` withholding, evidence, or save rules.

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
| `Inspection` | Public `rows: Vec<PresentationRow>` with a separate protected name inventory per `CQC-API-02`, `unavailable: Option<InspectionUnavailable>`, and `nested: Option<NestedMemberInspection>`; `InspectionUnavailable::{Unregistered, Withheld}` distinguishes missing owner metadata from unavailable evidence without guessing values; nested success uses empty `rows`/protected and `nested` populated |
| `NestedMemberInspection` | Public `path: ConfigPath`, `ancestor: PresentationKey`, and `value: SafeDisplayValue` for a strict-descendant show selector resolved only from its nearest verified public ancestor's released effective projection; never a `PresentationRow`, dynamic registration, or additional source/apply/pending/origin/default disclosure |
| `SafePathCandidate` | Public `path: ConfigPath`, `key: PresentationKey`, recursive `syntax: Option<InputSyntax>`, `description: &'static str`, and `configured_keys: Vec<String>` (sorted unique relevant opted-in released map keys only; empty otherwise) |
| `SaveWarning` | `PlaintextCredential`, `PlaintextSensitiveValue`, `UnknownSetting`, `MaskedEntry`, `TargetMetadataChanged`, `ReplacedValueFormattingLoss` |
| `SaveOutcome` | `Saved { entry_count, saved_but_masked }`; `ConfirmationRequired { token, warnings, paths: Vec<ConfigPath>, masked_paths: Vec<ConfigPath> }`; `NoEntries` |
| `EditOutcome` | Public `reload: ConfigReloadOutcome` |

`SaveConfirmation` is opaque, private, non-`Clone`, and one-shot; `issue()` returns it with an opaque `SaveConfirmationKey` (`Clone + Eq + Hash`), and consuming it yields that key. Errors are value-free; `ValidationRejected` preserves the owner diagnostic from `CORE-API-07` and `TerminalObserverPanic` carries its stable observer ID and diagnostic effective version, which is never commit attribution.

The non-serializable `EditorReply` carries the owner-issued identity for admitted mutations, including admitted failures. Non-actions and preflight failures have `None`. Do not reconstruct an identity from presentation data or publish editor data as activity. This contract grants no completion authority.
`source: OperationSource` (the trusted `source_id`) on `set`, `unset`, and `save` is trusted invocation metadata supplied by the shared command from the active client instance; it is opaque, is not parsed or authorized by Loader, and MUST NOT be populated from command/RPC input. It is forwarded unchanged only to the corresponding Protocol `operation.message`. The Loader remains the operation-ID issuer and completion owner as specified by `CFG-API-09`; `EditorReply` retains its existing `operation_id` and `outcome` contents. The feedback message is a separate global safe summary, not an editor result or presentation receipt, and never contains editor rows, submitted values/paths, warnings, raw errors, or confirmation capabilities. This contract adds no `is_self` field or server-side viewer comparison.


Before every operation, including save, Loader checks Core's terminal latch. A latched `ConfigObserverPanicked` maps to `TerminalObserverPanic` and permanently disables editor/save. The shared editor path parser decodes TOML dotted keys; only show accepts one optional final separator outside quotes; parse failures are `InvalidPath`. A rejected validation leaves accepted overlay bookkeeping unchanged. Only the exact `propose_reload` call's `Ok(ConfigReloadOutcome)` authorizes updating that bookkeeping, regardless of outcome status or version. A latched observer panic may predate the current proposal and cannot attribute it; Loader preserves prior bookkeeping, claims neither success nor rollback, latches terminal state, and stops all editor operations. No version, snapshot comparison, or event proves the current call's result.

`inspect` selects the root Effective view and filters registered metadata by segment prefix before dispatch; unknown/unsafe paths return no value. Apply the selector to the name-only inventory too, without broadening dispatch. `status` exposes only Core's effective version and authorized pending paths, a display-time value-free Loader source-participation hint, and unsaved/saved-but-masked lists restricted to authorized public names; count only visible names, with a fixed marker independent of hidden membership; unknown provenance is `Unknown`, not `None`. `complete_path` returns only owner-declared safe static paths and keys with each exact key's verified recursive `syntax` and `description`, never actual values. For an exact candidate whose verified root `Map` syntax opts into `MapKeyCompletion::ConfiguredIds` and whose requested completion prefix equals that candidate's exact path (the point at which its immediate map-key segment is being completed; prefixes above or below it do not trigger inspection), Loader also populates `configured_keys` with sorted unique key names from that exact candidate's released `Effective` presentation row: the same one-selected-snapshot admission, complete evidence, `PresentationBatch`, and successful `Continue` pipeline as `inspect`, accepting only `PresentationRow::effective` equal to `Disclosure::Known(value)` and `SafeDisplayValue::table_entries()`. It never uses pending, default, origin, another view, raw snapshots/documents, live provenance, or private configuration; withheld, incomplete, unproven, or unavailable row evidence yields no configured keys only, while verified static paths, recursive syntax, descriptions, and user-supplied map keys remain available. Configured-key enrichment service failure also yields empty configured keys without dropping verified static suggestions or falling back to raw state; only graph verification failure fails static completion closed. Relevant-prefix filtering avoids inspecting unrelated keys. Configured identifiers are data-only map-key suggestions: they never become registered keys, `PresentationKey`s, metadata, definitions, or presentation rows, and never authorize reads/writes. User-supplied map keys remain valid and owner-validated even without configured keys or evidence, and recursive static syntax remains usable beneath a user-typed map key. When `dyn ConfigEditor` is absent—including for external user-extension owners—the shared command falls back to verified `BindingRegistry` metadata for the same static paths, recursive syntax, and descriptions with `configured_keys` always empty; there is no owner-specific fallback, raw read, or completion authority.

Nested member show (`CQC-API-03`): when `inspect(path)` parses a non-empty show selector, standard exact/prefix filtering and dispatch of verified presentation keys whose exact path has the selector as a prefix remain unchanged. Only when that standard verified metadata selection is empty and the selector is a strict descendant of a verified public presentation key, Loader selects the nearest ancestor (longest proper exact path prefix), dispatches only that ancestor key once through the canonical selected-Effective admission, evidence, `PresentationBatch`, and successful `Continue` path, and builds `NestedMemberInspection` by traversing the remaining decoded selector segments through exact `SafeDisplayValue::table_entries()` inline-table keys of the ancestor row's `Disclosure::Known` `effective` value. It never reads raw snapshots/documents, pending/default/origin/source fields, another view, siblings, or evidence beyond the ancestor's released row; intermediate segments must be inline tables, arrays are not indexed or traversed, the final member may be any released `SafeDisplayValue`, and no syntax, `MemberSelection`, or `member_schema` is used to infer members. A member absent from the released projection (including hidden/withheld members), a non-table intermediate segment, or an unmatched quoted key yields `nested: None` and `InspectionUnavailable::Unregistered` identically (no hidden-versus-absent inference); a withheld/unavailable ancestor row yields `nested: None` and `InspectionUnavailable::Withheld`; no verified public ancestor yields `Unregistered`. Nested success returns `rows` and `protected` empty, `unavailable: None`, and invokes no owner callback or hook for the nested path. Quoted TOML segments with literal dots/spaces are decoded by the shared show parser and matched exactly against released table keys; one optional final show separator keeps its existing behavior. Nested paths create no `PresentationKey`, `FieldDeclaration`, metadata, completion candidate, definition, virtual-file `values` key, or other dynamic registration; `complete_path`, `groups`, `definitions`, and `config://values` remain exact verified registered keys, and nested show paths never match verified static metadata for durable history (process-only/private). The Loader-owned nested view may carry the caller's decoded path, ancestor key, and released member value in a private reply; it is not an owner callback row, is never broadcast, and adds no disclosure.

`set` accepts a raw path and one TOML value expression as strings; nested values introducing executable `!command` expressions are rejected. It submits one candidate through Core. `unset` removes only the selected temporary overlay entry, revealing the current lower-priority source; it is not a TOML deletion. Raw editor submissions, including malformed input, must not be echoed, logged or published. The originating frontend may retain the live draft and provide process-local recall of the full submission. Value-bearing edits and malformed or ambiguous editor input must never enter persistent input history. Only valid forms without a raw value argument may opt into durable history. A path-bearing form additionally requires an exact match of the decoded path to verified safe metadata; apply this restriction at admission and at file import. Nested member show paths are not verified static metadata and therefore never qualify for durable history. This does not authorize persisting any editor result, configuration source or confirmation capability.

`save` is one all-or-nothing plan for all accepted overlay entries. It writes only the active selected TOML file, never a pending desired path, creates no missing file, and has no fallback destination. It serializes only raw literal values explicitly submitted through `set` or an accepted config virtual-file raw TOML value submission, never `!command`, environment, or source/effective-derived values; accepted virtual-file overlay entries share the same all-entry plan and standard warnings/confirmations with no separate save restriction. It never calls `propose_reload`, validates a candidate, resolves commands, changes effective snapshot/version/pending state, or emits reload events.

Persistence sensitivity is independent of presentation disclosure. Loader uses only `BindingRegistry::persistence_sensitivity(path)`; an unowned leaf is `UnknownSetting`. `Sensitive` and `Credential` require their plaintext warnings. `Ordinary` needs exact metadata proving every scalar leaf in the submitted TOML subtree is Ordinary; a table-root classification alone does not cover children. Arrays with nested containers or unclassifiable elements are not proven ordinary and require `UnknownSetting`. Loader traverses only TOML shape and exact paths, never scalar contents or inferred types. Any sensitive, credential, unknown, or incomplete subtree requires exact-plan plaintext warning and explicit user confirmation. Ordinary fields are not prohibited merely because presentation withholds them. Save confirmation and persistence metadata never grant config virtual-file Read or Edit authorization; the hard-coded Write-only rule in `CQC-API-02` applies to that surface independently.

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
- **`CQC-EXC-04`**: Expose raw snapshots/values, secrets, command sources/results, unknown field values, or unproven branch/source evidence through presentation, editor responses, config virtual-file responses, hooks, events, logs, or diagnostics. Private replies may name the canonical paths of the caller’s requested fields or process overlay entries, not their unverified values.
- **`CQC-EXC-05`**: Own source precedence, file/environment access, TOML persistence, save-target selection, overlay transaction state, or command grammar; these belong to Loader and the shared command contracts.

## Dependencies & Configuration

- **Runtime dependencies**: `rcode-core` and Rust `std`. Only the non-default `editor` feature enables editor types and adds optional `rcode-protocol` for `OperationId` and optional workspace `toml_edit` for dotted keys. No command contract, extension, preset or other third-party dependency. The declaration, graph, presentation and evidence APIs do not require `editor`.
- **Placement**: `rcode/contracts/config/`, package `rcode-config-contract`; pure contract only, with no `Extension`, I/O, or `[package.metadata.rcode]` (`CCT-INV-01..03`, `CTR-API-04`). Workspace membership occurs only when an existing workspace consumer adds it as a path dependency; no `contracts/*` glob, explicit member/exclude, or dummy crate.
- Config owners add a direct dependency. `rcode-data-store` uses the owner graph and presentation only (`CTR-API-04`, `ARCH-INV-02`). `agent_runtime`, `frontend_cli`, and `config_loader` may use `rcode-command-contract`; this crate does not.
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
- **`CQC-ACC-16`**: Config virtual-file projection reads exact verified public metadata and released rows only through the selected-`Effective` `ConfigStore::admit` proof, complete evidence, canonical presentation hook, and successful `Continue`. A value uses only a `Known` `pending`/`effective` projection (pending `Some` before effective, owner default already in the owner's final `effective` projection, no `default` fallback, raw target-path pending membership never selects content) and contains no `DisplayRole::Marker`; groups/definitions emit only static public key/description/syntax and optional definition guide URI for CFG's fixed definitions shape, never `member_schema`, closures, defaults, values, or examples. Exact `BindingRegistry::persistence_sensitivity(&ConfigPath)` queries are required for the target and every projected value-bearing leaf; `Sensitive`, `Credential`, and enclosing aggregates exposing them reject Read/Edit regardless of policy/approval and allow only metadata-only Write with a non-secret-derived opaque version, generic value-free success not distinguishing `Applied` from `Unchanged`, and pending only when authorized; ordinary proven keys may return actual owner-projected value plus state only when the same accepted version's safe text is proven, else status only with no content/diff/snapshot/credit and no feedback value substituting for `actual_text`; no secret or value-bearing feedback/errors leak; unknown/unproved paths yield no read value and use generic confirmation when a Write is admitted. Writes/edits use only the existing Loader temporary-overlay transaction and validation/publication path with disposition/version checks in that transaction, no delete/move, while accepted overlay entries remain eligible for later explicit save under the existing all-entry plan and standard confirmations; no new CQC registry, catalog, service, hook, or public editor method. Verify guides independently by exact public path, without runtime callbacks, including validation, missing entries and isolation.
- **`CQC-ACC-17`**: `InputSyntax` stays `Copy`, keeps the six existing forms unchanged, adds `ConstrainedString(&'static str)`, uses finite canonical decimal static strings for `Float` bounds (keeping `Eq` with no NaN), and recursively validates ordered numeric/array bounds, ordered array lengths, unique non-blank object fields with explicit `required: bool` and `UnknownFields` policy, map key rules and root-only `ConfiguredIds` opt-in, non-empty `OneOf`, display-safe constrained-string rules, and unchanged unique display-safe enum choices; every `rule` is display-safe static text and invalid syntax rejects as `InvalidDeclaration` without echoing rule text. Verification rejects static reference cycles by address identity before recursive comparison/hash/render/serialization and rejects syntax branches matching independently withheld paths or a `MemberSelection::Hidden`/opaque node during a parallel static walk through object, map, array, and `OneOf` branches, without inferring syntax or inspecting values. Syntax never exposes hidden/withheld members or derives from `MemberSelection`; definitions and completion omit them. Configured map keys are populated only for a verified public root `Map` opt-in from a released exact `Effective` `Known` row's sorted `table_entries()` when the prefix is relevant; no pending/default/origin/raw/private source, withheld/unavailable row or enrichment service failure yields empty configured keys while verified static suggestions and manual map keys remain, only graph verification failure fails static completion closed, IDs never enter metadata or definitions, and user-supplied map keys work without configured keys or evidence. Without `ConfigEditor`, external-owner fallback yields the same static recursive syntax through metadata with empty configured keys.
- **`CQC-ACC-18`**: In official main-project compositions, every verified public presentation of a main-project owner—including all frontend/CLI/TUI presentations—carries non-null recursive syntax, while omitted hints remain valid only for owners such as external/user-extension extensions (`syntax: None`, definitions `syntax: null`). Definitions and downstream rendering preserve the recursive tree rather than flattening it to a label and enum values; the full official-composition metadata/docs coverage check asserts non-null recursive syntax for every such presentation, and verification rejects cycles, hidden/opaque members, and malformed constrained-string/decimal/bound nodes before metadata is exposed.
- **`CQC-ACC-19`**: Nested `/config show` uses the nearest verified public ancestor only when standard exact/prefix registered-key metadata selection is empty; only that ancestor key dispatches once through the released `Effective` pipeline and the requested decoded suffix (including manually quoted dotted keys and one optional show trailing separator) is extracted solely from released `Disclosure::Known` `effective` `SafeDisplayValue::table_entries()` inline tables. No raw snapshot/document, pending/default/origin/source/sibling disclosure, `MemberSelection`/`member_schema`/syntax inference, new hook/callback dispatch, or dynamic registration occurs; hidden, absent, and non-table members yield identical `Unregistered`, withheld ancestor yields `Withheld`, nested success has empty `rows`/protected and no source/pending metadata, standard exact/prefix rows are unchanged, definitions/`groups`/`config://values` stay exact registered keys, and nested paths remain process-only and excluded from durable static history.

## Decisions

| ID | Choice | Rejected Alternatives | Rationale |
| :--- | :--- | :--- | :--- |
| `CQC-DEC-01` | Explicit owner-static typed producers and composition-bound edges | Loader schema; automatic inference; path-dispatched callbacks | Preserves owner responsibility and domain-free Core/Loader boundaries (`DIR-INV-06`, `ARCH-INV-06`, `CTR-API-05`). |
| `CQC-DEC-02` | Register only in existing `init`; validators verify the whole graph read-only before evaluation | Core lifecycle phase; validator mutation/finalization; validation-time discovery | Uses existing lifecycle, checks all edges first, and reports through existing `ShortCircuit`. |
| `CQC-DEC-03` | Memoize only inside one exact candidate evaluation with producer-bound context | Cache by version, event, hash, consumer context, or field name | Desired, effective, and pinned candidates may differ without a version change. |
| `CQC-DEC-04` | Require complete selected-view evidence; withhold unknown/partial output; map safe paths exactly | Second Scope read; equal-value provenance; arbitrary-path projection | Equality cannot prove source/view/branch provenance; partial flags leak hidden inputs. |
| `CQC-DEC-05` | Loader owns persistence/precedence, command contract owns syntax, the shared handler owns projection | Put file/edit policy or grammar here | Preserves layer ownership and avoids dependency cycles and sibling coupling. |
| `CQC-DEC-06` | Private caller-bound editor, owner-issued operation correlation and one-shot exact-plan confirmation | Unrestricted service RPC; partial saves; replan on confirm; source-derived serialization | Keeps feedback private, makes plaintext persistence explicit, and preserves optimistic file conflict checks. |
