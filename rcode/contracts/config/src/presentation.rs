use crate::{
    ApplyTiming, BindingGraph, DeclaredField, FactId, FactKey, FieldPath, MemberSelection,
    OwnerEvaluation, OwnerRegistration, PresentationKey, PresentationMetadata,
};
use crate::graph::PresentationFact;
use rcode_core::{
    ConfigDocument, ConfigPath, ConfigSnapshot, ConfigValue, CoreError, CoreResult,
    HookErrorPolicy, HookKey, HookOutcome, Scope,
};
use std::collections::BTreeSet;
use std::panic::{catch_unwind, resume_unwind, AssertUnwindSafe};
use std::sync::Arc;

/// Canonical output-only hook for owner-projected configuration rows (`CQC-API-02`).
pub const CONFIG_CONTRACT_PRESENTATION: HookKey<PresentationBatch> =
    HookKey::new("config_contract.presentation", HookErrorPolicy::FailFast);

/// Identifies the exact effective or pinned snapshot selected for one projection (`CQC-API-02`, `CQC-ACC-08`).
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum PresentationView {
    Effective,
    Pinned,
}

/// Exact registered metadata and selected view supplied to presentation callbacks (`CQC-API-02`).
#[derive(Clone)]
pub struct PresentationRequest {
    pub view: PresentationView,
    pub metadata: PresentationMetadata,
}

/// Owner-projected typed TOML display value (`CQC-API-02`).
///
/// Values retain their TOML type and escaping; rendering uses `as_str` and typed `spans`.
#[derive(Clone)]
pub struct SafeDisplayValue {
    text: String,
    spans: SpanStorage,
    children: ValueChildren,
}

#[derive(Clone, Debug)]
enum ValueChildren {
    None,
    Array(Vec<SafeDisplayValue>),
    Table(Vec<(String, SafeDisplayValue)>),
}

/// Constructor-assigned role of one displayed typed atom or key (`CQC-API-02`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum DisplayRole {
    String,
    Number,
    Boolean,
    Key,
    Marker,
}

#[derive(Clone, Debug)]
struct DisplaySpan {
    range: std::ops::Range<usize>,
    role: DisplayRole,
}

#[derive(Clone, Debug)]
enum SpanStorage {
    Scalar(DisplayRole),
    Nested(Vec<DisplaySpan>),
}

impl PartialEq for SafeDisplayValue {
    fn eq(&self, other: &Self) -> bool {
        self.text == other.text
    }
}

impl Eq for SafeDisplayValue {}

impl std::hash::Hash for SafeDisplayValue {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::hash::Hash::hash(&self.text, state);
    }
}

impl std::fmt::Debug for SafeDisplayValue {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_tuple("SafeDisplayValue").field(&self.text).finish()
    }
}

impl SafeDisplayValue {
    fn scalar(text: String, role: DisplayRole) -> Self {
        Self { text, spans: SpanStorage::Scalar(role), children: ValueChildren::None }
    }

    /// Projects a TOML basic string literal with escaping (`CQC-API-02`).
    pub fn string(value: impl Into<String>) -> Self {
        let value = value.into();
        let mut literal = String::with_capacity(value.len() + 2);
        push_toml_string(&mut literal, &value);
        Self::scalar(literal, DisplayRole::String)
    }

    /// Projects a TOML boolean literal (`CQC-API-02`).
    pub fn boolean(value: bool) -> Self {
        Self::scalar(if value { "true".to_string() } else { "false".to_string() }, DisplayRole::Boolean)
    }

    /// Projects a TOML integer literal (`CQC-API-02`).
    pub fn integer(value: impl Into<i128>) -> Self {
        Self::scalar(value.into().to_string(), DisplayRole::Number)
    }

    /// Projects a TOML float literal (`CQC-API-02`).
    pub fn float(value: f64) -> Self {
        if value.is_nan() {
            return Self::scalar("nan".to_string(), DisplayRole::Number);
        }
        if value.is_infinite() {
            return Self::scalar(
                if value.is_sign_negative() { "-inf" } else { "inf" }.to_string(),
                DisplayRole::Number,
            );
        }
        let mut rendered = format!("{value:?}");
        if !rendered.contains('.') && !rendered.contains('e') && !rendered.contains('E') {
            rendered.push_str(".0");
        }
        Self::scalar(rendered, DisplayRole::Number)
    }

    /// Projects a TOML array literal (`CQC-API-02`).
    pub fn array(values: Vec<Self>) -> Self {
        if values.is_empty() {
            return Self {
                text: "[]".to_string(),
                spans: SpanStorage::Nested(Vec::new()),
                children: ValueChildren::Array(values),
            };
        }
        let mut literal = String::from("[");
        let mut spans = Vec::new();
        for (index, value) in values.iter().enumerate() {
            if index > 0 {
                literal.push_str(", ");
            }
            let offset = literal.len();
            literal.push_str(&value.text);
            append_borrowed_spans(value.text.len(), &value.spans, offset, &mut spans);
        }
        literal.push(']');
        Self {
            text: literal,
            spans: SpanStorage::Nested(spans),
            children: ValueChildren::Array(values),
        }
    }

    /// Projects a TOML inline table literal with escaped keys (`CQC-API-02`).
    pub fn inline_table(entries: Vec<(String, Self)>) -> Self {
        if entries.is_empty() {
            return Self {
                text: "{}".to_string(),
                spans: SpanStorage::Nested(Vec::new()),
                children: ValueChildren::Table(entries),
            };
        }
        let mut literal = String::from("{");
        let mut spans = Vec::new();
        for (index, (key, value)) in entries.iter().enumerate() {
            literal.push_str(if index == 0 { " " } else { ", " });
            let key_range = push_toml_key(&mut literal, key);
            spans.push(DisplaySpan { range: key_range, role: DisplayRole::Key });
            literal.push_str(" = ");
            let offset = literal.len();
            literal.push_str(&value.text);
            append_borrowed_spans(value.text.len(), &value.spans, offset, &mut spans);
        }
        literal.push_str(" }");
        Self {
            text: literal,
            spans: SpanStorage::Nested(spans),
            children: ValueChildren::Table(entries),
        }
    }

    /// Returns typed inline-table entries with raw keys for borrowed traversal (`CQC-API-02`).
    pub fn table_entries(&self) -> Option<&[(String, SafeDisplayValue)]> {
        match &self.children {
            ValueChildren::Table(entries) => Some(entries),
            _ => None,
        }
    }

    /// Returns typed array children for borrowed traversal (`CQC-API-02`).
    pub fn array_items(&self) -> Option<&[SafeDisplayValue]> {
        match &self.children {
            ValueChildren::Array(items) => Some(items),
            _ => None,
        }
    }

    /// Projects a fixed unquoted non-value marker (`CQC-API-02`).
    pub fn absent() -> Self {
        Self::scalar("absent".to_string(), DisplayRole::Marker)
    }

    /// Returns the preformatted TOML literal or fixed non-value marker (`CQC-API-02`).
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// Returns ordered, nonoverlapping byte ranges of `as_str` with constructor-assigned roles (`CQC-API-02`).
    pub fn spans(&self) -> impl Iterator<Item = (std::ops::Range<usize>, DisplayRole)> + '_ {
        let scalar = match &self.spans {
            SpanStorage::Scalar(role) => Some((0..self.text.len(), *role)),
            SpanStorage::Nested(_) => None,
        };
        let nested: &[DisplaySpan] = match &self.spans {
            SpanStorage::Scalar(_) => &[],
            SpanStorage::Nested(spans) => spans,
        };
        scalar
            .into_iter()
            .chain(nested.iter().map(|span| (span.range.clone(), span.role)))
    }
}

fn append_borrowed_spans(
    text_len: usize,
    storage: &SpanStorage,
    offset: usize,
    output: &mut Vec<DisplaySpan>,
) {
    match storage {
        SpanStorage::Scalar(role) => {
            output.push(DisplaySpan { range: offset..offset + text_len, role: *role });
        }
        SpanStorage::Nested(spans) => {
            for span in spans {
                output.push(DisplaySpan {
                    range: offset + span.range.start..offset + span.range.end,
                    role: span.role,
                });
            }
        }
    }
}

fn push_toml_string(output: &mut String, value: &str) {
    output.push('"');
    for character in value.chars() {
        match character {
            '"' => output.push_str("\\\""),
            '\\' => output.push_str("\\\\"),
            '\u{8}' => output.push_str("\\b"),
            '\t' => output.push_str("\\t"),
            '\n' => output.push_str("\\n"),
            '\u{c}' => output.push_str("\\f"),
            '\r' => output.push_str("\\r"),
            character
                if character.is_control()
                    || matches!(character, '\u{2028}' | '\u{2029}') =>
            {
                let codepoint = character as u32;
                if codepoint <= 0xffff {
                    output.push_str(&format!("\\u{codepoint:04X}"));
                } else {
                    output.push_str(&format!("\\U{codepoint:08X}"));
                }
            }
            character => output.push(character),
        }
    }
    output.push('"');
}

fn push_toml_key(output: &mut String, key: &str) -> std::ops::Range<usize> {
    let start = output.len();
    if !key.is_empty()
        && key
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_' || byte == b'-')
    {
        output.push_str(key);
    } else {
        push_toml_string(output, key);
    }
    start..output.len()
}

/// One scalar raw member selected by a closed projection tree (`CQC-API-02`).
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum MemberScalar<'a> {
    Boolean(bool),
    Integer(i64),
    Unsigned(u64),
    Float(f64),
    String(&'a str),
}

/// Owner-readable restricted tree containing only statically selected raw members (`CQC-API-02`).
///
/// Values borrow the selected snapshot through the payload and never expose the enclosing document,
/// unselected siblings, or full-field facts.
#[derive(Clone, Debug, PartialEq)]
pub enum MemberValue<'a> {
    /// The selected member is absent from the selected snapshot.
    Absent,
    /// The selected member is explicitly null; distinct from absence for owner null policy.
    Null,
    Scalar(MemberScalar<'a>),
    Fields(Vec<(&'static str, MemberValue<'a>)>),
    Map(Vec<(&'a str, MemberValue<'a>)>),
    Array(Vec<MemberValue<'a>>),
}

/// Effective layer category supplying a proven configuration value (`CQC-API-05`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EffectiveOrigin {
    Global,
    Workspace,
    Mixed,
}

/// Whether safe source layers contributed to a complete presentation closure (`CQC-API-02`, `CQC-ACC-08`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SourceFlags {
    pub built_in_default: bool,
    pub preset_default: bool,
    pub file: bool,
    pub preset_override: bool,
    pub environment_override: bool,
    pub extension_override: bool,
    pub temporary_overlay: bool,
    pub project_shared_file: bool,
    pub project_shared_extension: bool,
    pub project_shared_temporary_overlay: bool,
    pub project_local_file: bool,
    pub project_local_extension: bool,
    pub project_local_temporary_overlay: bool,
}

impl SourceFlags {
    /// Classifies proven effective flags without treating built-in defaults as global configuration.
    pub fn effective_origin(self) -> EffectiveOrigin {
        let workspace = self.project_shared_file
            || self.project_shared_extension
            || self.project_shared_temporary_overlay
            || self.project_local_file
            || self.project_local_extension
            || self.project_local_temporary_overlay;
        let global = self.preset_default
            || self.file
            || self.preset_override
            || self.environment_override
            || self.extension_override
            || self.temporary_overlay;
        match (workspace, global) {
            (true, true) => EffectiveOrigin::Mixed,
            (true, false) => EffectiveOrigin::Workspace,
            (false, _) => EffectiveOrigin::Global,
        }
    }

    /// Merges proven source contributions from multiple fields without losing any layer category.
    pub fn union(self, other: Self) -> Self {
        Self {
            built_in_default: self.built_in_default || other.built_in_default,
            preset_default: self.preset_default || other.preset_default,
            file: self.file || other.file,
            preset_override: self.preset_override || other.preset_override,
            environment_override: self.environment_override || other.environment_override,
            extension_override: self.extension_override || other.extension_override,
            temporary_overlay: self.temporary_overlay || other.temporary_overlay,
            project_shared_file: self.project_shared_file || other.project_shared_file,
            project_shared_extension: self.project_shared_extension || other.project_shared_extension,
            project_shared_temporary_overlay: self.project_shared_temporary_overlay
                || other.project_shared_temporary_overlay,
            project_local_file: self.project_local_file || other.project_local_file,
            project_local_extension: self.project_local_extension || other.project_local_extension,
            project_local_temporary_overlay: self.project_local_temporary_overlay
                || other.project_local_temporary_overlay,
        }
    }

    /// Three-flag `project-shared` `--source` predicate over effective flags only (`CQC-API-02`).
    pub fn matches_project_shared_filter(self) -> bool {
        self.project_shared_file
            || self.project_shared_extension
            || self.project_shared_temporary_overlay
    }

    /// Three-flag `project-local` `--source` predicate over effective flags only (`CQC-API-02`).
    pub fn matches_project_local_filter(self) -> bool {
        self.project_local_file
            || self.project_local_extension
            || self.project_local_temporary_overlay
    }
}

/// A fail-closed value disclosure (`CQC-API-02`, `CQC-ACC-08`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disclosure<T> {
    Known(T),
    Withheld,
}

/// One complete, safe projection for an exact registered key (`CQC-API-02`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PresentationRow {
    pub key: PresentationKey,
    pub default: Disclosure<Option<SafeDisplayValue>>,
    pub effective: Disclosure<SafeDisplayValue>,
    pub apply: Disclosure<ApplyTiming>,
    pub pending: Disclosure<Option<SafeDisplayValue>>,
    pub pending_source: Disclosure<SourceFlags>,
    pub origin: Disclosure<Option<SafeDisplayValue>>,
    pub origin_source: Disclosure<SourceFlags>,
    pub source: Disclosure<SourceFlags>,
    pub effective_origin: Disclosure<EffectiveOrigin>,
}

impl PresentationRow {
    /// Builds a root row; `pending`, `origin`, and their source flags are filled only by attested
    /// auxiliary views (`CQC-API-02`).
    pub fn new(
        key: PresentationKey,
        default: Disclosure<Option<SafeDisplayValue>>,
        effective: Disclosure<SafeDisplayValue>,
        apply: Disclosure<ApplyTiming>,
        source: Disclosure<SourceFlags>,
    ) -> Self {
        Self {
            key,
            default,
            effective,
            apply,
            pending: Disclosure::Withheld,
            pending_source: Disclosure::Withheld,
            origin: Disclosure::Withheld,
            origin_source: Disclosure::Withheld,
            source,
            effective_origin: effective_origin_for_source(source),
        }
    }

    /// Builds a source-independent default-only row for no-Loader presentation (`CQC-API-02`).
    pub fn default_only(key: PresentationKey, default: Option<SafeDisplayValue>) -> Self {
        Self {
            key,
            default: Disclosure::Known(default),
            effective: Disclosure::Withheld,
            apply: Disclosure::Withheld,
            pending: Disclosure::Withheld,
            pending_source: Disclosure::Withheld,
            origin: Disclosure::Withheld,
            origin_source: Disclosure::Withheld,
            source: Disclosure::Withheld,
            effective_origin: Disclosure::Withheld,
        }
    }
}

fn effective_origin_for_source(source: Disclosure<SourceFlags>) -> Disclosure<EffectiveOrigin> {
    match source {
        Disclosure::Known(source) => Disclosure::Known(source.effective_origin()),
        Disclosure::Withheld => Disclosure::Withheld,
    }
}


/// Value-free source evidence for one exact declared field path (`CQC-API-02`, `CQC-ACC-08`).
#[derive(Clone)]
pub struct FieldSourceEvidence {
    pub path: FieldPath,
    pub source: SourceFlags,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PendingOrigin {
    CoreAdmission,
    ExactPin,
}

/// Complete Core pending-path observation bound to one snapshot identity (`CQC-API-02`, `CQC-ACC-08`).
pub struct PendingObservation {
    snapshot: Arc<ConfigSnapshot>,
    paths: Vec<ConfigPath>,
    origin: PendingOrigin,
}

impl PendingObservation {
    /// Binds Core's complete pending set sampled during admission to its selected snapshot (`CQC-ACC-08`).
    pub fn from_core_admission(
        snapshot: Arc<ConfigSnapshot>,
        pending_paths: Vec<ConfigPath>,
    ) -> Self {
        Self { snapshot, paths: pending_paths, origin: PendingOrigin::CoreAdmission }
    }

    /// Binds independently proven pending evidence to this exact pinned snapshot (`CQC-ACC-08`).
    pub fn from_exact_pin(
        snapshot: Arc<ConfigSnapshot>,
        pending_paths: Vec<ConfigPath>,
    ) -> Self {
        Self { snapshot, paths: pending_paths, origin: PendingOrigin::ExactPin }
    }
}

/// Exact key, selector, view, and projection binding required for member-selected evidence (`CQC-API-02`).
#[derive(Clone, Copy, PartialEq, Eq)]
struct MemberEvidenceBinding {
    key: PresentationKey,
    selection: MemberSelection,
    view: PresentationView,
    projection: PresentationProjection,
}

/// Source and pending evidence supplied for one view; unbound evidence is never disclosable (`CQC-API-02`, `CQC-ACC-08`).
pub struct EvidenceSet {
    field_sources: Vec<FieldSourceEvidence>,
    pending_observation: Option<PendingObservation>,
    required_fields: Vec<FieldPath>,
    source_complete: bool,
    pending_value: Disclosure<bool>,
    member_binding: Option<MemberEvidenceBinding>,
}

impl EvidenceSet {
    /// Builds unbound evidence; the payload scopes it to verified metadata (`CQC-API-02`).
    pub fn new(
        field_sources: impl IntoIterator<Item = FieldSourceEvidence>,
        pending_observation: Option<PendingObservation>,
    ) -> Self {
        Self {
            field_sources: field_sources.into_iter().collect(),
            pending_observation,
            required_fields: Vec::new(),
            source_complete: false,
            pending_value: Disclosure::Withheld,
            member_binding: None,
        }
    }

    /// Builds exact key/selector/view/projection-bound evidence for a member-selected presentation (`CQC-API-02`).
    pub fn new_member_selection(
        view: PresentationView,
        key: PresentationKey,
        selection: MemberSelection,
        projection: PresentationProjection,
        field_sources: impl IntoIterator<Item = FieldSourceEvidence>,
        pending_observation: Option<PendingObservation>,
    ) -> Self {
        Self {
            field_sources: field_sources.into_iter().collect(),
            pending_observation,
            required_fields: Vec::new(),
            source_complete: false,
            pending_value: Disclosure::Withheld,
            member_binding: Some(MemberEvidenceBinding {
                key,
                selection,
                view,
                projection,
            }),
        }
    }

    /// Binds evidence to verified metadata's member selector; whole-field metadata remains unbound (`CQC-API-02`).
    pub fn for_member_selection(
        metadata: &PresentationMetadata,
        view: PresentationView,
        projection: PresentationProjection,
        field_sources: impl IntoIterator<Item = FieldSourceEvidence>,
        pending_observation: Option<PendingObservation>,
    ) -> Self {
        let member_binding = metadata.member_selection().map(|selection| MemberEvidenceBinding {
            key: *metadata.key(),
            selection: *selection,
            view,
            projection,
        });
        Self {
            field_sources: field_sources.into_iter().collect(),
            pending_observation,
            required_fields: Vec::new(),
            source_complete: false,
            pending_value: Disclosure::Withheld,
            member_binding,
        }
    }

    /// Returns flags only for a field in the complete verified closure (`CQC-ACC-08`).
    pub fn source(&self, field: &DeclaredField) -> Disclosure<SourceFlags> {
        self.source_path(field.path())
    }

    /// Returns pending only when all evidence is complete and exact-view-bound (`CQC-ACC-08`).
    pub fn pending(&self) -> Disclosure<bool> {
        if self.member_binding.is_some() || !self.is_complete() {
            Disclosure::Withheld
        } else {
            self.pending_value
        }
    }

    fn admitted_pending(&self) -> Disclosure<bool> {
        if self.is_complete() { self.pending_value } else { Disclosure::Withheld }
    }

    fn source_flags(&self) -> Disclosure<SourceFlags> {
        if !self.is_complete() {
            return Disclosure::Withheld;
        }
        let mut combined = SourceFlags::default();
        for path in &self.required_fields {
            let Disclosure::Known(source) = self.source_path(path) else {
                return Disclosure::Withheld;
            };
            combined = combined.union(source);
        }
        Disclosure::Known(combined)
    }


    fn for_selected_view(
        metadata: &PresentationMetadata,
        view: PresentationView,
        selected_snapshot: &Arc<ConfigSnapshot>,
        evidence: PresentationEvidence,
    ) -> Self {
        let PresentationEvidence { snapshot, evidence: raw } = evidence;
        let exact_evidence = snapshot
            .as_ref()
            .is_some_and(|snapshot| Arc::ptr_eq(snapshot, selected_snapshot));
        let required_fields: Vec<_> = metadata
            .field_closure()
            .iter()
            .map(|field| *field.path())
            .collect();
        let restart_paths = metadata.restart_paths().to_vec();
        let expected_member = metadata.member_selection().copied();
        let member_binding = match expected_member {
            Some(selection) => raw.member_binding.filter(|binding| {
                same_presentation_key(&binding.key, metadata.key())
                    && binding.selection == selection
                    && binding.view == view
                    && binding.projection == PresentationProjection::Selected
            }),
            None => None,
        };
        let member_evidence_valid = match expected_member {
            Some(_) => member_binding.is_some(),
            None => raw.member_binding.is_none(),
        };
        let source_complete = member_evidence_valid
            && match expected_member {
                Some(_) => {
                    exact_evidence
                        && has_complete_source_evidence(&required_fields, &raw.field_sources)
                }
                None => {
                    required_fields.is_empty()
                        || (exact_evidence
                            && has_complete_source_evidence(
                                &required_fields,
                                &raw.field_sources,
                            ))
                }
            };
        let pending_value = pending_for_view(
            view,
            selected_snapshot,
            exact_evidence,
            &restart_paths,
            raw.pending_observation.as_ref(),
        );

        Self {
            field_sources: raw.field_sources,
            pending_observation: None,
            required_fields,
            source_complete,
            pending_value,
            member_binding,
        }
    }

    /// Gates one auxiliary private view by complete evidence for the metadata closure (`CQC-API-02`).
    fn for_auxiliary_view(
        metadata: &PresentationMetadata,
        view: PresentationView,
        projection: PresentationProjection,
        raw: EvidenceSet,
    ) -> Option<Self> {
        let required_fields: Vec<_> = metadata
            .field_closure()
            .iter()
            .map(|field| *field.path())
            .collect();
        let expected_member = metadata.member_selection().copied();
        let member_binding = match expected_member {
            Some(selection) => raw.member_binding.filter(|binding| {
                same_presentation_key(&binding.key, metadata.key())
                    && binding.selection == selection
                    && binding.view == view
                    && binding.projection == projection
            }),
            None => None,
        };
        let member_evidence_valid = match expected_member {
            Some(_) => member_binding.is_some(),
            None => raw.member_binding.is_none(),
        };
        if !member_evidence_valid {
            return None;
        }
        let source_complete = required_fields.is_empty()
            || has_complete_source_evidence(&required_fields, &raw.field_sources);
        if !source_complete {
            return None;
        }
        Some(Self {
            field_sources: raw.field_sources,
            pending_observation: None,
            required_fields,
            source_complete: true,
            pending_value: Disclosure::Known(false),
            member_binding,
        })
    }

    fn source_path(&self, path: &FieldPath) -> Disclosure<SourceFlags> {
        if !self.is_complete()
            || !self.required_fields.iter().any(|required| same_field_path(required, path))
        {
            return Disclosure::Withheld;
        }
        let mut found = None;
        for evidence in &self.field_sources {
            if same_field_path(&evidence.path, path) {
                if found.is_some() {
                    return Disclosure::Withheld;
                }
                found = Some(evidence.source);
            }
        }
        found.map_or(Disclosure::Withheld, Disclosure::Known)
    }

    fn is_complete(&self) -> bool {
        self.source_complete && matches!(self.pending_value, Disclosure::Known(_))
    }
}

/// Evidence bound to the exact snapshot that produced it (`CQC-API-02`, `CQC-ACC-08`).
pub struct PresentationEvidence {
    snapshot: Option<Arc<ConfigSnapshot>>,
    evidence: EvidenceSet,
}

impl PresentationEvidence {
    /// Binds field and pending evidence to this exact snapshot identity (`CQC-ACC-08`).
    pub fn from_exact_view(snapshot: Arc<ConfigSnapshot>, evidence: EvidenceSet) -> Self {
        Self { snapshot: Some(snapshot), evidence }
    }

    /// Binds member-selected effective evidence to exact metadata, view, selector, and snapshot (`CQC-API-02`).
    pub fn from_member_selection(
        snapshot: Arc<ConfigSnapshot>,
        metadata: &PresentationMetadata,
        view: PresentationView,
        field_sources: impl IntoIterator<Item = FieldSourceEvidence>,
        pending_observation: Option<PendingObservation>,
    ) -> Self {
        Self::from_exact_view(
            snapshot,
            EvidenceSet::for_member_selection(
                metadata,
                view,
                PresentationProjection::Selected,
                field_sources,
                pending_observation,
            ),
        )
    }

    /// Marks provenance explicitly unknown, not known absent (`CQC-ACC-08`).
    pub fn unknown() -> Self {
        Self { snapshot: None, evidence: EvidenceSet::new(Vec::new(), None) }
    }
}

/// Auxiliary projection role attached to one admitted root input (`CQC-API-02`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuxiliaryRole {
    /// Accepted desired restart-difference value (`pending`).
    Pending,
    /// Next lower supplying layer below the active winner (`origin`).
    Origin,
}

/// Independently attested private view for an auxiliary projection (`CQC-API-02`).
pub enum AuxiliaryInput {
    /// Proven independent view with its own snapshot identity and field evidence.
    Proven {
        snapshot: Arc<ConfigSnapshot>,
        evidence: EvidenceSet,
    },
    /// Proven absence of an auxiliary projection for this role.
    Absent,
}

impl AuxiliaryInput {
    /// Attests one auxiliary private view bound to its own exact snapshot (`CQC-API-02`).
    pub fn from_exact_view(snapshot: Arc<ConfigSnapshot>, evidence: EvidenceSet) -> Self {
        Self::Proven { snapshot, evidence }
    }

    /// Attests one auxiliary private view from exact closure field evidence (`CQC-API-02`).
    pub fn from_field_sources(
        snapshot: Arc<ConfigSnapshot>,
        field_sources: impl IntoIterator<Item = FieldSourceEvidence>,
    ) -> Self {
        Self::Proven {
            snapshot,
            evidence: EvidenceSet::new(field_sources, None),
        }
    }

    /// Attests one member-selected auxiliary view bound to exact metadata, view, and projection (`CQC-API-02`).
    pub fn from_member_sources(
        snapshot: Arc<ConfigSnapshot>,
        metadata: &PresentationMetadata,
        view: PresentationView,
        projection: PresentationProjection,
        field_sources: impl IntoIterator<Item = FieldSourceEvidence>,
    ) -> Self {
        Self::Proven {
            snapshot,
            evidence: EvidenceSet::for_member_selection(
                metadata,
                view,
                projection,
                field_sources,
                None,
            ),
        }
    }
}

/// Which view one projection payload presents to its owner callback (`CQC-API-02`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PresentationProjection {
    Selected,
    Pending,
    Origin,
}

/// One selected view and its evidence; the snapshot is never exposed to callbacks (`CQC-API-02`, `CQC-ACC-08`).
pub struct PresentationInput {
    view: PresentationView,
    snapshot: Arc<ConfigSnapshot>,
    evidence: PresentationEvidence,
    pending: Option<AuxiliaryInput>,
    origin: Option<AuxiliaryInput>,
}

impl PresentationInput {
    /// Binds evidence to one selected effective or pinned snapshot (`CQC-ACC-08`).
    pub fn from_selected_view(
        view: PresentationView,
        snapshot: Arc<ConfigSnapshot>,
        evidence: PresentationEvidence,
    ) -> Self {
        Self {
            view,
            snapshot,
            evidence,
            pending: None,
            origin: None,
        }
    }

    /// Attaches an independently attested auxiliary view for pending or origin (`CQC-API-02`).
    pub fn with_auxiliary(mut self, role: AuxiliaryRole, input: AuxiliaryInput) -> Self {
        match role {
            AuxiliaryRole::Pending => self.pending = Some(input),
            AuxiliaryRole::Origin => self.origin = Some(input),
        }
        self
    }
}

/// Hook payload for one exact request. It exposes only declared root facts and safe evidence (`CQC-API-02`).
pub struct ConfigPresentationPayload {
    request: PresentationRequest,
    graph: BindingGraph,
    snapshot: Arc<ConfigSnapshot>,
    evaluation: Option<OwnerEvaluation>,
    evidence: EvidenceSet,
    rows: Vec<PresentationRow>,
    failed: bool,
    projection: PresentationProjection,
    auxiliary_rejected: bool,
    default_only: bool,
    default_fact: Option<FactId>,
    default_evaluated: bool,
}

impl ConfigPresentationPayload {
    /// Selects canonical metadata from a verified graph and binds evidence to the input snapshot (`CQC-ACC-08`).
    pub fn new(
        request: PresentationRequest,
        input: PresentationInput,
        graph: BindingGraph,
    ) -> CoreResult<Self> {
        if request.view != input.view {
            return Err(CoreError::Config("presentation view does not match selected input".to_string()));
        }
        let Some(metadata) = graph.presentation_metadata(request.metadata.key()) else {
            return Err(CoreError::Config("presentation key is not registered".to_string()));
        };
        let request = PresentationRequest { view: request.view, metadata: metadata.clone() };
        let evidence = EvidenceSet::for_selected_view(
            &request.metadata,
            input.view,
            &input.snapshot,
            input.evidence,
        );
        Ok(Self::from_parts(
            request,
            graph,
            input.snapshot,
            evidence,
            PresentationProjection::Selected,
        ))
    }

    fn from_parts(
        request: PresentationRequest,
        graph: BindingGraph,
        snapshot: Arc<ConfigSnapshot>,
        evidence: EvidenceSet,
        projection: PresentationProjection,
    ) -> Self {
        let default_only =
            projection == PresentationProjection::Selected && !evidence.is_complete();
        let default_fact = if default_only {
            graph.source_free_default_fact(request.metadata.key())
        } else {
            None
        };
        Self {
            request,
            graph,
            snapshot,
            evaluation: None,
            evidence,
            rows: Vec::new(),
            failed: false,
            projection,
            auxiliary_rejected: false,
            default_only,
            default_fact,
            default_evaluated: false,
        }
    }

    /// Returns the exact selected key and metadata (`CQC-API-02`).
    pub fn request(&self) -> &PresentationRequest {
        &self.request
    }

    /// Returns which projection role this payload supplies (`CQC-API-02`).
    pub fn projection(&self) -> PresentationProjection {
        self.projection
    }

    /// Whether incomplete root evidence permits only source-independent defaults (`CQC-API-02`).
    pub fn is_default_only(&self) -> bool {
        self.default_only
    }

    /// Evaluates a direct root only after proving owner and complete exact-view evidence (`CQC-ACC-08`).
    pub fn evaluation<T: Send + Sync + 'static>(
        &mut self,
        owner: &OwnerRegistration,
        key: &PresentationKey,
        fact: &FactKey<T>,
    ) -> CoreResult<Option<Arc<T>>> {
        if let Err(error) = self.graph.verify_presentation_owner(owner, key) {
            self.discard();
            return Err(error);
        }
        if self.failed {
            return Err(CoreError::Config("presentation payload has failed".to_string()));
        }
        if !same_presentation_key(key, self.request.metadata.key()) {
            return self.reject("presentation key does not match request");
        }
        if self.projection != PresentationProjection::Selected && self.auxiliary_rejected {
            return Ok(None);
        }
        if self.default_only {
            if self.default_fact != Some(fact.id()) {
                return Ok(None);
            }
            self.ensure_evaluation(key)?;
            let Some(value) = self.evaluate_presentation_fact(fact)? else {
                return Ok(None);
            };
            self.default_evaluated = true;
            return Ok(Some(value));
        }
        if self.request.metadata.member_selection().is_some() {
            return self.reject(
                "member-selected presentation cannot evaluate full-field facts",
            );
        }
        if !self.evidence.is_complete() {
            return Ok(None);
        }
        self.ensure_evaluation(key)?;
        self.evaluate_presentation_fact(fact)
    }

    /// Reads only the statically selected members of this exact key's field after admission
    /// (`CQC-API-02`).
    ///
    /// Returns `None` when no member selection applies, when complete exact-view evidence is not
    /// admitted, for source-independent default-only projections, or when the selected raw shape
    /// does not match the closed selection tree. Selected fields that are missing appear as
    /// [`MemberValue::Absent`]. Wrong owner or key proof is rejected and discards staged output.
    pub fn selected_members(
        &mut self,
        owner: &OwnerRegistration,
        key: &PresentationKey,
    ) -> CoreResult<Option<MemberValue<'_>>> {
        if let Err(error) = self.graph.verify_presentation_owner(owner, key) {
            self.discard();
            return Err(error);
        }
        if self.failed {
            return Err(CoreError::Config("presentation payload has failed".to_string()));
        }
        let selected_key = *self.request.metadata.key();
        if !same_presentation_key(key, &selected_key) {
            return self.reject("presentation key does not match request");
        }
        if self.projection != PresentationProjection::Selected && self.auxiliary_rejected {
            return Ok(None);
        }
        if self.default_only || !self.evidence.is_complete() {
            return Ok(None);
        }
        let Some(selection) = self.request.metadata.member_selection().copied() else {
            return Ok(None);
        };
        if selection.is_hidden() {
            return Ok(None);
        }
        let target = self.request.metadata.key().path();
        let root = match raw_member_at(self.snapshot.document(), target) {
            Ok(Some(root)) => root,
            Ok(None) => return Ok(Some(MemberValue::Absent)),
            Err(()) => return Ok(None),
        };
        Ok(project_member_value(Some(root), selection))
    }

    fn evaluate_presentation_fact<T: Send + Sync + 'static>(
        &mut self,
        fact: &FactKey<T>,
    ) -> CoreResult<Option<Arc<T>>> {
        let outcome = {
            let evaluation = self
                .evaluation
                .as_ref()
                .expect("presentation evaluation initialized");
            if self.projection == PresentationProjection::Selected {
                evaluation
                    .get_presentation_fact(fact)
                    .map(PresentationFact::Value)
            } else {
                evaluation.get_presentation_fact_outcome(fact)
            }
        };
        match outcome {
            Ok(PresentationFact::Value(value)) => Ok(Some(value)),
            Ok(PresentationFact::Rejected(_error)) => {
                self.auxiliary_rejected = true;
                self.rows.clear();
                self.evaluation = None;
                Ok(None)
            }
            Err(error) => {
                self.discard();
                Err(error)
            }
        }
    }

    fn ensure_evaluation(&mut self, key: &PresentationKey) -> CoreResult<()> {
        if self.evaluation.is_none() {
            let result = if self.default_only {
                let Some(default_fact) = self.default_fact else {
                    return Ok(());
                };
                self.graph.evaluation_for_default_only_presentation(
                    Arc::clone(&self.snapshot),
                    key,
                    default_fact,
                )
            } else {
                self.graph
                    .evaluation_for_presentation(Arc::clone(&self.snapshot), key)
            };
            match result {
                Ok(evaluation) => self.evaluation = Some(evaluation),
                Err(error) => {
                    self.discard();
                    return Err(error);
                }
            }
        }
        Ok(())
    }

    /// Returns evidence scoped to the request's complete transitive closures (`CQC-ACC-08`).
    pub fn evidence(&self) -> &EvidenceSet {
        &self.evidence
    }

    /// Adds a row only for the proven owner and selected key; errors clear partial output (`CQC-ACC-09`).
    pub fn push(&mut self, owner: &OwnerRegistration, mut row: PresentationRow) -> CoreResult<()> {
        row.effective_origin = effective_origin_for_source(row.source);
        if let Err(error) = self.graph.verify_presentation_owner(owner, &row.key) {
            self.discard();
            return Err(error);
        }
        if self.failed {
            return Err(CoreError::Config("presentation payload has failed".to_string()));
        }
        let selected_key = self.request.metadata.key();
        if !same_presentation_key(&row.key, selected_key) {
            return self.reject("presentation row key does not match request");
        }
        if self.projection != PresentationProjection::Selected && self.auxiliary_rejected {
            return Ok(());
        }
        if self.default_only {
            if !self.default_evaluated || !is_default_only_row(&row) {
                return Ok(());
            }
            return self.stage_row(row);
        }
        if !self.evidence.is_complete() {
            return Ok(());
        }
        if is_default_only_row(&row) {
            return Ok(());
        }
        if self.projection == PresentationProjection::Selected {
            if let Disclosure::Known(source) = row.source {
                if self.evidence.source_flags() != Disclosure::Known(source) {
                    return self.reject("presentation source does not match evidence");
                }
            }
        }
        self.stage_row(row)
    }

    fn stage_row(&mut self, row: PresentationRow) -> CoreResult<()> {
        if self.rows.iter().any(|existing| {
            same_presentation_key(&existing.key, &row.key)
                || same_field_path(&existing.key.path(), &row.key.path())
        }) {
            return self.reject("duplicate presentation row");
        }
        self.rows.push(row);
        Ok(())
    }

    fn reject<T>(&mut self, message: &'static str) -> CoreResult<T> {
        self.discard();
        Err(CoreError::Config(message.to_string()))
    }

    fn discard(&mut self) {
        self.failed = true;
        self.rows.clear();
        self.evaluation = None;
    }
}

fn is_default_only_row(row: &PresentationRow) -> bool {
    matches!(row.default, Disclosure::Known(_))
        && matches!(row.effective, Disclosure::Withheld)
        && matches!(row.apply, Disclosure::Withheld)
        && matches!(row.pending, Disclosure::Withheld)
        && matches!(row.pending_source, Disclosure::Withheld)
        && matches!(row.origin, Disclosure::Withheld)
        && matches!(row.origin_source, Disclosure::Withheld)
        && matches!(row.source, Disclosure::Withheld)
}

struct PresentationBatchEntry {
    request: PresentationRequest,
    input: Option<PresentationInput>,
    row: Option<PresentationRow>,
}

/// One canonical dispatch gate for all exact keys selected by an inspection (`CQC-API-02`).
pub struct PresentationBatch {
    graph: BindingGraph,
    entries: Vec<PresentationBatchEntry>,
    failed: bool,
}

impl PresentationBatch {
    /// Validates one selected snapshot/view and scopes independent evidence to each exact key (`CQC-ACC-09`).
    pub fn new(
        entries: Vec<(PresentationRequest, PresentationInput)>,
        graph: BindingGraph,
    ) -> CoreResult<Self> {
        let mut selected_snapshot: Option<Arc<ConfigSnapshot>> = None;
        let mut selected_view = None;
        let mut presentation_keys = BTreeSet::new();
        let mut presentation_paths = BTreeSet::new();
        let mut batch_entries = Vec::with_capacity(entries.len());

        for (mut request, input) in entries {
            if request.view != input.view {
                return Err(CoreError::Config(
                    "presentation view does not match selected input".to_string(),
                ));
            }
            if selected_view.is_some_and(|view| view != input.view) {
                return Err(CoreError::Config(
                    "presentation batch mixes selected views".to_string(),
                ));
            }
            selected_view = Some(input.view);

            if let Some(snapshot) = &selected_snapshot {
                if !Arc::ptr_eq(snapshot, &input.snapshot) {
                    return Err(CoreError::Config(
                        "presentation batch mixes selected snapshots".to_string(),
                    ));
                }
            } else {
                selected_snapshot = Some(Arc::clone(&input.snapshot));
            }

            let Some(metadata) = graph.presentation_metadata(request.metadata.key()) else {
                return Err(CoreError::Config("presentation key is not registered".to_string()));
            };
            let key = *metadata.key();
            if !presentation_keys.insert(key) {
                return Err(CoreError::Config("duplicate presentation key".to_string()));
            }
            if !presentation_paths.insert(key.path()) {
                return Err(CoreError::Config("duplicate presentation path".to_string()));
            }
            request.metadata = metadata.clone();
            batch_entries.push(PresentationBatchEntry {
                request,
                input: Some(input),
                row: None,
            });
        }

        batch_entries.sort_by_key(|entry| {
            let key = entry.request.metadata.key();
            (key.name(), key.path())
        });

        Ok(Self { graph, entries: batch_entries, failed: false })
    }

    /// Projects every selected key owned by this exact registration, in metadata order (`CQC-ACC-09`).
    pub fn for_owner(
        &mut self,
        owner: &OwnerRegistration,
        mut project: impl FnMut(&mut ConfigPresentationPayload) -> CoreResult<()>,
    ) -> CoreResult<()> {
        if self.failed {
            return Err(CoreError::Config("presentation batch has failed".to_string()));
        }

        let result = catch_unwind(AssertUnwindSafe(|| {
            let graph = &self.graph;
            for entry in &mut self.entries {
                let key = entry.request.metadata.key();
                if !graph.presentation_owner_matches(owner, key)? {
                    continue;
                }
                let Some(input) = entry.input.take() else {
                    continue;
                };
                let PresentationInput {
                    view,
                    snapshot,
                    evidence,
                    pending: pending_aux,
                    origin: origin_aux,
                } = input;
                let root_evidence = EvidenceSet::for_selected_view(
                    &entry.request.metadata,
                    view,
                    &snapshot,
                    evidence,
                );
                let root_pending = root_evidence.admitted_pending();
                let member_selected = entry.request.metadata.member_selection().is_some();
                let mut payload = ConfigPresentationPayload::from_parts(
                    entry.request.clone(),
                    graph.clone(),
                    snapshot,
                    root_evidence,
                    PresentationProjection::Selected,
                );
                let default_only = payload.default_only;
                project(&mut payload)?;
                if payload.failed {
                    return Err(CoreError::Config("presentation payload has failed".to_string()));
                }
                if let Some(mut row) = payload.rows.pop() {
                    let mut pending_value = Disclosure::Withheld;
                    let mut pending_source = Disclosure::Withheld;
                    let mut origin_value = Disclosure::Withheld;
                    let mut origin_source = Disclosure::Withheld;
                    if !default_only && view == PresentationView::Effective {
                        match root_pending {
                            Disclosure::Known(false) => {
                                pending_value = Disclosure::Known(None);
                            }
                            Disclosure::Known(true) => match pending_aux {
                                None | Some(AuxiliaryInput::Absent) => {}
                                Some(AuxiliaryInput::Proven { snapshot, evidence }) => {
                                    (pending_value, pending_source) = project_auxiliary(
                                        graph,
                                        &entry.request,
                                        snapshot,
                                        evidence,
                                        PresentationProjection::Pending,
                                        &mut project,
                                    )?;
                                }
                            },
                            Disclosure::Withheld => {}
                        }
                        if member_selected {
                            pending_value = match pending_value {
                                Disclosure::Known(Some(pending)) => match &row.effective {
                                    Disclosure::Known(effective) => {
                                        if pending == *effective {
                                            pending_source = Disclosure::Withheld;
                                            Disclosure::Known(None)
                                        } else {
                                            Disclosure::Known(Some(pending))
                                        }
                                    }
                                    Disclosure::Withheld => {
                                        pending_source = Disclosure::Withheld;
                                        Disclosure::Withheld
                                    }
                                },
                                Disclosure::Known(None) => {
                                    pending_source = Disclosure::Withheld;
                                    Disclosure::Known(None)
                                }
                                Disclosure::Withheld => {
                                    pending_source = Disclosure::Withheld;
                                    Disclosure::Withheld
                                }
                            };
                        }
                        (origin_value, origin_source) = match origin_aux {
                            None => (Disclosure::Withheld, Disclosure::Withheld),
                            Some(AuxiliaryInput::Absent) => {
                                (Disclosure::Known(None), Disclosure::Withheld)
                            }
                            Some(AuxiliaryInput::Proven { snapshot, evidence }) => {
                                project_auxiliary(
                                    graph,
                                    &entry.request,
                                    snapshot,
                                    evidence,
                                    PresentationProjection::Origin,
                                    &mut project,
                                )?
                            }
                        };
                    }
                    row.pending = pending_value;
                    row.pending_source = pending_source;
                    row.origin = origin_value;
                    row.origin_source = origin_source;
                    if entry.row.is_some() {
                        return Err(CoreError::Config("duplicate presentation row".to_string()));
                    }
                    entry.row = Some(row);
                }
            }
            Ok(())
        }));

        match result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => {
                self.discard();
                Err(error)
            }
            Err(panic) => {
                self.discard();
                resume_unwind(panic)
            }
        }
    }

    /// Invokes the canonical presentation hook once and releases rows only after full continuation (`CQC-ACC-09`).
    pub async fn dispatch(mut self, scope: &Scope) -> CoreResult<Vec<PresentationRow>> {
        let outcome = scope
            .hooks()
            .trigger(&CONFIG_CONTRACT_PRESENTATION, scope, &mut self)
            .await?;
        match outcome {
            HookOutcome::Continue if !self.failed => Ok(self
                .entries
                .into_iter()
                .filter_map(|entry| entry.row)
                .collect()),
            HookOutcome::Continue => {
                Err(CoreError::Config("presentation batch has failed".to_string()))
            }
            HookOutcome::ShortCircuit => {
                self.discard();
                Ok(Vec::new())
            }
        }
    }

    fn discard(&mut self) {
        self.failed = true;
        for entry in &mut self.entries {
            entry.row = None;
            entry.input = None;
        }
    }
}

fn project_auxiliary(
    graph: &BindingGraph,
    request: &PresentationRequest,
    snapshot: Arc<ConfigSnapshot>,
    raw_evidence: EvidenceSet,
    projection: PresentationProjection,
    project: &mut impl FnMut(&mut ConfigPresentationPayload) -> CoreResult<()>,
) -> CoreResult<(Disclosure<Option<SafeDisplayValue>>, Disclosure<SourceFlags>)> {
    let Some(evidence) = EvidenceSet::for_auxiliary_view(
        &request.metadata,
        request.view,
        projection,
        raw_evidence,
    ) else {
        return Ok((Disclosure::Withheld, Disclosure::Withheld));
    };
    let source = evidence.source_flags();
    let mut payload = ConfigPresentationPayload::from_parts(
        request.clone(),
        graph.clone(),
        snapshot,
        evidence,
        projection,
    );
    project(&mut payload)?;
    if payload.failed {
        return Err(CoreError::Config("presentation payload has failed".to_string()));
    }
    if payload.auxiliary_rejected {
        return Ok((Disclosure::Withheld, Disclosure::Withheld));
    }
    match payload.rows.pop() {
        Some(row) => match (row.effective, source) {
            (Disclosure::Known(value), Disclosure::Known(flags)) => {
                Ok((Disclosure::Known(Some(value)), Disclosure::Known(flags)))
            }
            _ => Ok((Disclosure::Withheld, Disclosure::Withheld)),
        },
        None => Ok((Disclosure::Withheld, Disclosure::Withheld)),
    }
}

fn raw_member_at<'a>(
    document: &'a ConfigDocument,
    path: FieldPath,
) -> Result<Option<&'a ConfigValue>, ()> {
    let mut segments = path.segments().iter().copied();
    let Some(first) = segments.next() else {
        return Ok(None);
    };
    let Some(mut current) = document.get(first) else {
        return Ok(None);
    };
    for segment in segments {
        let Some(object) = current.as_object() else {
            return Err(());
        };
        match object.get(segment) {
            Some(value) => current = value,
            None => return Ok(None),
        }
    }
    Ok(Some(current))
}

fn project_member_value<'a>(
    value: Option<&'a ConfigValue>,
    selection: MemberSelection,
) -> Option<MemberValue<'a>> {
    if selection.is_hidden() {
        return None;
    }
    let Some(value) = value else {
        return Some(MemberValue::Absent);
    };
    if value.is_null() {
        return Some(MemberValue::Null);
    }
    match selection {
        MemberSelection::Hidden => None,
        MemberSelection::Scalar => {
            project_member_scalar(value).map(MemberValue::Scalar)
        }
        MemberSelection::Fields(fields) => {
            let object = value.as_object()?;
            let mut selected = Vec::with_capacity(fields.len());
            for (name, child) in fields {
                if child.is_hidden() {
                    continue;
                }
                let projected = project_member_value(object.get(*name), *child)?;
                selected.push((*name, projected));
            }
            Some(MemberValue::Fields(selected))
        }
        MemberSelection::Map(child) => {
            let object = value.as_object()?;
            let mut selected = Vec::with_capacity(object.len());
            for (key, item) in object {
                let projected = project_member_value(Some(item), *child)?;
                selected.push((key.as_str(), projected));
            }
            Some(MemberValue::Map(selected))
        }
        MemberSelection::Array(child) => {
            let array = value.as_array()?;
            let mut selected = Vec::with_capacity(array.len());
            for item in array {
                selected.push(project_member_value(Some(item), *child)?);
            }
            Some(MemberValue::Array(selected))
        }
    }
}

fn project_member_scalar(value: &ConfigValue) -> Option<MemberScalar<'_>> {
    if let Some(boolean) = value.as_bool() {
        return Some(MemberScalar::Boolean(boolean));
    }
    if let Some(string) = value.as_str() {
        return Some(MemberScalar::String(string));
    }
    if let Some(integer) = value.as_i64() {
        return Some(MemberScalar::Integer(integer));
    }
    if let Some(unsigned) = value.as_u64() {
        return Some(MemberScalar::Unsigned(unsigned));
    }
    if let Some(float) = value.as_f64() {
        return Some(MemberScalar::Float(float));
    }
    None
}

fn pending_for_view(
    view: PresentationView,
    selected_snapshot: &Arc<ConfigSnapshot>,
    exact_evidence: bool,
    restart_paths: &[FieldPath],
    observation: Option<&PendingObservation>,
) -> Disclosure<bool> {
    if restart_paths.is_empty() {
        return Disclosure::Known(false);
    }
    let Some(observation) = observation else {
        return Disclosure::Withheld;
    };
    let expected_origin = match view {
        PresentationView::Effective => PendingOrigin::CoreAdmission,
        PresentationView::Pinned => PendingOrigin::ExactPin,
    };
    if !exact_evidence
        || observation.origin != expected_origin
        || !Arc::ptr_eq(&observation.snapshot, selected_snapshot)
        || has_duplicate_core_paths(&observation.paths)
    {
        return Disclosure::Withheld;
    }
    Disclosure::Known(restart_paths.iter().any(|restart| {
        observation.paths.iter().any(|pending| field_matches_core_path(restart, pending))
    }))
}

fn has_complete_source_evidence(
    required_fields: &[FieldPath],
    evidence: &[FieldSourceEvidence],
) -> bool {
    for (index, required) in required_fields.iter().enumerate() {
        if required_fields[..index].iter().any(|earlier| same_field_path(earlier, required)) {
            return false;
        }
        let mut matches = 0;
        for source in evidence {
            if same_field_path(&source.path, required) {
                matches += 1;
                if matches > 1 {
                    return false;
                }
            }
        }
        if matches != 1 {
            return false;
        }
    }
    true
}

fn has_duplicate_core_paths(paths: &[ConfigPath]) -> bool {
    for (index, path) in paths.iter().enumerate() {
        if paths[..index].iter().any(|earlier| same_core_path(earlier, path)) {
            return true;
        }
    }
    false
}

fn same_presentation_key(left: &PresentationKey, right: &PresentationKey) -> bool {
    left.name() == right.name() && same_field_path(&left.path(), &right.path())
}

fn same_field_path(left: &FieldPath, right: &FieldPath) -> bool {
    left.segments() == right.segments()
}

fn same_core_path(left: &ConfigPath, right: &ConfigPath) -> bool {
    left.segments() == right.segments()
}

fn field_matches_core_path(field: &FieldPath, core: &ConfigPath) -> bool {
    field.segments().len() == core.segments().len()
        && field.segments().iter().zip(core.segments()).all(|(left, right)| *left == right)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        BindingRegistry, DisclosurePolicy, FactDeclaration, FieldAbsent, FieldDeclaration,
        FieldKey, FieldNull, OwnerDeclaration, PartialSection, PresentationDeclaration,
        SectionNull, UnknownFields,
    };

    fn constant_fact(
        _: &crate::Candidate<'_>,
        _: &crate::DeclaredInputs<'_>,
    ) -> CoreResult<u32> {
        Ok(7)
    }

    fn failing_fact(
        _: &crate::Candidate<'_>,
        _: &crate::DeclaredInputs<'_>,
    ) -> CoreResult<u32> {
        Err(CoreError::Config("test producer failed".to_string()))
    }

    fn presentation_payload(
        include_source: bool,
        fail_computation: bool,
    ) -> (ConfigPresentationPayload, PresentationKey, FactKey<u32>, OwnerRegistration) {
        let field_path = FieldPath::new(&["presentation_test", "value"]);
        let presentation_key = PresentationKey::new("presentation_test.value", field_path);
        let fact = FactKey::<u32>::new("presentation_test.value");
        let registry = BindingRegistry::new();
        let owner = registry.register_owner(OwnerDeclaration::new(
            "presentation_test",
            "presentation_test",
            "presentation_test.validate",
            crate::SectionAbsent::Reject,
            SectionNull::Reject,
            PartialSection::RequireComplete,
            UnknownFields::Reject,
            vec![FieldDeclaration::new(
                FieldKey::new("value"),
                field_path,
                fact.id(),
                None,
                FieldAbsent::Required,
                FieldNull::Reject,
                ApplyTiming::Immediate,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                crate::PersistenceSensitivity::Ordinary,
            )],
        ));
        let compute: crate::Compute<u32> = if fail_computation { failing_fact } else { constant_fact };
        owner
            .register_fact(FactDeclaration::new(
                fact,
                rcode_core::ConfigResolutionContext::new(None),
                [],
                [],
                compute,
            ))
            .unwrap();
        owner
            .register_presentation(PresentationDeclaration::new(
                presentation_key,
                "show presentation test value",
                [fact.id()],
                [],
            ))
            .unwrap();
        let graph = registry.verify().unwrap();
        let request = PresentationRequest {
            view: PresentationView::Effective,
            metadata: graph.presentation_metadata(&presentation_key).unwrap().clone(),
        };
        let snapshot = snapshot();
        let field_sources = if include_source {
            vec![FieldSourceEvidence { path: field_path, source: SourceFlags::default() }]
        } else {
            Vec::new()
        };
        let evidence = PresentationEvidence::from_exact_view(
            Arc::clone(&snapshot),
            EvidenceSet::new(field_sources, None),
        );
        let input = PresentationInput::from_selected_view(
            PresentationView::Effective,
            snapshot,
            evidence,
        );
        (
            ConfigPresentationPayload::new(request, input, graph).unwrap(),
            presentation_key,
            fact,
            owner,
        )
    }

    fn presentation_row(key: PresentationKey) -> PresentationRow {
        PresentationRow::new(
            key,
            Disclosure::Known(None),
            Disclosure::Known(SafeDisplayValue::string("safe")),
            Disclosure::Known(ApplyTiming::Immediate),
            Disclosure::Known(SourceFlags::default()),
        )
    }

    #[test]
    fn project_temporary_overlay_flags_union_origin_and_filters() {
        let shared_temp = SourceFlags {
            project_shared_temporary_overlay: true,
            ..SourceFlags::default()
        };
        let local_temp = SourceFlags {
            project_local_temporary_overlay: true,
            ..SourceFlags::default()
        };
        assert_eq!(shared_temp.effective_origin(), EffectiveOrigin::Workspace);
        assert_eq!(local_temp.effective_origin(), EffectiveOrigin::Workspace);
        assert!(shared_temp.matches_project_shared_filter());
        assert!(!shared_temp.matches_project_local_filter());
        assert!(local_temp.matches_project_local_filter());
        assert!(!local_temp.matches_project_shared_filter());

        let root_temp = SourceFlags {
            temporary_overlay: true,
            ..SourceFlags::default()
        };
        assert_eq!(root_temp.effective_origin(), EffectiveOrigin::Global);
        assert!(!root_temp.matches_project_shared_filter());
        assert!(!root_temp.matches_project_local_filter());
        assert_eq!(
            root_temp.union(shared_temp).effective_origin(),
            EffectiveOrigin::Mixed
        );

        let shared_layers = [
            SourceFlags { project_shared_file: true, ..SourceFlags::default() },
            SourceFlags { project_shared_extension: true, ..SourceFlags::default() },
            shared_temp,
        ];
        let local_layers = [
            SourceFlags { project_local_file: true, ..SourceFlags::default() },
            SourceFlags { project_local_extension: true, ..SourceFlags::default() },
            local_temp,
        ];
        for flags in shared_layers {
            assert!(flags.matches_project_shared_filter());
            assert!(!flags.matches_project_local_filter());
        }
        for flags in local_layers {
            assert!(flags.matches_project_local_filter());
            assert!(!flags.matches_project_shared_filter());
        }

        let all_thirteen = [
            SourceFlags { built_in_default: true, ..SourceFlags::default() },
            SourceFlags { preset_default: true, ..SourceFlags::default() },
            SourceFlags { file: true, ..SourceFlags::default() },
            SourceFlags { preset_override: true, ..SourceFlags::default() },
            SourceFlags { environment_override: true, ..SourceFlags::default() },
            SourceFlags { extension_override: true, ..SourceFlags::default() },
            root_temp,
            shared_layers[0],
            shared_layers[1],
            shared_temp,
            local_layers[0],
            local_layers[1],
            local_temp,
        ]
        .into_iter()
        .fold(SourceFlags::default(), SourceFlags::union);
        assert_eq!(
            all_thirteen,
            SourceFlags {
                built_in_default: true,
                preset_default: true,
                file: true,
                preset_override: true,
                environment_override: true,
                extension_override: true,
                temporary_overlay: true,
                project_shared_file: true,
                project_shared_extension: true,
                project_shared_temporary_overlay: true,
                project_local_file: true,
                project_local_extension: true,
                project_local_temporary_overlay: true,
            }
        );
        assert_eq!(all_thirteen.effective_origin(), EffectiveOrigin::Mixed);
    }

    #[test]
    fn sourced_effective_origin_uses_only_proven_effective_flags() {
        let key = PresentationKey::new("sourced_test.value", FieldPath::new(&["test", "value"]));
        let project = SourceFlags { project_shared_file: true, ..SourceFlags::default() };
        let local_project = SourceFlags { project_local_extension: true, ..SourceFlags::default() };
        let cases = [
            (SourceFlags::default(), EffectiveOrigin::Global),
            (SourceFlags { built_in_default: true, ..SourceFlags::default() }, EffectiveOrigin::Global),
            (SourceFlags { file: true, ..SourceFlags::default() }, EffectiveOrigin::Global),
            (SourceFlags { preset_default: true, ..SourceFlags::default() }, EffectiveOrigin::Global),
            (SourceFlags { temporary_overlay: true, ..SourceFlags::default() }, EffectiveOrigin::Global),
            (project, EffectiveOrigin::Workspace),
            (local_project, EffectiveOrigin::Workspace),
            (SourceFlags { project_shared_extension: true, file: true, ..SourceFlags::default() }, EffectiveOrigin::Mixed),
            (SourceFlags { project_local_file: true, preset_default: true, ..SourceFlags::default() }, EffectiveOrigin::Mixed),
        ];
        for (source, expected) in cases {
            assert_eq!(source.effective_origin(), expected);
            let row = PresentationRow::new(
                key,
                Disclosure::Known(None),
                Disclosure::Known(SafeDisplayValue::string("value")),
                Disclosure::Known(ApplyTiming::Immediate),
                Disclosure::Known(source),
            );
            assert_eq!(row.effective_origin, Disclosure::Known(expected));
        }

        let mut auxiliary_only = PresentationRow::new(
            key,
            Disclosure::Known(None),
            Disclosure::Known(SafeDisplayValue::string("value")),
            Disclosure::Known(ApplyTiming::Immediate),
            Disclosure::Known(SourceFlags { built_in_default: true, ..SourceFlags::default() }),
        );
        auxiliary_only.origin_source = Disclosure::Known(project);
        auxiliary_only.origin = Disclosure::Known(Some(SafeDisplayValue::string("lower")));
        assert_eq!(auxiliary_only.effective_origin, Disclosure::Known(EffectiveOrigin::Global));

        let withheld = PresentationRow::default_only(key, None);
        assert_eq!(withheld.source, Disclosure::Withheld);
        assert_eq!(withheld.effective_origin, Disclosure::Withheld);

        let union = SourceFlags {
            built_in_default: true,
            file: true,
            project_shared_file: true,
            ..SourceFlags::default()
        }
        .union(SourceFlags {
            preset_default: true,
            extension_override: true,
            temporary_overlay: true,
            project_shared_extension: true,
            project_shared_temporary_overlay: true,
            project_local_file: true,
            project_local_extension: true,
            project_local_temporary_overlay: true,
            preset_override: true,
            environment_override: true,
            ..SourceFlags::default()
        });
        assert_eq!(
            union,
            SourceFlags {
                built_in_default: true,
                preset_default: true,
                file: true,
                preset_override: true,
                environment_override: true,
                extension_override: true,
                temporary_overlay: true,
                project_shared_file: true,
                project_shared_extension: true,
                project_shared_temporary_overlay: true,
                project_local_file: true,
                project_local_extension: true,
                project_local_temporary_overlay: true,
            }
        );
        assert_eq!(union.effective_origin(), EffectiveOrigin::Mixed);
    }

    use rcode_core::{ConfigDocument, ConfigStore};

    fn snapshot() -> Arc<ConfigSnapshot> {
        ConfigStore::new(ConfigDocument::new()).current()
    }

    fn evidence_for(
        view: PresentationView,
        selected: &Arc<ConfigSnapshot>,
        evidence: PresentationEvidence,
        fields: Vec<FieldPath>,
        restart_paths: Vec<FieldPath>,
    ) -> EvidenceSet {
        let field_sources = evidence.evidence.field_sources;
        let snapshot = evidence.snapshot;
        let exact_evidence = snapshot
            .as_ref()
            .is_some_and(|snapshot| Arc::ptr_eq(snapshot, selected));
        let source_complete = fields.is_empty()
            || (exact_evidence && has_complete_source_evidence(&fields, &field_sources));
        let pending_value = pending_for_view(
            view,
            selected,
            exact_evidence,
            &restart_paths,
            evidence.evidence.pending_observation.as_ref(),
        );
        EvidenceSet {
            field_sources,
            pending_observation: None,
            required_fields: fields,
            source_complete,
            pending_value,
            member_binding: None,
        }
    }

    #[test]
    fn source_evidence_distinguishes_known_no_source_from_missing_closure_evidence() {
        let selected = snapshot();
        let value_path = FieldPath::new(&["settings", "value"]);
        let branch_path = FieldPath::new(&["settings", "enabled"]);
        let fields = vec![value_path, branch_path];
        let known = PresentationEvidence::from_exact_view(
            Arc::clone(&selected),
            EvidenceSet::new(
                fields
                    .iter()
                    .map(|path| FieldSourceEvidence { path: *path, source: SourceFlags::default() })
                    .collect::<Vec<_>>(),
                None,
            ),
        );
        let complete = evidence_for(
            PresentationView::Effective,
            &selected,
            known,
            fields.clone(),
            Vec::new(),
        );
        assert_eq!(complete.source_path(&value_path), Disclosure::Known(SourceFlags::default()));

        let partial = PresentationEvidence::from_exact_view(
            Arc::clone(&selected),
            EvidenceSet::new(
                vec![FieldSourceEvidence { path: value_path, source: SourceFlags::default() }],
                None,
            ),
        );
        let incomplete = evidence_for(
            PresentationView::Effective,
            &selected,
            partial,
            fields,
            Vec::new(),
        );
        assert_eq!(incomplete.source_path(&value_path), Disclosure::Withheld);
    }
    #[test]
    fn duplicate_and_evaluation_errors_discard_partial_rows() {
        let (mut duplicate, key, _, owner) = presentation_payload(true, false);
        duplicate.push(&owner, presentation_row(key)).unwrap();
        assert!(duplicate.push(&owner, presentation_row(key)).is_err());
        assert!(duplicate.rows.is_empty());

        let (mut failed, key, _, owner) = presentation_payload(true, false);
        failed.push(&owner, presentation_row(key)).unwrap();
        let undeclared = FactKey::<u32>::new("presentation_test.undeclared");
        assert!(failed.evaluation(&owner, &key, &undeclared).is_err());
        assert!(failed.rows.is_empty());
    }

    #[test]
    fn incomplete_evidence_skips_evaluation_and_row_submission() {
        let (mut payload, key, fact, owner) = presentation_payload(false, true);
        assert!(payload.evaluation(&owner, &key, &fact).unwrap().is_none());
        payload.push(&owner, presentation_row(key)).unwrap();
        assert!(payload.rows.is_empty());
    }

    #[test]
    fn callback_source_must_match_exact_evidence() {
        let (mut source_payload, key, _, owner) = presentation_payload(true, false);
        let mut row = presentation_row(key);
        row.source = Disclosure::Known(SourceFlags { file: true, ..SourceFlags::default() });
        assert!(source_payload.push(&owner, row).is_err());
        assert!(source_payload.rows.is_empty());
        let (mut extension_payload, key, _, owner) = presentation_payload(true, false);
        let mut row = presentation_row(key);
        row.source = Disclosure::Known(SourceFlags { extension_override: true, ..SourceFlags::default() });
        assert!(extension_payload.push(&owner, row).is_err());
        assert!(extension_payload.rows.is_empty());
    }

    #[test]
    fn foreign_registration_cannot_evaluate_or_submit() {
        let (mut payload, key, fact, owner) = presentation_payload(true, false);
        payload.push(&owner, presentation_row(key)).unwrap();
        let (_, _, _, foreign) = presentation_payload(true, false);
        assert!(payload.evaluation(&foreign, &key, &fact).is_err());
        assert!(payload.rows.is_empty());

        let (mut foreign_push, key, _, _) = presentation_payload(true, false);
        let (_, _, _, foreign) = presentation_payload(true, false);
        assert!(foreign_push.push(&foreign, presentation_row(key)).is_err());
        assert!(foreign_push.rows.is_empty());
    }


    #[test]
    fn pending_evidence_is_pointer_and_view_bound() {
        let selected = snapshot();
        let same_version = Arc::new((*selected).clone());
        assert_eq!(selected.version(), same_version.version());
        assert!(!Arc::ptr_eq(&selected, &same_version));

        let restart_path = FieldPath::new(&["service", "mode"]);
        let core_path = restart_path.to_core_path().unwrap();
        let active_evidence = PresentationEvidence::from_exact_view(
            Arc::clone(&selected),
            EvidenceSet::new(
                Vec::new(),
                Some(PendingObservation::from_core_admission(
                    Arc::clone(&selected),
                    vec![core_path.clone()],
                )),
            ),
        );
        let effective = evidence_for(
            PresentationView::Effective,
            &selected,
            active_evidence,
            Vec::new(),
            vec![restart_path],
        );
        assert_eq!(effective.pending(), Disclosure::Known(true));

        let active_evidence = PresentationEvidence::from_exact_view(
            Arc::clone(&selected),
            EvidenceSet::new(
                Vec::new(),
                Some(PendingObservation::from_core_admission(
                    Arc::clone(&selected),
                    vec![core_path.clone()],
                )),
            ),
        );
        let pinned = evidence_for(
            PresentationView::Pinned,
            &selected,
            active_evidence,
            Vec::new(),
            vec![restart_path],
        );
        assert_eq!(pinned.pending(), Disclosure::Withheld);
        let independent_evidence = PresentationEvidence::from_exact_view(
            Arc::clone(&selected),
            EvidenceSet::new(
                Vec::new(),
                Some(PendingObservation::from_exact_pin(
                    Arc::clone(&selected),
                    vec![core_path.clone()],
                )),
            ),
        );
        let pinned = evidence_for(
            PresentationView::Pinned,
            &selected,
            independent_evidence,
            Vec::new(),
            vec![restart_path],
        );
        assert_eq!(pinned.pending(), Disclosure::Known(true));

        let stale_evidence = PresentationEvidence::from_exact_view(
            Arc::clone(&same_version),
            EvidenceSet::new(
                Vec::new(),
                Some(PendingObservation::from_core_admission(
                    Arc::clone(&same_version),
                    vec![core_path],
                )),
            ),
        );
        let stale = evidence_for(
            PresentationView::Effective,
            &selected,
            stale_evidence,
            Vec::new(),
            vec![restart_path],
        );
        assert_eq!(stale.pending(), Disclosure::Withheld);
    }
    fn presentation_batch_fixture() -> (
        Vec<(PresentationRequest, PresentationInput)>,
        BindingGraph,
        [PresentationKey; 2],
        [FactKey<u32>; 2],
        OwnerRegistration,
    ) {
        let field_paths = [
            FieldPath::new(&["presentation_test", "alpha"]),
            FieldPath::new(&["presentation_test", "beta"]),
        ];
        let field_keys = [FieldKey::new("alpha"), FieldKey::new("beta")];
        let facts = [
            FactKey::<u32>::new("presentation_test.alpha"),
            FactKey::<u32>::new("presentation_test.beta"),
        ];
        let keys = [
            PresentationKey::new("presentation_test.alpha", field_paths[0]),
            PresentationKey::new("presentation_test.beta", field_paths[1]),
        ];
        let registry = BindingRegistry::new();
        let owner = registry.register_owner(OwnerDeclaration::new(
            "presentation_test",
            "presentation_test",
            "presentation_test.validate",
            crate::SectionAbsent::Reject,
            SectionNull::Reject,
            PartialSection::RequireComplete,
            UnknownFields::Reject,
            vec![
                FieldDeclaration::new(
                    field_keys[0],
                    field_paths[0],
                    facts[0].id(),
                    None,
                    FieldAbsent::Required,
                    FieldNull::Reject,
                    ApplyTiming::Immediate,
                    None,
                    DisclosurePolicy::OwnerSafeProjection,
                    crate::PersistenceSensitivity::Ordinary,
                ),
                FieldDeclaration::new(
                    field_keys[1],
                    field_paths[1],
                    facts[1].id(),
                    None,
                    FieldAbsent::Required,
                    FieldNull::Reject,
                    ApplyTiming::Immediate,
                    None,
                    DisclosurePolicy::OwnerSafeProjection,
                    crate::PersistenceSensitivity::Ordinary,
                ),
            ],
        ));
        for fact in facts.iter().copied() {
            owner
                .register_fact(FactDeclaration::new(
                    fact,
                    rcode_core::ConfigResolutionContext::new(None),
                    [],
                    [],
                    constant_fact,
                ))
                .unwrap();
        }
        for index in 0..keys.len() {
            owner
                .register_presentation(PresentationDeclaration::new(
                    keys[index],
                    "show presentation test value",
                    [facts[index].id()],
                    [field_keys[index]],
                ))
                .unwrap();
        }

        let graph = registry.verify().unwrap();
        let selected = snapshot();
        let mut entries = Vec::new();
        for index in 0..keys.len() {
            let request = PresentationRequest {
                view: PresentationView::Effective,
                metadata: graph.presentation_metadata(&keys[index]).unwrap().clone(),
            };
            let evidence = PresentationEvidence::from_exact_view(
                Arc::clone(&selected),
                EvidenceSet::new(
                    vec![FieldSourceEvidence {
                        path: field_paths[index],
                        source: SourceFlags::default(),
                    }],
                    None,
                ),
            );
            let input = PresentationInput::from_selected_view(
                PresentationView::Effective,
                Arc::clone(&selected),
                evidence,
            );
            entries.push((request, input));
        }
        entries.reverse();
        (entries, graph, keys, facts, owner)
    }

    use std::future::Future;

    fn block_on_ready<F: Future>(future: F) -> F::Output {
        let waker = std::task::Waker::noop();
        let mut context = std::task::Context::from_waker(waker);
        let mut future = std::pin::pin!(future);
        match Future::poll(future.as_mut(), &mut context) {
            std::task::Poll::Ready(output) => output,
            std::task::Poll::Pending => panic!("test future unexpectedly yielded"),
        }
    }

    #[test]
    fn presentation_batch_projects_all_owned_keys_in_stable_metadata_order() {
        let (entries, graph, keys, facts, owner) = presentation_batch_fixture();
        let mut batch = PresentationBatch::new(entries, graph).unwrap();
        let mut projected = Vec::new();
        batch
            .for_owner(&owner, |payload| {
                let key = *payload.request().metadata.key();
                let fact = if key == keys[0] { facts[0] } else { facts[1] };
                assert!(payload.evaluation(&owner, &key, &fact)?.is_some());
                projected.push(key);
                payload.push(&owner, presentation_row(key))
            })
            .unwrap();

        assert_eq!(projected, vec![keys[0], keys[1]]);
        let scope = Scope::new_root(ConfigDocument::new());
        let rows = block_on_ready(batch.dispatch(&scope)).unwrap();
        assert_eq!(rows.iter().map(|row| row.key).collect::<Vec<_>>(), vec![keys[0], keys[1]]);
    }

    #[test]
    fn presentation_batch_rejects_duplicate_mixed_snapshot_and_mixed_view_entries() {
        let (mut entries, graph, _, _, _) = presentation_batch_fixture();
        entries[0].0 = entries[1].0.clone();
        assert!(PresentationBatch::new(entries, graph).is_err());

        let (mut entries, graph, _, _, _) = presentation_batch_fixture();
        entries[0].1.snapshot = snapshot();
        assert!(PresentationBatch::new(entries, graph).is_err());

        let (mut entries, graph, _, _, _) = presentation_batch_fixture();
        entries[0].0.view = PresentationView::Pinned;
        entries[0].1.view = PresentationView::Pinned;
        assert!(PresentationBatch::new(entries, graph).is_err());

        let (mut entries, graph, _, _, _) = presentation_batch_fixture();
        entries[0].0.view = PresentationView::Pinned;
        assert!(PresentationBatch::new(entries, graph).is_err());
    }

    #[test]
    fn presentation_batch_withholds_only_the_key_with_conflicting_evidence() {
        let (mut entries, graph, keys, facts, owner) = presentation_batch_fixture();
        let (_, input) = entries
            .iter_mut()
            .find(|(request, _)| *request.metadata.key() == keys[0])
            .unwrap();
        input.evidence.evidence.field_sources.push(FieldSourceEvidence {
            path: keys[0].path(),
            source: SourceFlags { file: true, ..SourceFlags::default() },
        });

        let mut batch = PresentationBatch::new(entries, graph).unwrap();
        batch
            .for_owner(&owner, |payload| {
                let key = *payload.request().metadata.key();
                let fact = if key == keys[0] { facts[0] } else { facts[1] };
                let value = payload.evaluation(&owner, &key, &fact)?;
                if key == keys[0] {
                    assert!(value.is_none());
                } else {
                    assert!(value.is_some());
                }
                payload.push(&owner, presentation_row(key))
            })
            .unwrap();

        let scope = Scope::new_root(ConfigDocument::new());
        let rows = block_on_ready(batch.dispatch(&scope)).unwrap();
        assert_eq!(rows.iter().map(|row| row.key).collect::<Vec<_>>(), vec![keys[1]]);
    }

    #[test]
    fn presentation_batch_discards_rows_on_projection_error_and_short_circuit() {
        let (entries, graph, keys, _, owner) = presentation_batch_fixture();
        let mut failed = PresentationBatch::new(entries, graph).unwrap();
        assert!(failed
            .for_owner(&owner, |payload| {
                let key = *payload.request().metadata.key();
                if key == keys[0] {
                    payload.push(&owner, presentation_row(key))
                } else {
                    Err(CoreError::Config("projection failed".to_string()))
                }
            })
            .is_err());
        let scope = Scope::new_root(ConfigDocument::new());
        assert!(block_on_ready(failed.dispatch(&scope)).is_err());

        let (entries, graph, _, _, owner) = presentation_batch_fixture();
        let mut batch = PresentationBatch::new(entries, graph).unwrap();
        batch
            .for_owner(&owner, |payload| {
                let key = *payload.request().metadata.key();
                payload.push(&owner, presentation_row(key))
            })
            .unwrap();
        let scope = Scope::new_root(ConfigDocument::new());
        scope
            .hooks()
            .register(&CONFIG_CONTRACT_PRESENTATION, 0, |_, _| {
                Box::pin(async { Ok(HookOutcome::ShortCircuit) })
            })
            .unwrap();
        assert!(block_on_ready(batch.dispatch(&scope)).unwrap().is_empty());
    }

    #[test]
    fn presentation_batch_dispatch_discards_rows_on_hook_error() {
        let (entries, graph, _, _, owner) = presentation_batch_fixture();
        let mut batch = PresentationBatch::new(entries, graph).unwrap();
        batch
            .for_owner(&owner, |payload| {
                let key = *payload.request().metadata.key();
                payload.push(&owner, presentation_row(key))
            })
            .unwrap();
        let scope = Scope::new_root(ConfigDocument::new());
        scope
            .hooks()
            .register(&CONFIG_CONTRACT_PRESENTATION, 0, |_, _| {
                Box::pin(async {
                    Err(CoreError::Config("hook failed".to_string()))
                })
            })
            .unwrap();
        assert!(block_on_ready(batch.dispatch(&scope)).is_err());
    }

    #[test]
    fn presentation_batch_dispatches_even_when_no_entries_are_selected() {
        let (_, graph, _, _, _) = presentation_batch_fixture();
        let batch = PresentationBatch::new(Vec::new(), graph).unwrap();
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let hook_calls = Arc::clone(&calls);
        let scope = Scope::new_root(ConfigDocument::new());
        scope
            .hooks()
            .register(&CONFIG_CONTRACT_PRESENTATION, 0, move |_, _| {
                hook_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Box::pin(async { Ok(HookOutcome::Continue) })
            })
            .unwrap();
        assert!(block_on_ready(batch.dispatch(&scope)).unwrap().is_empty());
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[test]
    fn presentation_batch_projection_panic_poisoning_prevents_release() {
        let (entries, graph, _, _, owner) = presentation_batch_fixture();
        let mut batch = PresentationBatch::new(entries, graph).unwrap();
        struct ProjectionPanic;
        let panic = std::panic::catch_unwind(AssertUnwindSafe(|| {
            let result =
                batch.for_owner(&owner, |_| std::panic::panic_any(ProjectionPanic));
            assert!(result.is_ok());
        }))
        .expect_err("projection did not panic");
        assert!(panic.is::<ProjectionPanic>());

        let scope = Scope::new_root(ConfigDocument::new());
        assert!(block_on_ready(batch.dispatch(&scope)).is_err());
    }

    #[test]
    fn safe_display_values_keep_toml_types_and_escaping() {
        assert_eq!(
            SafeDisplayValue::string("a\"b\\c\n\u{1b}").as_str(),
            "\"a\\\"b\\\\c\\n\\u001B\""
        );
        assert_eq!(SafeDisplayValue::boolean(false).as_str(), "false");
        assert_eq!(SafeDisplayValue::integer(42u64).as_str(), "42");
        assert_eq!(SafeDisplayValue::float(1.0).as_str(), "1.0");
        assert_eq!(SafeDisplayValue::float(-2.5).as_str(), "-2.5");
        assert_eq!(SafeDisplayValue::float(f64::NAN).as_str(), "nan");
        assert_eq!(SafeDisplayValue::float(f64::INFINITY).as_str(), "inf");
        assert_eq!(SafeDisplayValue::float(f64::NEG_INFINITY).as_str(), "-inf");
        assert_eq!(
            SafeDisplayValue::array(vec![
                SafeDisplayValue::integer(1),
                SafeDisplayValue::string("x"),
            ])
            .as_str(),
            "[1, \"x\"]"
        );
        assert_eq!(SafeDisplayValue::array(Vec::new()).as_str(), "[]");
        assert_eq!(
            SafeDisplayValue::inline_table(vec![
                ("bare".to_string(), SafeDisplayValue::boolean(true)),
                ("needs quote".to_string(), SafeDisplayValue::string("d")),
            ])
            .as_str(),
            "{ bare = true, \"needs quote\" = \"d\" }"
        );
        assert_eq!(SafeDisplayValue::inline_table(Vec::new()).as_str(), "{}");
        assert_eq!(SafeDisplayValue::absent().as_str(), "absent");
    }

    #[test]
    fn safe_display_spans_cover_typed_atoms_and_nested_offsets() {
        for (value, role) in [
            (SafeDisplayValue::string("a\n"), DisplayRole::String),
            (SafeDisplayValue::boolean(false), DisplayRole::Boolean),
            (SafeDisplayValue::float(-1.5), DisplayRole::Number),
            (SafeDisplayValue::absent(), DisplayRole::Marker),
        ] {
            let spans: Vec<_> = value.spans().collect();
            assert_eq!(spans, vec![(0..value.as_str().len(), role)]);
        }
        let value = SafeDisplayValue::inline_table(vec![
            (
                "bare".to_string(),
                SafeDisplayValue::array(vec![
                    SafeDisplayValue::integer(-2),
                    SafeDisplayValue::string("x\"y"),
                    SafeDisplayValue::absent(),
                ]),
            ),
            (
                "needs quote".to_string(),
                SafeDisplayValue::inline_table(vec![
                    ("flag".to_string(), SafeDisplayValue::boolean(true)),
                ]),
            ),
        ]);
        let text = value.as_str();
        let spans: Vec<_> = value.spans().collect();
        assert_eq!(
            text,
            "{ bare = [-2, \"x\\\"y\", absent], \"needs quote\" = { flag = true } }"
        );
        assert_eq!(
            spans,
            vec![
                (2..6, DisplayRole::Key),
                (10..12, DisplayRole::Number),
                (14..20, DisplayRole::String),
                (22..28, DisplayRole::Marker),
                (31..44, DisplayRole::Key),
                (49..53, DisplayRole::Key),
                (56..60, DisplayRole::Boolean),
            ]
        );
        assert!(spans.iter().all(|(range, _)| text.get(range.clone()).is_some()));
    }

    #[test]
    fn safe_display_values_expose_typed_borrowed_children_and_raw_keys() {
        let array = SafeDisplayValue::array(vec![
            SafeDisplayValue::integer(7),
            SafeDisplayValue::inline_table(vec![
                ("bare".to_string(), SafeDisplayValue::boolean(true)),
                (
                    "needs quote".to_string(),
                    SafeDisplayValue::array(vec![SafeDisplayValue::string("x")]),
                ),
            ]),
        ]);
        let items = array.array_items().expect("array keeps typed children");
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].as_str(), "7");
        assert!(items[0].array_items().is_none());
        assert!(items[0].table_entries().is_none());
        let table = &items[1];
        assert!(table.array_items().is_none());
        let entries = table
            .table_entries()
            .expect("inline table keeps typed entries");
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].0, "bare");
        assert_eq!(entries[0].1.as_str(), "true");
        assert_eq!(entries[1].0, "needs quote");
        assert!(table.as_str().contains("\"needs quote\""));
        let nested = entries[1]
            .1
            .array_items()
            .expect("nested array keeps typed children");
        assert_eq!(nested.len(), 1);
        assert_eq!(nested[0].as_str(), "\"x\"");
        assert!(array.table_entries().is_none());
        assert_eq!(
            SafeDisplayValue::array(Vec::new()).array_items().map(|items| items.len()),
            Some(0)
        );
        assert_eq!(
            SafeDisplayValue::inline_table(Vec::new()).table_entries().map(|entries| entries.len()),
            Some(0)
        );
        assert!(SafeDisplayValue::array(Vec::new()).table_entries().is_none());
        assert!(SafeDisplayValue::inline_table(Vec::new()).array_items().is_none());
        assert!(SafeDisplayValue::absent().array_items().is_none());
        assert!(SafeDisplayValue::absent().table_entries().is_none());
        assert!(SafeDisplayValue::string("text").table_entries().is_none());
    }

    #[test]
    fn source_free_default_only_projection_supplies_only_the_default() {
        const FIELD: FieldKey = FieldKey::new("value");
        const FIELD_PATH: FieldPath = FieldPath::new(&["default_only", "value"]);
        const DEFAULT_FACT: FactKey<u32> = FactKey::new("default_only.default");
        const FINAL_FACT: FactKey<u32> = FactKey::new("default_only.final");
        const KEY: PresentationKey = PresentationKey::new("default_only.value", FIELD_PATH);
        let registry = BindingRegistry::new();
        let owner = registry.register_owner(OwnerDeclaration::new(
            "default_only",
            "default_only",
            "default_only.validate",
            crate::SectionAbsent::Reject,
            SectionNull::Reject,
            PartialSection::RequireComplete,
            UnknownFields::Reject,
            vec![FieldDeclaration::new(
                FIELD,
                FIELD_PATH,
                FINAL_FACT.id(),
                Some(DEFAULT_FACT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                ApplyTiming::Immediate,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                crate::PersistenceSensitivity::Ordinary,
            )],
        ));
        for fact in [DEFAULT_FACT, FINAL_FACT] {
            owner
                .register_fact(FactDeclaration::new(
                    fact,
                    rcode_core::ConfigResolutionContext::new(None),
                    [],
                    [],
                    constant_fact,
                ))
                .unwrap();
        }
        owner
            .register_presentation(PresentationDeclaration::new(
                KEY,
                "show a default-only value",
                [FINAL_FACT.id()],
                [FIELD],
            ))
            .unwrap();
        let graph = registry.verify().unwrap();
        let selected = snapshot();
        let request = PresentationRequest {
            view: PresentationView::Effective,
            metadata: graph.presentation_metadata(&KEY).unwrap().clone(),
        };
        let input = PresentationInput::from_selected_view(
            PresentationView::Effective,
            selected,
            PresentationEvidence::unknown(),
        );
        let mut batch = PresentationBatch::new(vec![(request, input)], graph).unwrap();
        batch
            .for_owner(&owner, |payload| {
                let key = *payload.request().metadata.key();
                assert!(payload.is_default_only());
                let default = payload.evaluation(&owner, &key, &DEFAULT_FACT)?;
                assert!(payload.evaluation(&owner, &key, &FINAL_FACT)?.is_none());
                if let Some(value) = default {
                    payload.push(
                        &owner,
                        PresentationRow::default_only(
                            key,
                            Some(SafeDisplayValue::integer(u64::from(*value))),
                        ),
                    )?;
                }
                Ok(())
            })
            .unwrap();
        let scope = Scope::new_root(ConfigDocument::new());
        let rows = block_on_ready(batch.dispatch(&scope)).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].key, KEY);
        assert!(matches!(
            &rows[0].default,
            Disclosure::Known(Some(value)) if value.as_str() == "7"
        ));
        assert_eq!(rows[0].effective, Disclosure::Withheld);
        assert_eq!(rows[0].apply, Disclosure::Withheld);
        assert_eq!(rows[0].pending, Disclosure::Withheld);
        assert_eq!(rows[0].pending_source, Disclosure::Withheld);
        assert_eq!(rows[0].origin, Disclosure::Withheld);
        assert_eq!(rows[0].origin_source, Disclosure::Withheld);
        assert_eq!(rows[0].source, Disclosure::Withheld);
    }

    #[test]
    fn conditional_or_fabricated_defaults_yield_no_default_only_row() {
        fn raw_default(
            candidate: &crate::Candidate<'_>,
            _: &crate::DeclaredInputs<'_>,
        ) -> CoreResult<u32> {
            candidate.with_raw_field(&FieldKey::new("value"), |_, _| Ok(7))
        }
        const FIELD: FieldKey = FieldKey::new("value");
        const FIELD_PATH: FieldPath = FieldPath::new(&["conditional_default", "value"]);
        const DEFAULT_FACT: FactKey<u32> = FactKey::new("conditional_default.default");
        const FINAL_FACT: FactKey<u32> = FactKey::new("conditional_default.final");
        const KEY: PresentationKey =
            PresentationKey::new("conditional_default.value", FIELD_PATH);
        let registry = BindingRegistry::new();
        let owner = registry.register_owner(OwnerDeclaration::new(
            "conditional_default",
            "conditional_default",
            "conditional_default.validate",
            crate::SectionAbsent::Reject,
            SectionNull::Reject,
            PartialSection::RequireComplete,
            UnknownFields::Reject,
            vec![FieldDeclaration::new(
                FIELD,
                FIELD_PATH,
                FINAL_FACT.id(),
                Some(DEFAULT_FACT.id()),
                FieldAbsent::DefaultFact,
                FieldNull::Reject,
                ApplyTiming::Immediate,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                crate::PersistenceSensitivity::Ordinary,
            )],
        ));
        owner
            .register_fact(FactDeclaration::new(
                DEFAULT_FACT,
                rcode_core::ConfigResolutionContext::new(None),
                [FIELD],
                [],
                raw_default,
            ))
            .unwrap();
        owner
            .register_fact(FactDeclaration::new(
                FINAL_FACT,
                rcode_core::ConfigResolutionContext::new(None),
                [],
                [],
                constant_fact,
            ))
            .unwrap();
        owner
            .register_presentation(PresentationDeclaration::new(
                KEY,
                "show a conditional default",
                [DEFAULT_FACT.id(), FINAL_FACT.id()],
                [FIELD],
            ))
            .unwrap();
        let graph = registry.verify().unwrap();
        let selected = snapshot();
        let request = PresentationRequest {
            view: PresentationView::Effective,
            metadata: graph.presentation_metadata(&KEY).unwrap().clone(),
        };
        let input = PresentationInput::from_selected_view(
            PresentationView::Effective,
            selected,
            PresentationEvidence::unknown(),
        );
        let mut batch = PresentationBatch::new(vec![(request, input)], graph).unwrap();
        batch
            .for_owner(&owner, |payload| {
                let key = *payload.request().metadata.key();
                assert!(payload.is_default_only());
                assert!(payload
                    .evaluation(&owner, &key, &DEFAULT_FACT)?
                    .is_none());
                payload.push(&owner, PresentationRow::default_only(key, None))?;
                Ok(())
            })
            .unwrap();
        let scope = Scope::new_root(ConfigDocument::new());
        assert!(block_on_ready(batch.dispatch(&scope))
            .unwrap()
            .is_empty());
    }

    fn auxiliary_fixture(
        view: PresentationView,
    ) -> (
        BindingGraph,
        OwnerRegistration,
        PresentationKey,
        FactKey<String>,
        Arc<ConfigSnapshot>,
        Arc<ConfigSnapshot>,
        Arc<ConfigSnapshot>,
        ConfigPath,
    ) {
        fn read_value(
            candidate: &crate::Candidate<'_>,
            _: &crate::DeclaredInputs<'_>,
        ) -> CoreResult<String> {
            candidate.with_raw_field(&FieldKey::new("value"), |document, _| {
                let Some(value) = document
                    .get("aux_test")
                    .and_then(|section| section.get("value"))
                else {
                    return Ok("missing".to_string());
                };
                value.as_str().map(str::to_string).ok_or_else(|| {
                    CoreError::Config(
                        "invalid value for 'aux_test.value': invalid_type".to_string(),
                    )
                })
            })
        }
        fn compare(
            _: &ConfigDocument,
            _: &ConfigDocument,
            _: &ConfigPath,
        ) -> CoreResult<bool> {
            Ok(true)
        }
        const FIELD: FieldKey = FieldKey::new("value");
        const FIELD_PATH: FieldPath = FieldPath::new(&["aux_test", "value"]);
        const FACT: FactKey<String> = FactKey::new("aux_test.value");
        const KEY: PresentationKey = PresentationKey::new("aux_test.value", FIELD_PATH);
        let registry = BindingRegistry::new();
        let owner = registry.register_owner(OwnerDeclaration::new(
            "aux_test",
            "aux_test",
            "aux_test.validate",
            crate::SectionAbsent::Reject,
            SectionNull::Reject,
            PartialSection::RequireComplete,
            UnknownFields::Reject,
            vec![FieldDeclaration::new(
                FIELD,
                FIELD_PATH,
                FACT.id(),
                None,
                FieldAbsent::Required,
                FieldNull::Reject,
                ApplyTiming::Restart,
                Some(crate::RestartDeclaration {
                    path: FIELD_PATH,
                    comparator_id: "aux_test.value",
                    comparator: compare,
                }),
                DisclosurePolicy::OwnerSafeProjection,
                crate::PersistenceSensitivity::Ordinary,
            )],
        ));
        owner
            .register_fact(FactDeclaration::new(
                FACT,
                rcode_core::ConfigResolutionContext::new(None),
                [FIELD],
                [],
                read_value,
            ))
            .unwrap();
        owner
            .register_presentation(PresentationDeclaration::new(
                KEY,
                "show an auxiliary test value",
                [FACT.id()],
                [FIELD],
            ))
            .unwrap();
        let graph = registry.verify().unwrap();
        let make_snapshot = |value: &str| {
            let mut section = ConfigDocument::new();
            section.insert(
                "value".to_string(),
                rcode_core::ConfigValue::String(value.to_string()),
            );
            let mut document = ConfigDocument::new();
            document.insert(
                "aux_test".to_string(),
                rcode_core::ConfigValue::Object(section),
            );
            ConfigStore::new(document).current()
        };
        let root = make_snapshot("effective");
        let desired = make_snapshot("pending");
        let lower = make_snapshot("lower");
        let restart_path = FIELD_PATH.to_core_path().unwrap();
        let _ = view;
        (graph, owner, KEY, FACT, root, desired, lower, restart_path)
    }

    fn auxiliary_input(
        view: PresentationView,
        graph: &BindingGraph,
        key: &PresentationKey,
        field_path: FieldPath,
        root: &Arc<ConfigSnapshot>,
        pending: Option<&Arc<ConfigSnapshot>>,
        origin: Option<&Arc<ConfigSnapshot>>,
        restart_path: &ConfigPath,
    ) -> (PresentationRequest, PresentationInput) {
        let source = SourceFlags::default();
        let root_evidence = PresentationEvidence::from_exact_view(
            Arc::clone(root),
            EvidenceSet::new(
                vec![FieldSourceEvidence { path: field_path, source }],
                Some(match view {
                    PresentationView::Effective => {
                        PendingObservation::from_core_admission(Arc::clone(root), vec![restart_path.clone()])
                    }
                    PresentationView::Pinned => {
                        PendingObservation::from_exact_pin(Arc::clone(root), Vec::new())
                    }
                }),
            ),
        );
        let mut input =
            PresentationInput::from_selected_view(view, Arc::clone(root), root_evidence);
        if let Some(desired) = pending {
            input = input.with_auxiliary(
                AuxiliaryRole::Pending,
                AuxiliaryInput::from_exact_view(
                    Arc::clone(desired),
                    EvidenceSet::new(
                        vec![FieldSourceEvidence { path: field_path, source }],
                        None,
                    ),
                ),
            );
        }
        if let Some(lower) = origin {
            input = input.with_auxiliary(
                AuxiliaryRole::Origin,
                AuxiliaryInput::from_exact_view(
                    Arc::clone(lower),
                    EvidenceSet::new(
                        vec![FieldSourceEvidence { path: field_path, source }],
                        None,
                    ),
                ),
            );
        }
        (
            PresentationRequest {
                view,
                metadata: graph.presentation_metadata(key).unwrap().clone(),
            },
            input,
        )
    }

    #[test]
    fn auxiliary_views_fold_pending_and_origin_independently_in_one_dispatch() {
        let (graph, owner, key, fact, root, desired, lower, restart_path) =
            auxiliary_fixture(PresentationView::Effective);
        let field_path = key.path();
        let (request, input) = auxiliary_input(
            PresentationView::Effective,
            &graph,
            &key,
            field_path,
            &root,
            Some(&desired),
            Some(&lower),
            &restart_path,
        );
        let roles = Arc::new(std::sync::Mutex::new(Vec::new()));
        let hook_roles = Arc::clone(&roles);
        let scope = Scope::new_root(ConfigDocument::new());
        scope
            .hooks()
            .register(&CONFIG_CONTRACT_PRESENTATION, 0, move |_, batch: &mut PresentationBatch| {
                let roles = Arc::clone(&hook_roles);
                let owner = owner.clone();
                Box::pin(async move {
                    batch.for_owner(&owner, |payload| {
                        let selected = *payload.request().metadata.key();
                        roles.lock().unwrap().push(payload.projection());
                        let value = payload.evaluation(&owner, &selected, &fact)?;
                        let Some(value) = value else {
                            return Ok(());
                        };
                        payload.push(
                            &owner,
                            PresentationRow::new(
                                selected,
                                Disclosure::Known(None),
                                Disclosure::Known(SafeDisplayValue::string((*value).clone())),
                                Disclosure::Known(ApplyTiming::Restart),
                                Disclosure::Known(SourceFlags::default()),
                            ),
                        )
                    })?;
                    Ok(HookOutcome::Continue)
                })
            })
            .unwrap();
        let batch = PresentationBatch::new(vec![(request, input)], graph).unwrap();
        let rows = block_on_ready(batch.dispatch(&scope)).unwrap();
        assert_eq!(rows.len(), 1);
        assert!(matches!(
            &rows[0].effective,
            Disclosure::Known(value) if value.as_str() == "\"effective\""
        ));
        assert!(matches!(
            &rows[0].pending,
            Disclosure::Known(Some(value)) if value.as_str() == "\"pending\""
        ));
        assert!(matches!(
            &rows[0].origin,
            Disclosure::Known(Some(value)) if value.as_str() == "\"lower\""
        ));
        assert_eq!(rows[0].pending_source, Disclosure::Known(SourceFlags::default()));
        assert_eq!(rows[0].origin_source, Disclosure::Known(SourceFlags::default()));
        assert_eq!(
            *roles.lock().unwrap(),
            vec![
                PresentationProjection::Selected,
                PresentationProjection::Pending,
                PresentationProjection::Origin,
            ]
        );
    }

    #[test]
    fn incomplete_auxiliary_evidence_withholds_aux_only_and_pinned_ignores_aux() {
        let (graph, owner, key, fact, root, desired, lower, restart_path) =
            auxiliary_fixture(PresentationView::Effective);
        let field_path = key.path();
        let (request, mut input) = auxiliary_input(
            PresentationView::Effective,
            &graph,
            &key,
            field_path,
            &root,
            Some(&desired),
            Some(&lower),
            &restart_path,
        );
        input = input.with_auxiliary(
            AuxiliaryRole::Pending,
            AuxiliaryInput::from_exact_view(
                Arc::clone(&desired),
                EvidenceSet::new(Vec::new(), None),
            ),
        );
        input = input.with_auxiliary(AuxiliaryRole::Origin, AuxiliaryInput::Absent);
        let roles = Arc::new(std::sync::Mutex::new(Vec::new()));
        let hook_roles = Arc::clone(&roles);
        let scope = Scope::new_root(ConfigDocument::new());
        scope
            .hooks()
            .register(&CONFIG_CONTRACT_PRESENTATION, 0, move |_, batch: &mut PresentationBatch| {
                let roles = Arc::clone(&hook_roles);
                let owner = owner.clone();
                Box::pin(async move {
                    batch.for_owner(&owner, |payload| {
                        let selected = *payload.request().metadata.key();
                        roles.lock().unwrap().push(payload.projection());
                        let value = payload.evaluation(&owner, &selected, &fact)?;
                        let Some(value) = value else {
                            return Ok(());
                        };
                        payload.push(
                            &owner,
                            PresentationRow::new(
                                selected,
                                Disclosure::Known(None),
                                Disclosure::Known(SafeDisplayValue::string((*value).clone())),
                                Disclosure::Known(ApplyTiming::Restart),
                                Disclosure::Known(SourceFlags::default()),
                            ),
                        )
                    })?;
                    Ok(HookOutcome::Continue)
                })
            })
            .unwrap();
        let batch = PresentationBatch::new(vec![(request, input)], graph).unwrap();
        let rows = block_on_ready(batch.dispatch(&scope)).unwrap();
        assert_eq!(rows.len(), 1);
        assert!(matches!(&rows[0].effective, Disclosure::Known(_)));
        assert_eq!(rows[0].pending, Disclosure::Withheld);
        assert_eq!(rows[0].pending_source, Disclosure::Withheld);
        assert_eq!(rows[0].origin, Disclosure::Known(None));
        assert_eq!(rows[0].origin_source, Disclosure::Withheld);
        assert_eq!(*roles.lock().unwrap(), vec![PresentationProjection::Selected]);

        let (graph, owner, key, fact, root, desired, lower, restart_path) =
            auxiliary_fixture(PresentationView::Pinned);
        let field_path = key.path();
        let (request, input) = auxiliary_input(
            PresentationView::Pinned,
            &graph,
            &key,
            field_path,
            &root,
            Some(&desired),
            Some(&lower),
            &restart_path,
        );
        let roles = Arc::new(std::sync::Mutex::new(Vec::new()));
        let hook_roles = Arc::clone(&roles);
        let scope = Scope::new_root(ConfigDocument::new());
        scope
            .hooks()
            .register(&CONFIG_CONTRACT_PRESENTATION, 0, move |_, batch: &mut PresentationBatch| {
                let roles = Arc::clone(&hook_roles);
                let owner = owner.clone();
                Box::pin(async move {
                    batch.for_owner(&owner, |payload| {
                        let selected = *payload.request().metadata.key();
                        roles.lock().unwrap().push(payload.projection());
                        let value = payload.evaluation(&owner, &selected, &fact)?;
                        let Some(value) = value else {
                            return Ok(());
                        };
                        payload.push(
                            &owner,
                            PresentationRow::new(
                                selected,
                                Disclosure::Known(None),
                                Disclosure::Known(SafeDisplayValue::string((*value).clone())),
                                Disclosure::Known(ApplyTiming::Restart),
                                Disclosure::Known(SourceFlags::default()),
                            ),
                        )
                    })?;
                    Ok(HookOutcome::Continue)
                })
            })
            .unwrap();
        let batch = PresentationBatch::new(vec![(request, input)], graph).unwrap();
        let rows = block_on_ready(batch.dispatch(&scope)).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].pending, Disclosure::Withheld);
        assert_eq!(rows[0].pending_source, Disclosure::Withheld);
        assert_eq!(rows[0].origin, Disclosure::Withheld);
        assert_eq!(rows[0].origin_source, Disclosure::Withheld);
        assert_eq!(*roles.lock().unwrap(), vec![PresentationProjection::Selected]);
    }

    #[test]
    fn auxiliary_typed_value_rejection_withholds_only_that_auxiliary() {
        let (graph, owner, key, fact, root, desired, _, restart_path) =
            auxiliary_fixture(PresentationView::Effective);
        let invalid_lower = {
            let mut section = ConfigDocument::new();
            section.insert("value".to_string(), rcode_core::ConfigValue::Bool(true));
            let mut document = ConfigDocument::new();
            document.insert(
                "aux_test".to_string(),
                rcode_core::ConfigValue::Object(section),
            );
            ConfigStore::new(document).current()
        };
        let field_path = key.path();
        let (request, input) = auxiliary_input(
            PresentationView::Effective,
            &graph,
            &key,
            field_path,
            &root,
            Some(&desired),
            Some(&invalid_lower),
            &restart_path,
        );
        let mut batch = PresentationBatch::new(vec![(request, input)], graph).unwrap();
        batch
            .for_owner(&owner, |payload| {
                let selected = *payload.request().metadata.key();
                let Some(value) = payload.evaluation(&owner, &selected, &fact)? else {
                    return Ok(());
                };
                payload.push(
                    &owner,
                    PresentationRow::new(
                        selected,
                        Disclosure::Known(None),
                        Disclosure::Known(SafeDisplayValue::string((*value).clone())),
                        Disclosure::Known(ApplyTiming::Restart),
                        Disclosure::Known(SourceFlags::default()),
                    ),
                )
            })
            .unwrap();
        let scope = Scope::new_root(ConfigDocument::new());
        let rows = block_on_ready(batch.dispatch(&scope)).unwrap();
        assert_eq!(rows.len(), 1);
        assert!(matches!(
            &rows[0].effective,
            Disclosure::Known(value) if value.as_str() == "\"effective\""
        ));
        assert!(matches!(
            &rows[0].pending,
            Disclosure::Known(Some(value)) if value.as_str() == "\"pending\""
        ));
        assert_eq!(rows[0].pending_source, Disclosure::Known(SourceFlags::default()));
        assert_eq!(rows[0].origin, Disclosure::Withheld);
        assert_eq!(rows[0].origin_source, Disclosure::Withheld);
    }

    #[test]
    fn auxiliary_views_retain_their_own_proven_source_flags_only_with_returned_values() {
        let (graph, owner, key, fact, root, desired, lower, restart_path) =
            auxiliary_fixture(PresentationView::Effective);
        let field_path = key.path();
        let root_source = SourceFlags { file: true, ..SourceFlags::default() };
        let pending_source =
            SourceFlags { environment_override: true, ..SourceFlags::default() };
        let origin_source =
            SourceFlags { extension_override: true, ..SourceFlags::default() };
        let request = || PresentationRequest {
            view: PresentationView::Effective,
            metadata: graph.presentation_metadata(&key).unwrap().clone(),
        };
        let build_input = |pending: AuxiliaryInput, origin: AuxiliaryInput| {
            let root_evidence = PresentationEvidence::from_exact_view(
                Arc::clone(&root),
                EvidenceSet::new(
                    vec![FieldSourceEvidence { path: field_path, source: root_source }],
                    Some(PendingObservation::from_core_admission(
                        Arc::clone(&root),
                        vec![restart_path.clone()],
                    )),
                ),
            );
            PresentationInput::from_selected_view(
                PresentationView::Effective,
                Arc::clone(&root),
                root_evidence,
            )
            .with_auxiliary(AuxiliaryRole::Pending, pending)
            .with_auxiliary(AuxiliaryRole::Origin, origin)
        };

        let pending = AuxiliaryInput::from_exact_view(
            Arc::clone(&desired),
            EvidenceSet::new(
                vec![FieldSourceEvidence { path: field_path, source: pending_source }],
                None,
            ),
        );
        let origin = AuxiliaryInput::from_exact_view(
            Arc::clone(&lower),
            EvidenceSet::new(
                vec![FieldSourceEvidence { path: field_path, source: origin_source }],
                None,
            ),
        );
        let mut batch =
            PresentationBatch::new(vec![(request(), build_input(pending, origin))], graph.clone())
                .unwrap();
        batch
            .for_owner(&owner, |payload| {
                let selected = *payload.request().metadata.key();
                let field = &payload.request().metadata.field_closure()[0];
                let source = if payload.projection() == PresentationProjection::Selected {
                    payload.evidence().source(field)
                } else {
                    Disclosure::Known(SourceFlags {
                        temporary_overlay: true,
                        ..SourceFlags::default()
                    })
                };
                let Some(value) = payload.evaluation(&owner, &selected, &fact)? else {
                    return Ok(());
                };
                payload.push(
                    &owner,
                    PresentationRow::new(
                        selected,
                        Disclosure::Known(None),
                        Disclosure::Known(SafeDisplayValue::string((*value).clone())),
                        Disclosure::Known(ApplyTiming::Restart),
                        source,
                    ),
                )
            })
            .unwrap();
        let scope = Scope::new_root(ConfigDocument::new());
        let rows = block_on_ready(batch.dispatch(&scope)).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].source, Disclosure::Known(root_source));
        assert!(matches!(
            &rows[0].pending,
            Disclosure::Known(Some(value)) if value.as_str() == "\"pending\""
        ));
        assert_eq!(rows[0].pending_source, Disclosure::Known(pending_source));
        assert!(matches!(
            &rows[0].origin,
            Disclosure::Known(Some(value)) if value.as_str() == "\"lower\""
        ));
        assert_eq!(rows[0].origin_source, Disclosure::Known(origin_source));

        let incomplete_pending = AuxiliaryInput::from_exact_view(
            Arc::clone(&desired),
            EvidenceSet::new(Vec::new(), None),
        );
        let mut withheld_batch = PresentationBatch::new(
            vec![(
                request(),
                build_input(incomplete_pending, AuxiliaryInput::Absent),
            )],
            graph.clone(),
        )
        .unwrap();
        withheld_batch
            .for_owner(&owner, |payload| {
                let selected = *payload.request().metadata.key();
                let field = &payload.request().metadata.field_closure()[0];
                let source = payload.evidence().source(field);
                let Some(value) = payload.evaluation(&owner, &selected, &fact)? else {
                    return Ok(());
                };
                payload.push(
                    &owner,
                    PresentationRow::new(
                        selected,
                        Disclosure::Known(None),
                        Disclosure::Known(SafeDisplayValue::string((*value).clone())),
                        Disclosure::Known(ApplyTiming::Restart),
                        source,
                    ),
                )
            })
            .unwrap();
        let rows = block_on_ready(withheld_batch.dispatch(&scope)).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].pending, Disclosure::Withheld);
        assert_eq!(rows[0].pending_source, Disclosure::Withheld);
        assert_eq!(rows[0].origin, Disclosure::Known(None));
        assert_eq!(rows[0].origin_source, Disclosure::Withheld);
    }

    #[test]
    fn auxiliary_hook_error_still_poisons_the_batch() {
        let (graph, owner, key, fact, root, _, lower, restart_path) =
            auxiliary_fixture(PresentationView::Effective);
        let field_path = key.path();
        let (request, input) = auxiliary_input(
            PresentationView::Effective,
            &graph,
            &key,
            field_path,
            &root,
            None,
            Some(&lower),
            &restart_path,
        );
        let mut batch = PresentationBatch::new(vec![(request, input)], graph).unwrap();
        assert!(batch
            .for_owner(&owner, |payload| {
                if payload.projection() == PresentationProjection::Origin {
                    return Err(CoreError::Config("projection failed".to_string()));
                }
                let selected = *payload.request().metadata.key();
                let Some(value) = payload.evaluation(&owner, &selected, &fact)? else {
                    return Ok(());
                };
                payload.push(
                    &owner,
                    PresentationRow::new(
                        selected,
                        Disclosure::Known(None),
                        Disclosure::Known(SafeDisplayValue::string((*value).clone())),
                        Disclosure::Known(ApplyTiming::Restart),
                        Disclosure::Known(SourceFlags::default()),
                    ),
                )
            })
            .is_err());
        let scope = Scope::new_root(ConfigDocument::new());
        assert!(block_on_ready(batch.dispatch(&scope)).is_err());
    }

    const MEMBER_FIELD: FieldKey = FieldKey::new("providers");
    const MEMBER_PATH: FieldPath = FieldPath::new(&["members", "providers"]);
    const MEMBER_FACT: FactKey<u32> = FactKey::new("members.providers.final");
    const MEMBER_DEFAULT: FactKey<u32> = FactKey::new("members.providers.default");
    const MEMBER_KEY: PresentationKey = PresentationKey::new("members.providers", MEMBER_PATH);

    fn member_graph(
        selection: MemberSelection,
        with_default: bool,
    ) -> (BindingGraph, OwnerRegistration, Option<FactKey<u32>>) {
        let registry = BindingRegistry::new();
        let owner = registry.register_owner(OwnerDeclaration::new(
            "members",
            "members",
            "members.validate",
            crate::SectionAbsent::Reject,
            SectionNull::Reject,
            PartialSection::RequireComplete,
            UnknownFields::Reject,
            vec![FieldDeclaration::new(
                MEMBER_FIELD,
                MEMBER_PATH,
                MEMBER_FACT.id(),
                with_default.then_some(MEMBER_DEFAULT.id()),
                if with_default {
                    FieldAbsent::DefaultFact
                } else {
                    FieldAbsent::Required
                },
                FieldNull::Reject,
                ApplyTiming::Immediate,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                crate::PersistenceSensitivity::Ordinary,
            )],
        ));
        owner
            .register_fact(FactDeclaration::new(
                MEMBER_FACT,
                rcode_core::ConfigResolutionContext::new(None),
                [],
                [],
                constant_fact,
            ))
            .unwrap();
        if with_default {
            owner
                .register_fact(FactDeclaration::new(
                    MEMBER_DEFAULT,
                    rcode_core::ConfigResolutionContext::new(None),
                    [],
                    [],
                    constant_fact,
                ))
                .unwrap();
        }
        owner
            .register_presentation(
                PresentationDeclaration::new(
                    MEMBER_KEY,
                    "show selected provider members",
                    [],
                    [],
                )
                .with_member_selection(selection),
            )
            .unwrap();
        let graph = registry.verify().unwrap();
        (graph, owner, with_default.then_some(MEMBER_DEFAULT))
    }

    fn member_document(entries: Vec<(&str, rcode_core::ConfigValue)>) -> ConfigDocument {
        let mut document = ConfigDocument::new();
        for (key, value) in entries {
            document.insert(key.to_string(), value);
        }
        document
    }

    fn member_object(entries: Vec<(&str, rcode_core::ConfigValue)>) -> rcode_core::ConfigValue {
        rcode_core::ConfigValue::Object(member_document(entries))
    }

    fn member_array(values: Vec<rcode_core::ConfigValue>) -> rcode_core::ConfigValue {
        rcode_core::ConfigValue::Array(values)
    }

    fn member_snapshot(document: ConfigDocument) -> Arc<ConfigSnapshot> {
        ConfigStore::new(document).current()
    }

    fn member_request(graph: &BindingGraph, view: PresentationView) -> PresentationRequest {
        PresentationRequest {
            view,
            metadata: graph.presentation_metadata(&MEMBER_KEY).unwrap().clone(),
        }
    }

    fn member_evidence(
        graph: &BindingGraph,
        snapshot: &Arc<ConfigSnapshot>,
        field_path: FieldPath,
        source: SourceFlags,
    ) -> PresentationEvidence {
        let metadata = graph.presentation_metadata(&MEMBER_KEY).unwrap();
        PresentationEvidence::from_member_selection(
            Arc::clone(snapshot),
            metadata,
            PresentationView::Effective,
            vec![FieldSourceEvidence { path: field_path, source }],
            None,
        )
    }

    fn member_payload(
        graph: &BindingGraph,
        snapshot: &Arc<ConfigSnapshot>,
        field_path: FieldPath,
    ) -> ConfigPresentationPayload {
        let request = member_request(graph, PresentationView::Effective);
        let input = PresentationInput::from_selected_view(
            PresentationView::Effective,
            Arc::clone(snapshot),
            member_evidence(graph, snapshot, field_path, SourceFlags::default()),
        );
        ConfigPresentationPayload::new(request, input, graph.clone()).unwrap()
    }

    fn member_document_with_providers(providers: rcode_core::ConfigValue) -> ConfigDocument {
        member_document(vec![(
            "members",
            member_object(vec![(
                "providers",
                providers,
            )]),
        )])
    }

    const MEMBER_RESTART_FIELD: FieldKey = FieldKey::new("providers");
    const MEMBER_RESTART_PATH: FieldPath = FieldPath::new(&["members_restart", "providers"]);
    const MEMBER_RESTART_FACT: FactKey<u32> = FactKey::new("members_restart.providers.final");
    const MEMBER_RESTART_KEY: PresentationKey =
        PresentationKey::new("members_restart.providers", MEMBER_RESTART_PATH);

    fn member_restart_snapshot(public: &str, secret: &str) -> Arc<ConfigSnapshot> {
        let mut providers = ConfigDocument::new();
        providers.insert(
            "public".to_string(),
            rcode_core::ConfigValue::String(public.to_string()),
        );
        providers.insert(
            "secret".to_string(),
            rcode_core::ConfigValue::String(secret.to_string()),
        );
        let mut section = ConfigDocument::new();
        section.insert(
            "providers".to_string(),
            rcode_core::ConfigValue::Object(providers),
        );
        let mut document = ConfigDocument::new();
        document.insert(
            "members_restart".to_string(),
            rcode_core::ConfigValue::Object(section),
        );
        ConfigStore::new(document).current()
    }

    fn member_restart_fixture(
        selection: MemberSelection,
    ) -> (
        BindingGraph,
        OwnerRegistration,
        Arc<ConfigSnapshot>,
        Arc<ConfigSnapshot>,
        Arc<ConfigSnapshot>,
        ConfigPath,
    ) {
        fn compare(
            _: &ConfigDocument,
            _: &ConfigDocument,
            _: &ConfigPath,
        ) -> CoreResult<bool> {
            Ok(true)
        }
        let registry = BindingRegistry::new();
        let owner = registry.register_owner(OwnerDeclaration::new(
            "members_restart",
            "members_restart",
            "members_restart.validate",
            crate::SectionAbsent::Reject,
            SectionNull::Reject,
            PartialSection::RequireComplete,
            UnknownFields::Reject,
            vec![FieldDeclaration::new(
                MEMBER_RESTART_FIELD,
                MEMBER_RESTART_PATH,
                MEMBER_RESTART_FACT.id(),
                None,
                FieldAbsent::Required,
                FieldNull::Reject,
                ApplyTiming::Restart,
                Some(crate::RestartDeclaration {
                    path: MEMBER_RESTART_PATH,
                    comparator_id: "members_restart.providers",
                    comparator: compare,
                }),
                DisclosurePolicy::OwnerSafeProjection,
                crate::PersistenceSensitivity::Ordinary,
            )],
        ));
        owner
            .register_fact(FactDeclaration::new(
                MEMBER_RESTART_FACT,
                rcode_core::ConfigResolutionContext::new(None),
                [],
                [],
                constant_fact,
            ))
            .unwrap();
        owner
            .register_presentation(
                PresentationDeclaration::new(
                    MEMBER_RESTART_KEY,
                    "show restart-selected provider members",
                    [],
                    [],
                )
                .with_member_selection(selection),
            )
            .unwrap();
        let graph = registry.verify().unwrap();
        let restart_path = MEMBER_RESTART_PATH.to_core_path().unwrap();
        (
            graph,
            owner,
            member_restart_snapshot("same", "effective-secret"),
            member_restart_snapshot("same", "desired-secret"),
            member_restart_snapshot("changed", "desired-secret"),
            restart_path,
        )
    }

    #[test]
    fn member_selection_projects_only_selected_fields_maps_arrays_and_scalars() {
        let selection = MemberSelection::Map(&MemberSelection::Fields(&[
            ("kind", MemberSelection::Scalar),
            ("enabled", MemberSelection::Scalar),
            (
                "model",
                MemberSelection::Fields(&[("id", MemberSelection::Scalar)]),
            ),
            ("labels", MemberSelection::Map(&MemberSelection::Scalar)),
            ("levels", MemberSelection::Array(&MemberSelection::Scalar)),
        ]));
        let providers = member_object(vec![
            (
                "b",
                member_object(vec![
                    (
                        "kind",
                        rcode_core::ConfigValue::String("openai".to_string()),
                    ),
                    ("enabled", rcode_core::ConfigValue::Bool(true)),
                    (
                        "api_key",
                        rcode_core::ConfigValue::String("secret-token".to_string()),
                    ),
                    (
                        "model",
                        member_object(vec![
                            (
                                "id",
                                rcode_core::ConfigValue::String("m2".to_string()),
                            ),
                            (
                                "hidden",
                                rcode_core::ConfigValue::String(
                                    "hidden-value".to_string(),
                                ),
                            ),
                        ]),
                    ),
                    (
                        "labels",
                        member_object(vec![
                            (
                                "x",
                                rcode_core::ConfigValue::String("one".to_string()),
                            ),
                            (
                                "y",
                                rcode_core::ConfigValue::String("two".to_string()),
                            ),
                        ]),
                    ),
                    (
                        "levels",
                        member_array(vec![
                            rcode_core::ConfigValue::from(1u64),
                            rcode_core::ConfigValue::from(2.5f64),
                            rcode_core::ConfigValue::from(-3i64),
                            rcode_core::ConfigValue::Bool(false),
                            rcode_core::ConfigValue::Null,
                            rcode_core::ConfigValue::String("two".to_string()),
                        ]),
                    ),
                ]),
            ),
            (
                "a",
                member_object(vec![
                    (
                        "kind",
                        rcode_core::ConfigValue::String("anthropic".to_string()),
                    ),
                    (
                        "model",
                        member_object(vec![(
                            "id",
                            rcode_core::ConfigValue::String("m1".to_string()),
                        )]),
                    ),
                    ("labels", member_object(Vec::new())),
                    ("levels", member_array(Vec::new())),
                ]),
            ),
        ]);
        let document = member_document(vec![(
            "members",
            member_object(vec![
                ("providers", providers),
                (
                    "other",
                    rcode_core::ConfigValue::String("not-selected".to_string()),
                ),
            ]),
        )]);
        let snapshot = member_snapshot(document);
        let (graph, owner, _) = member_graph(selection, false);
        let mut payload = member_payload(&graph, &snapshot, MEMBER_PATH);
        let Some(members) = payload.selected_members(&owner, &MEMBER_KEY).unwrap() else {
            panic!("complete evidence must admit the selected member tree");
        };
        let debug = format!("{members:?}");
        assert!(!debug.contains("secret-token"));
        assert!(!debug.contains("hidden-value"));
        assert!(!debug.contains("not-selected"));
        assert!(!debug.contains("api_key"));

        let MemberValue::Map(providers) = &members else {
            panic!("expected selected map");
        };
        assert_eq!(providers.len(), 2);
        let a = &providers.iter().find(|entry| entry.0 == "a").unwrap().1;
        let MemberValue::Fields(a_fields) = a else {
            panic!("expected selected fields");
        };
        assert_eq!(
            a_fields.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
            vec!["kind", "enabled", "model", "labels", "levels"]
        );
        assert_eq!(
            a_fields[0].1,
            MemberValue::Scalar(MemberScalar::String("anthropic"))
        );
        assert_eq!(a_fields[1].1, MemberValue::Absent);
        let MemberValue::Fields(a_model) = &a_fields[2].1 else {
            panic!("expected selected model fields");
        };
        assert_eq!(a_model.len(), 1);
        assert_eq!(a_model[0].0, "id");
        assert_eq!(
            a_model[0].1,
            MemberValue::Scalar(MemberScalar::String("m1"))
        );
        assert_eq!(a_fields[3].1, MemberValue::Map(Vec::new()));
        assert_eq!(a_fields[4].1, MemberValue::Array(Vec::new()));

        let b = &providers.iter().find(|entry| entry.0 == "b").unwrap().1;
        let MemberValue::Fields(b_fields) = b else {
            panic!("expected selected fields");
        };
        assert_eq!(
            b_fields[0].1,
            MemberValue::Scalar(MemberScalar::String("openai"))
        );
        assert_eq!(
            b_fields[1].1,
            MemberValue::Scalar(MemberScalar::Boolean(true))
        );
        let MemberValue::Fields(b_model) = &b_fields[2].1 else {
            panic!("expected selected model fields");
        };
        assert_eq!(b_model.len(), 1);
        assert_eq!(
            b_model[0].1,
            MemberValue::Scalar(MemberScalar::String("m2"))
        );
        let MemberValue::Map(labels) = &b_fields[3].1 else {
            panic!("expected selected labels map");
        };
        assert_eq!(labels.len(), 2);
        assert_eq!(
            labels.iter().find(|entry| entry.0 == "x").unwrap().1,
            MemberValue::Scalar(MemberScalar::String("one"))
        );
        assert_eq!(
            labels.iter().find(|entry| entry.0 == "y").unwrap().1,
            MemberValue::Scalar(MemberScalar::String("two"))
        );
        let MemberValue::Array(levels) = &b_fields[4].1 else {
            panic!("expected selected levels array");
        };
        assert_eq!(
            levels,
            &vec![
                MemberValue::Scalar(MemberScalar::Integer(1)),
                MemberValue::Scalar(MemberScalar::Float(2.5)),
                MemberValue::Scalar(MemberScalar::Integer(-3)),
                MemberValue::Scalar(MemberScalar::Boolean(false)),
                MemberValue::Null,
                MemberValue::Scalar(MemberScalar::String("two")),
            ]
        );
    }

    #[test]
    fn member_selection_requires_exact_complete_target_field_evidence() {
        let selection = MemberSelection::Fields(&[("public", MemberSelection::Scalar)]);
        let snapshot = member_snapshot(member_document_with_providers(member_object(vec![(
            "public",
            rcode_core::ConfigValue::String("ok".to_string()),
        )])));
        let (graph, owner, _) = member_graph(selection, false);

        let unknown_input = PresentationInput::from_selected_view(
            PresentationView::Effective,
            Arc::clone(&snapshot),
            PresentationEvidence::unknown(),
        );
        let mut unknown_payload = ConfigPresentationPayload::new(
            member_request(&graph, PresentationView::Effective),
            unknown_input,
            graph.clone(),
        )
        .unwrap();
        assert!(unknown_payload.is_default_only());
        assert!(unknown_payload
            .selected_members(&owner, &MEMBER_KEY)
            .unwrap()
            .is_none());

        let mut wrong_path = member_payload(
            &graph,
            &snapshot,
            FieldPath::new(&["members", "other"]),
        );
        assert!(wrong_path.is_default_only());
        assert!(wrong_path
            .selected_members(&owner, &MEMBER_KEY)
            .unwrap()
            .is_none());

        let other_snapshot = Arc::new((*snapshot).clone());
        let wrong_snapshot_input = PresentationInput::from_selected_view(
            PresentationView::Effective,
            Arc::clone(&snapshot),
            member_evidence(&graph, &other_snapshot, MEMBER_PATH, SourceFlags::default()),
        );
        let mut wrong_snapshot = ConfigPresentationPayload::new(
            member_request(&graph, PresentationView::Effective),
            wrong_snapshot_input,
            graph.clone(),
        )
        .unwrap();
        assert!(wrong_snapshot.is_default_only());
        assert!(wrong_snapshot
            .selected_members(&owner, &MEMBER_KEY)
            .unwrap()
            .is_none());

        let duplicate_evidence = PresentationEvidence::from_exact_view(
            Arc::clone(&snapshot),
            EvidenceSet::for_member_selection(
                graph.presentation_metadata(&MEMBER_KEY).unwrap(),
                PresentationView::Effective,
                PresentationProjection::Selected,
                vec![
                    FieldSourceEvidence {
                        path: MEMBER_PATH,
                        source: SourceFlags::default(),
                    },
                    FieldSourceEvidence {
                        path: MEMBER_PATH,
                        source: SourceFlags::default(),
                    },
                ],
                None,
            ),
        );
        let duplicate_input = PresentationInput::from_selected_view(
            PresentationView::Effective,
            Arc::clone(&snapshot),
            duplicate_evidence,
        );
        let mut duplicate = ConfigPresentationPayload::new(
            member_request(&graph, PresentationView::Effective),
            duplicate_input,
            graph.clone(),
        )
        .unwrap();
        assert!(duplicate.is_default_only());
        assert!(duplicate
            .selected_members(&owner, &MEMBER_KEY)
            .unwrap()
            .is_none());

        let mut complete = member_payload(&graph, &snapshot, MEMBER_PATH);
        assert!(!complete.is_default_only());
        let Some(members) = complete.selected_members(&owner, &MEMBER_KEY).unwrap() else {
            panic!("exact evidence must admit members");
        };
        let MemberValue::Fields(fields) = members else {
            panic!("expected selected fields");
        };
        assert_eq!(fields.len(), 1);
        assert_eq!(
            fields[0].1,
            MemberValue::Scalar(MemberScalar::String("ok"))
        );
    }

    #[test]
    fn member_selection_rejects_wrong_owner_key_and_full_field_facts() {
        let selection = MemberSelection::Fields(&[("public", MemberSelection::Scalar)]);
        let snapshot = member_snapshot(member_document_with_providers(member_object(vec![(
            "public",
            rcode_core::ConfigValue::String("ok".to_string()),
        )])));
        let (graph, owner, _) = member_graph(selection, false);

        let mut foreign = member_payload(&graph, &snapshot, MEMBER_PATH);
        foreign.push(&owner, presentation_row(MEMBER_KEY)).unwrap();
        assert!(!foreign.rows.is_empty());
        let (_, other_owner, _) = member_graph(selection, false);
        assert!(foreign.selected_members(&other_owner, &MEMBER_KEY).is_err());
        assert!(foreign.rows.is_empty());

        let mut wrong_key = member_payload(&graph, &snapshot, MEMBER_PATH);
        wrong_key.push(&owner, presentation_row(MEMBER_KEY)).unwrap();
        let other_key = PresentationKey::new(
            "members.providers.other",
            FieldPath::new(&["members", "other"]),
        );
        assert!(wrong_key.selected_members(&owner, &other_key).is_err());
        assert!(wrong_key.rows.is_empty());

        let mut facts = member_payload(&graph, &snapshot, MEMBER_PATH);
        facts.push(&owner, presentation_row(MEMBER_KEY)).unwrap();
        let error = facts
            .evaluation(&owner, &MEMBER_KEY, &MEMBER_FACT)
            .err()
            .expect("member selection must reject full-field facts");
        assert!(error.to_string().contains("member-selected"));
        assert!(facts.rows.is_empty());
    }

    #[test]
    fn member_selection_withholds_on_wrong_shape_and_reports_missing_members() {
        let selection = MemberSelection::Fields(&[("public", MemberSelection::Scalar)]);
        let (graph, owner, _) = member_graph(selection, false);

        let wrong_root = member_snapshot(member_document_with_providers(
            rcode_core::ConfigValue::String("not-an-object".to_string()),
        ));
        let mut payload = member_payload(&graph, &wrong_root, MEMBER_PATH);
        assert!(payload
            .selected_members(&owner, &MEMBER_KEY)
            .unwrap()
            .is_none());

        let wrong_leaf = member_snapshot(member_document_with_providers(member_object(vec![(
            "public",
            member_object(vec![(
                "nested",
                rcode_core::ConfigValue::Bool(true),
            )]),
        )])));
        let mut payload = member_payload(&graph, &wrong_leaf, MEMBER_PATH);
        assert!(payload
            .selected_members(&owner, &MEMBER_KEY)
            .unwrap()
            .is_none());

        let wrong_ancestor = member_snapshot(member_document(vec![(
            "members",
            rcode_core::ConfigValue::String("not-an-object".to_string()),
        )]));
        let mut payload = member_payload(&graph, &wrong_ancestor, MEMBER_PATH);
        assert!(payload
            .selected_members(&owner, &MEMBER_KEY)
            .unwrap()
            .is_none());

        let missing_root = member_snapshot(ConfigDocument::new());
        let mut payload = member_payload(&graph, &missing_root, MEMBER_PATH);
        let Some(members) = payload.selected_members(&owner, &MEMBER_KEY).unwrap() else {
            panic!("complete evidence must report absence");
        };
        assert_eq!(members, MemberValue::Absent);

        let nullable_selection = MemberSelection::Fields(&[
            ("public", MemberSelection::Scalar),
            (
                "cache",
                MemberSelection::Fields(&[("flag", MemberSelection::Scalar)]),
            ),
            ("levels", MemberSelection::Array(&MemberSelection::Scalar)),
        ]);
        let (nullable_graph, nullable_owner, _) =
            member_graph(nullable_selection, false);
        let nullable_snapshot =
            member_snapshot(member_document_with_providers(member_object(vec![
                (
                    "public",
                    rcode_core::ConfigValue::String("ok".to_string()),
                ),
                ("cache", rcode_core::ConfigValue::Null),
                ("levels", rcode_core::ConfigValue::Null),
            ])));
        let mut payload = member_payload(&nullable_graph, &nullable_snapshot, MEMBER_PATH);
        let Some(members) = payload
            .selected_members(&nullable_owner, &MEMBER_KEY)
            .unwrap()
        else {
            panic!("explicit null selected members must not withhold");
        };
        let MemberValue::Fields(fields) = members else {
            panic!("expected selected fields");
        };
        assert_eq!(
            fields[0].1,
            MemberValue::Scalar(MemberScalar::String("ok"))
        );
        assert_eq!(fields[1].1, MemberValue::Null);
        assert_eq!(fields[2].1, MemberValue::Null);
    }

    #[test]
    fn member_selection_skips_hidden_members_without_reading_values() {
        let selection = MemberSelection::Fields(&[
            ("public", MemberSelection::Scalar),
            ("secret", MemberSelection::Hidden),
            ("hidden_absent", MemberSelection::Hidden),
            ("absent", MemberSelection::Scalar),
            (
                "cache",
                MemberSelection::Fields(&[
                    ("scope", MemberSelection::Hidden),
                    ("explicit_writes", MemberSelection::Scalar),
                ]),
            ),
            ("hidden_map", MemberSelection::Map(&MemberSelection::Hidden)),
            ("hidden_array", MemberSelection::Array(&MemberSelection::Hidden)),
        ]);
        let snapshot = member_snapshot(member_document_with_providers(member_object(vec![
            (
                "public",
                rcode_core::ConfigValue::String("ok".to_string()),
            ),
            (
                "secret",
                rcode_core::ConfigValue::String("never-read".to_string()),
            ),
            (
                "cache",
                member_object(vec![
                    (
                        "scope",
                        rcode_core::ConfigValue::String("private-scope".to_string()),
                    ),
                    ("explicit_writes", rcode_core::ConfigValue::Bool(true)),
                ]),
            ),
            (
                "hidden_map",
                member_object(vec![(
                    "opaque",
                    rcode_core::ConfigValue::String("hidden-entry".to_string()),
                )]),
            ),
            (
                "hidden_array",
                member_array(vec![rcode_core::ConfigValue::String(
                    "hidden-item".to_string(),
                )]),
            ),
        ])));
        let (graph, owner, _) = member_graph(selection, false);
        let mut payload = member_payload(&graph, &snapshot, MEMBER_PATH);
        let Some(members) = payload.selected_members(&owner, &MEMBER_KEY).unwrap() else {
            panic!("complete evidence must admit the non-hidden members");
        };
        let debug = format!("{members:?}");
        for hidden in [
            "never-read",
            "private-scope",
            "hidden-entry",
            "hidden-item",
            "secret",
            "hidden_absent",
            "hidden_map",
            "hidden_array",
            "scope",
            "opaque",
        ] {
            assert!(!debug.contains(hidden));
        }
        let MemberValue::Fields(fields) = &members else {
            panic!("expected selected fields");
        };
        assert_eq!(
            fields.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
            vec!["public", "absent", "cache"]
        );
        assert_eq!(
            fields[0].1,
            MemberValue::Scalar(MemberScalar::String("ok"))
        );
        assert_eq!(fields[1].1, MemberValue::Absent);
        let MemberValue::Fields(cache) = &fields[2].1 else {
            panic!("expected selected cache fields");
        };
        assert_eq!(
            cache.iter().map(|(name, _)| *name).collect::<Vec<_>>(),
            vec!["explicit_writes"]
        );
        assert_eq!(
            cache[0].1,
            MemberValue::Scalar(MemberScalar::Boolean(true))
        );

        let (root_graph, root_owner, _) = member_graph(MemberSelection::Hidden, false);
        let empty = member_snapshot(ConfigDocument::new());
        let mut root_payload = member_payload(&root_graph, &empty, MEMBER_PATH);
        assert!(root_payload
            .selected_members(&root_owner, &MEMBER_KEY)
            .unwrap()
            .is_none());
    }

    #[test]
    fn member_selection_skips_wholly_masked_collections_before_reading_shape() {
        let selection = MemberSelection::Fields(&[
            ("public", MemberSelection::Scalar),
            ("masked_map", MemberSelection::Map(&MemberSelection::Hidden)),
            ("masked_array", MemberSelection::Array(&MemberSelection::Hidden)),
            ("missing_masked", MemberSelection::Array(&MemberSelection::Hidden)),
        ]);
        let snapshot = member_snapshot(member_document_with_providers(member_object(vec![
            (
                "public",
                rcode_core::ConfigValue::String("ok".to_string()),
            ),
            (
                "masked_map",
                rcode_core::ConfigValue::String("!command-derived-map".to_string()),
            ),
            (
                "masked_array",
                rcode_core::ConfigValue::String("command-derived-array".to_string()),
            ),
        ])));
        let (graph, owner, _) = member_graph(selection, false);
        let mut payload = member_payload(&graph, &snapshot, MEMBER_PATH);
        let Some(members) = payload.selected_members(&owner, &MEMBER_KEY).unwrap() else {
            panic!("wholly masked collections must not suppress public siblings");
        };
        let debug = format!("{members:?}");
        for masked in [
            "command-derived-map",
            "command-derived-array",
            "masked_map",
            "masked_array",
            "missing_masked",
        ] {
            assert!(!debug.contains(masked));
        }
        let MemberValue::Fields(fields) = members else {
            panic!("expected selected fields");
        };
        assert_eq!(fields.len(), 1);
        assert_eq!(fields[0].0, "public");
        assert_eq!(
            fields[0].1,
            MemberValue::Scalar(MemberScalar::String("ok"))
        );

        let (root_graph, root_owner, _) =
            member_graph(MemberSelection::Map(&MemberSelection::Hidden), false);
        let mut root_payload = member_payload(&root_graph, &snapshot, MEMBER_PATH);
        assert!(root_payload
            .selected_members(&root_owner, &MEMBER_KEY)
            .unwrap()
            .is_none());
    }

    #[test]
    fn member_selection_default_only_allows_only_source_free_default_fact() {
        let selection = MemberSelection::Fields(&[("public", MemberSelection::Scalar)]);
        let (graph, owner, default) = member_graph(selection, true);
        let default = default.ok_or("default fact missing").unwrap();
        let snapshot = member_snapshot(ConfigDocument::new());
        let request = member_request(&graph, PresentationView::Effective);
        let input = PresentationInput::from_selected_view(
            PresentationView::Effective,
            Arc::clone(&snapshot),
            PresentationEvidence::unknown(),
        );
        let mut batch = PresentationBatch::new(vec![(request, input)], graph).unwrap();
        batch
            .for_owner(&owner, |payload| {
                assert!(payload.is_default_only());
                assert!(payload
                    .selected_members(&owner, &MEMBER_KEY)?
                    .is_none());
                let value = payload
                    .evaluation(&owner, &MEMBER_KEY, &default)?
                    .expect("source-free default fact");
                assert_eq!(*value, 7);
                assert!(payload
                    .evaluation(&owner, &MEMBER_KEY, &MEMBER_FACT)?
                    .is_none());
                payload.push(
                    &owner,
                    PresentationRow::default_only(
                        MEMBER_KEY,
                        Some(SafeDisplayValue::integer(u64::from(*value))),
                    ),
                )
            })
            .unwrap();
        let scope = Scope::new_root(ConfigDocument::new());
        let rows = block_on_ready(batch.dispatch(&scope)).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].key, MEMBER_KEY);
        assert!(matches!(
            &rows[0].default,
            Disclosure::Known(Some(value)) if value.as_str() == "7"
        ));
        assert_eq!(rows[0].effective, Disclosure::Withheld);
        assert_eq!(rows[0].pending_source, Disclosure::Withheld);
        assert_eq!(rows[0].origin_source, Disclosure::Withheld);
        assert_eq!(rows[0].source, Disclosure::Withheld);
    }

    #[test]
    fn member_evidence_requires_exact_key_selector_view_projection_and_scope() {
        let selection = MemberSelection::Fields(&[("public", MemberSelection::Scalar)]);
        let snapshot = member_snapshot(member_document_with_providers(member_object(vec![(
            "public",
            rcode_core::ConfigValue::String("ok".to_string()),
        )])));
        let (graph, _, _) = member_graph(selection, false);
        let metadata = graph.presentation_metadata(&MEMBER_KEY).unwrap();
        let field = &metadata.field_closure()[0];
        let path = *field.path();
        let key = *metadata.key();
        let selected = *metadata.member_selection().unwrap();
        let other_key = PresentationKey::new("members.providers.other", path);
        let other_selection = MemberSelection::Fields(&[("other", MemberSelection::Scalar)]);
        let fields = || vec![FieldSourceEvidence { path, source: SourceFlags::default() }];
        let scoped = |raw: EvidenceSet| {
            EvidenceSet::for_selected_view(
                metadata,
                PresentationView::Effective,
                &snapshot,
                PresentationEvidence::from_exact_view(Arc::clone(&snapshot), raw),
            )
        };
        let good = scoped(EvidenceSet::new_member_selection(
            PresentationView::Effective,
            key,
            selected,
            PresentationProjection::Selected,
            fields(),
            None,
        ));
        assert_eq!(good.source(field), Disclosure::Known(SourceFlags::default()));
        assert_eq!(good.pending(), Disclosure::Withheld);
        assert_eq!(
            scoped(EvidenceSet::new(fields(), None)).source(field),
            Disclosure::Withheld
        );
        assert_eq!(
            scoped(EvidenceSet::new_member_selection(
                PresentationView::Effective,
                other_key,
                selected,
                PresentationProjection::Selected,
                fields(),
                None,
            ))
            .source(field),
            Disclosure::Withheld
        );
        assert_eq!(
            scoped(EvidenceSet::new_member_selection(
                PresentationView::Effective,
                key,
                other_selection,
                PresentationProjection::Selected,
                fields(),
                None,
            ))
            .source(field),
            Disclosure::Withheld
        );
        assert_eq!(
            scoped(EvidenceSet::new_member_selection(
                PresentationView::Pinned,
                key,
                selected,
                PresentationProjection::Selected,
                fields(),
                None,
            ))
            .source(field),
            Disclosure::Withheld
        );
        assert_eq!(
            scoped(EvidenceSet::new_member_selection(
                PresentationView::Effective,
                key,
                selected,
                PresentationProjection::Pending,
                fields(),
                None,
            ))
            .source(field),
            Disclosure::Withheld
        );

        let auxiliary = |raw: EvidenceSet| {
            EvidenceSet::for_auxiliary_view(
                metadata,
                PresentationView::Effective,
                PresentationProjection::Pending,
                raw,
            )
        };
        let Some(good_aux) = auxiliary(EvidenceSet::new_member_selection(
            PresentationView::Effective,
            key,
            selected,
            PresentationProjection::Pending,
            fields(),
            None,
        )) else {
            panic!("exact pending auxiliary evidence");
        };
        assert_eq!(
            good_aux.source(field),
            Disclosure::Known(SourceFlags::default())
        );
        assert_eq!(good_aux.pending(), Disclosure::Withheld);
        assert!(auxiliary(EvidenceSet::new(fields(), None)).is_none());
        assert!(auxiliary(EvidenceSet::new_member_selection(
            PresentationView::Effective,
            key,
            selected,
            PresentationProjection::Selected,
            fields(),
            None,
        ))
        .is_none());
        assert!(auxiliary(EvidenceSet::new_member_selection(
            PresentationView::Pinned,
            key,
            selected,
            PresentationProjection::Pending,
            fields(),
            None,
        ))
        .is_none());
        assert!(auxiliary(EvidenceSet::new_member_selection(
            PresentationView::Effective,
            other_key,
            selected,
            PresentationProjection::Pending,
            fields(),
            None,
        ))
        .is_none());
        assert!(auxiliary(EvidenceSet::new_member_selection(
            PresentationView::Effective,
            key,
            other_selection,
            PresentationProjection::Pending,
            fields(),
            None,
        ))
        .is_none());

        let (whole_graph, _, whole_key, _, root, _, _, _) =
            auxiliary_fixture(PresentationView::Effective);
        let whole_metadata = whole_graph.presentation_metadata(&whole_key).unwrap();
        let whole_field = &whole_metadata.field_closure()[0];
        let whole_fields = || {
            vec![FieldSourceEvidence {
                path: *whole_field.path(),
                source: SourceFlags::default(),
            }]
        };
        let member_for_whole = EvidenceSet::new_member_selection(
            PresentationView::Effective,
            whole_key,
            MemberSelection::Scalar,
            PresentationProjection::Selected,
            whole_fields(),
            None,
        );
        let scoped_member_for_whole = EvidenceSet::for_selected_view(
            whole_metadata,
            PresentationView::Effective,
            &root,
            PresentationEvidence::from_exact_view(Arc::clone(&root), member_for_whole),
        );
        assert_eq!(
            scoped_member_for_whole.source(whole_field),
            Disclosure::Withheld
        );
        assert!(EvidenceSet::for_auxiliary_view(
            whole_metadata,
            PresentationView::Effective,
            PresentationProjection::Pending,
            EvidenceSet::new_member_selection(
                PresentationView::Effective,
                whole_key,
                MemberSelection::Scalar,
                PresentationProjection::Pending,
                whole_fields(),
                None,
            ),
        )
        .is_none());
    }

    #[test]
    fn member_selection_pending_surfaces_only_proven_public_projection_difference() {
        let selection = MemberSelection::Fields(&[("public", MemberSelection::Scalar)]);
        let (graph, owner, effective, desired_same, desired_changed, restart_path) =
            member_restart_fixture(selection);
        let metadata = graph.presentation_metadata(&MEMBER_RESTART_KEY).unwrap();
        let field = &metadata.field_closure()[0];
        let row_key = *metadata.key();
        let source_evidence = || {
            vec![FieldSourceEvidence {
                path: *field.path(),
                source: SourceFlags::default(),
            }]
        };
        let run = |desired: &Arc<ConfigSnapshot>| {
            let root_evidence = PresentationEvidence::from_member_selection(
                Arc::clone(&effective),
                metadata,
                PresentationView::Effective,
                source_evidence(),
                Some(PendingObservation::from_core_admission(
                    Arc::clone(&effective),
                    vec![restart_path.clone()],
                )),
            );
            let pending_aux = AuxiliaryInput::from_member_sources(
                Arc::clone(desired),
                metadata,
                PresentationView::Effective,
                PresentationProjection::Pending,
                source_evidence(),
            );
            let input = PresentationInput::from_selected_view(
                PresentationView::Effective,
                Arc::clone(&effective),
                root_evidence,
            )
            .with_auxiliary(AuxiliaryRole::Pending, pending_aux);
            let request = PresentationRequest {
                view: PresentationView::Effective,
                metadata: metadata.clone(),
            };
            let mut batch =
                PresentationBatch::new(vec![(request, input)], graph.clone()).unwrap();
            batch
                .for_owner(&owner, |payload| {
                    if payload.projection() == PresentationProjection::Selected {
                        assert_eq!(payload.evidence().pending(), Disclosure::Withheld);
                    }
                    let public = {
                        let Some(MemberValue::Fields(fields)) = payload
                            .selected_members(&owner, &MEMBER_RESTART_KEY)?
                        else {
                            return Ok(());
                        };
                        let MemberValue::Scalar(MemberScalar::String(public)) = &fields[0].1
                        else {
                            return Ok(());
                        };
                        public.to_string()
                    };
                    payload.push(
                        &owner,
                        PresentationRow::new(
                            row_key,
                            Disclosure::Known(None),
                            Disclosure::Known(SafeDisplayValue::string(public)),
                            Disclosure::Known(ApplyTiming::Restart),
                            Disclosure::Known(SourceFlags::default()),
                        ),
                    )
                })
                .unwrap();
            let scope = Scope::new_root(ConfigDocument::new());
            block_on_ready(batch.dispatch(&scope)).unwrap()
        };

        let same_rows = run(&desired_same);
        assert_eq!(same_rows.len(), 1);
        assert_eq!(same_rows[0].pending, Disclosure::Known(None));
        assert_eq!(same_rows[0].pending_source, Disclosure::Withheld);

        let changed_rows = run(&desired_changed);
        assert_eq!(changed_rows.len(), 1);
        assert!(matches!(
            &changed_rows[0].pending,
            Disclosure::Known(Some(value)) if value.as_str() == "\"changed\""
        ));
        assert_eq!(
            changed_rows[0].pending_source,
            Disclosure::Known(SourceFlags::default())
        );
    }
}
