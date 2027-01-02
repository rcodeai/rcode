//! Owner-static typed configuration graph and exact metadata queries (`CQC-API-01..02`).
use crate::inventory::{ProtectedEntry, ProtectedPath};
use rcode_core::{
    ConfigComparator, ConfigDiagnostic, ConfigDocument, ConfigPath, ConfigResolutionContext,
    ConfigSnapshot, ConfigValue, CoreError, CoreResult,
};
use std::any::{Any, TypeId};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::sync::{Arc, Mutex, MutexGuard};

/// Stable semantic identity for a typed fact; it is never a configuration path (`CQC-API-01`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FactId(&'static str);

impl FactId {
    pub const fn new(name: &'static str) -> Self {
        Self(name)
    }

    pub const fn as_str(self) -> &'static str {
        self.0
    }
}

/// A typed, stable semantic fact key (`CQC-API-01`).
pub struct FactKey<T> {
    id: FactId,
    marker: PhantomData<fn() -> T>,
}

impl<T> FactKey<T> {
    pub const fn new(name: &'static str) -> Self {
        Self { id: FactId::new(name), marker: PhantomData }
    }

    pub const fn id(&self) -> FactId {
        self.id
    }
}

impl<T> Copy for FactKey<T> {}
impl<T> Clone for FactKey<T> {
    fn clone(&self) -> Self { *self }
}
impl<T> PartialEq for FactKey<T> {
    fn eq(&self, other: &Self) -> bool { self.id == other.id }
}
impl<T> Eq for FactKey<T> {}
impl<T> Hash for FactKey<T> {
    fn hash<H: Hasher>(&self, state: &mut H) { self.id.hash(state); }
}
impl<T> fmt::Debug for FactKey<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.id.fmt(f) }
}

/// An owner-local stable identity for one declared configuration field (`CQC-API-01`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FieldKey(&'static str);

impl FieldKey {
    pub const fn new(name: &'static str) -> Self { Self(name) }

    pub const fn name(self) -> &'static str { self.0 }
}

/// An exact static configuration path. It performs no normalization or prefix matching (`CQC-API-01`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct FieldPath(&'static [&'static str]);

impl FieldPath {
    pub const fn new(segments: &'static [&'static str]) -> Self { Self(segments) }

    pub const fn segments(self) -> &'static [&'static str] { self.0 }

    pub fn to_core_path(self) -> CoreResult<ConfigPath> {
        ConfigPath::new(self.0.iter().copied())
    }

    fn is_valid(self) -> bool {
        !self.0.is_empty() && self.0.iter().all(|segment| !segment.is_empty())
    }

    fn display_id(self) -> String { self.0.join(".") }

    fn matches_core_path(self, path: &ConfigPath) -> bool {
        self.0.len() == path.segments().len()
            && self.0.iter().zip(path.segments()).all(|(left, right)| *left == right.as_str())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SectionAbsent { Defaults, Empty, Reject, OwnerSpecific(&'static str) }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SectionNull { TreatAsAbsent, Reject, OwnerSpecific(&'static str) }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PartialSection { FillFieldDefaults, RequireComplete, OwnerSpecific(&'static str) }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnknownFields { Reject, Ignore, OwnerSpecific(&'static str) }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldAbsent { Required, DefaultFact, Optional, OwnerSpecific(&'static str) }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldNull { Reject, TreatAsAbsent, ExplicitNone, OwnerSpecific(&'static str) }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DisclosurePolicy { Withhold, OwnerSafeProjection }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PersistenceSensitivity { Ordinary, Sensitive, Credential }
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApplyTiming {
    Immediate,
    NextUse,
    NextTurn,
    NewSession,
    Restart,
    OwnerDefined(&'static str),
}

/// Restart behavior bound to the exact field path and Core comparator (`CQC-API-01`).
#[derive(Clone, Copy)]
pub struct RestartDeclaration {
    pub path: FieldPath,
    pub comparator_id: &'static str,
    pub comparator: ConfigComparator,
}

impl fmt::Debug for RestartDeclaration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RestartDeclaration")
            .field("path", &self.path)
            .field("comparator_id", &self.comparator_id)
            .finish_non_exhaustive()
    }
}

/// Static declaration scope governing whether project layers may supply a field (`CQC-API-01`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum FieldScope {
    #[default]
    Global,
    Workspace,
}

/// Metadata for one field's exact owner-declared semantics (`CQC-API-01`).
#[derive(Clone, Debug)]
pub struct FieldDeclaration {
    pub key: FieldKey,
    pub path: FieldPath,
    pub final_value: FactId,
    pub default_value: Option<FactId>,
    pub absent: FieldAbsent,
    pub null: FieldNull,
    pub apply: ApplyTiming,
    pub restart: Option<RestartDeclaration>,
    pub disclosure: DisclosurePolicy,
    pub persistence_sensitivity: PersistenceSensitivity,
    scope: FieldScope,
    protected_name: bool,
    protected_subtree: bool,
}

impl FieldDeclaration {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        key: FieldKey,
        path: FieldPath,
        final_value: FactId,
        default_value: Option<FactId>,
        absent: FieldAbsent,
        null: FieldNull,
        apply: ApplyTiming,
        restart: Option<RestartDeclaration>,
        disclosure: DisclosurePolicy,
        persistence_sensitivity: PersistenceSensitivity,
    ) -> Self {
        Self {
            key,
            path,
            final_value,
            default_value,
            absent,
            null,
            apply,
            restart,
            disclosure,
            persistence_sensitivity,
            scope: FieldScope::Global,
            protected_name: false,
            protected_subtree: false,
        }
    }

    /// Opts this exact declared field (and its value subtree) into workspace project layers.
    pub fn with_scope(mut self, scope: FieldScope) -> Self {
        self.scope = scope;
        self
    }

    /// Returns the static owner-declared field scope.
    pub fn scope(&self) -> FieldScope {
        self.scope
    }

    /// Marks the exact declared field name as public but protected (`CQC-API-02`).
    pub fn with_protected_name(mut self) -> Self {
        self.protected_name = true;
        self
    }

    /// Marks the declared path as an opaque protected subtree marker (`CQC-API-02`).
    pub fn with_protected_subtree(mut self) -> Self {
        self.protected_subtree = true;
        self
    }

    pub(crate) fn is_protected_name(&self) -> bool {
        self.protected_name
    }

    pub(crate) fn is_protected_subtree(&self) -> bool {
        self.protected_subtree
    }
}

/// Owner-static policy and exact field declarations (`CQC-API-01`).
#[derive(Clone, Debug)]
pub struct OwnerDeclaration {
    pub owner: &'static str,
    pub namespace: &'static str,
    pub validator_id: &'static str,
    pub section_absent: SectionAbsent,
    pub section_null: SectionNull,
    pub partial_section: PartialSection,
    pub unknown_fields: UnknownFields,
    pub fields: Vec<FieldDeclaration>,
}

impl OwnerDeclaration {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        owner: &'static str,
        namespace: &'static str,
        validator_id: &'static str,
        section_absent: SectionAbsent,
        section_null: SectionNull,
        partial_section: PartialSection,
        unknown_fields: UnknownFields,
        fields: Vec<FieldDeclaration>,
    ) -> Self {
        Self { owner, namespace, validator_id, section_absent, section_null, partial_section, unknown_fields, fields }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum InputKind { Required, Optional }

/// A statically typed required or optional fact edge (`CQC-API-01`).
#[derive(Clone, Copy)]
pub struct InputDeclaration {
    key: FactId,
    type_id: TypeId,
    kind: InputKind,
}

impl InputDeclaration {
    pub fn required<T: Send + Sync + 'static>(key: FactKey<T>) -> Self {
        Self { key: key.id(), type_id: TypeId::of::<T>(), kind: InputKind::Required }
    }

    pub fn optional<T: Send + Sync + 'static>(key: FactKey<T>) -> Self {
        Self { key: key.id(), type_id: TypeId::of::<T>(), kind: InputKind::Optional }
    }

    pub const fn key(self) -> FactId { self.key }

    pub const fn is_optional(self) -> bool { matches!(self.kind, InputKind::Optional) }
}

/// Candidate-bound raw document access and producer context (`CQC-API-01`, `CQC-ACC-03`).
pub struct Candidate<'a> {
    document: &'a ConfigDocument,
    context: &'a ConfigResolutionContext,
    raw_fields: &'a [DeclaredField],
}

impl Candidate<'_> {
    pub fn with_raw_field<R>(
        &self,
        field: &FieldKey,
        read: impl FnOnce(&ConfigDocument, &FieldPath) -> CoreResult<R>,
    ) -> CoreResult<R> {
        let Some(declaration) = self.raw_fields.iter().find(|declared| declared.key == *field) else {
            return Err(CoreError::Config("fact attempted to read an undeclared configuration field".to_string()));
        };
        read(self.document, &declaration.path)
    }

    pub fn context(&self) -> &ConfigResolutionContext { self.context }
}

/// Synchronous, deterministic producer function bound to its exact declared inputs (`CQC-API-01`).
pub type Compute<T> = for<'a> fn(&Candidate<'a>, &DeclaredInputs<'a>) -> CoreResult<T>;

/// Safe owner projection from one typed final session value to its stored form (`CQC-INV-90`).
pub type SessionValueEncoder<T> = fn(&T) -> CoreResult<ConfigValue>;

/// Safe owner projection for a selection projection on a live field (`CQC-INV-90`).
///
/// The encoder receives the selected name, or `None` for normal and missing-only capture,
/// which must encode an explicit absence.
pub type SessionSelectionEncoder<T> = fn(&T, Option<&str>) -> CoreResult<ConfigValue>;

/// Owner validator for one stored session value, returning a value-free failure (`CQC-INV-90`).
pub type SessionValueValidator = fn(&ConfigValue) -> CoreResult<()>;

/// A typed producer declaration registered by its owner (`CQC-API-01`).
pub struct FactDeclaration<T: Send + Sync + 'static> {
    key: FactKey<T>,
    context: ConfigResolutionContext,
    raw_fields: Vec<FieldKey>,
    inputs: Vec<InputDeclaration>,
    compute: Compute<T>,
}

impl<T: Send + Sync + 'static> FactDeclaration<T> {
    pub fn new(
        key: FactKey<T>,
        context: ConfigResolutionContext,
        raw_fields: impl IntoIterator<Item = FieldKey>,
        inputs: impl IntoIterator<Item = InputDeclaration>,
        compute: Compute<T>,
    ) -> Self {
        Self { key, context, raw_fields: raw_fields.into_iter().collect(), inputs: inputs.into_iter().collect(), compute }
    }

    fn into_record(self) -> RegisteredFact {
        let inputs = self.inputs.into_iter().map(InputEdge::from).collect();
        RegisteredFact {
            id: self.key.id(),
            type_id: TypeId::of::<T>(),
            context: Arc::new(self.context),
            raw_fields: self.raw_fields,
            inputs,
            compute: Arc::new(TypedCompute(self.compute)),
        }
    }
}

#[derive(Clone, Copy)]
struct InputEdge { key: FactId, type_id: TypeId, kind: InputKind }

impl From<InputDeclaration> for InputEdge {
    fn from(value: InputDeclaration) -> Self { Self { key: value.key, type_id: value.type_id, kind: value.kind } }
}

trait ErasedCompute: Send + Sync {
    fn run(&self, candidate: &Candidate<'_>, inputs: &DeclaredInputs<'_>) -> CoreResult<ErasedValue>;
}

struct TypedCompute<T: Send + Sync + 'static>(Compute<T>);

impl<T: Send + Sync + 'static> ErasedCompute for TypedCompute<T> {
    fn run(&self, candidate: &Candidate<'_>, inputs: &DeclaredInputs<'_>) -> CoreResult<ErasedValue> {
        (self.0)(candidate, inputs).map(|value| Arc::new(value) as ErasedValue)
    }
}

type ErasedValue = Arc<dyn Any + Send + Sync>;

struct RegisteredFact {
    id: FactId,
    type_id: TypeId,
    context: Arc<ConfigResolutionContext>,
    raw_fields: Vec<FieldKey>,
    inputs: Vec<InputEdge>,
    compute: Arc<dyn ErasedCompute>,
}

impl Clone for RegisteredFact {
    fn clone(&self) -> Self {
        Self {
            id: self.id,
            type_id: self.type_id,
            context: Arc::clone(&self.context),
            raw_fields: self.raw_fields.clone(),
            inputs: self.inputs.clone(),
            compute: Arc::clone(&self.compute),
        }
    }
}

trait ErasedSessionEncoder: Send + Sync {
    fn encode(&self, value: &ErasedValue, selection: Option<&str>) -> CoreResult<ConfigValue>;
}

struct TypedSessionEncoder<T: Send + Sync + 'static>(SessionValueEncoder<T>);

impl<T: Send + Sync + 'static> ErasedSessionEncoder for TypedSessionEncoder<T> {
    fn encode(&self, value: &ErasedValue, _: Option<&str>) -> CoreResult<ConfigValue> {
        let value = Arc::clone(value)
            .downcast::<T>()
            .map_err(|_| CoreError::Config("registered session field type mismatch".to_string()))?;
        (self.0)(&value)
    }
}

struct TypedSessionSelectionEncoder<T: Send + Sync + 'static>(SessionSelectionEncoder<T>);

impl<T: Send + Sync + 'static> ErasedSessionEncoder for TypedSessionSelectionEncoder<T> {
    fn encode(&self, value: &ErasedValue, selection: Option<&str>) -> CoreResult<ConfigValue> {
        let value = Arc::clone(value)
            .downcast::<T>()
            .map_err(|_| CoreError::Config("registered session field type mismatch".to_string()))?;
        (self.0)(&value, selection)
    }
}

struct RegisteredSessionField {
    field: FieldKey,
    type_id: TypeId,
    encode: Arc<dyn ErasedSessionEncoder>,
    validate: SessionValueValidator,
    selection: bool,
}

impl Clone for RegisteredSessionField {
    fn clone(&self) -> Self {
        Self {
            field: self.field,
            type_id: self.type_id,
            encode: Arc::clone(&self.encode),
            validate: self.validate,
            selection: self.selection,
        }
    }
}

/// A static presentation identity: public name and exact configuration path (`CQC-API-02`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct PresentationKey {
    name: &'static str,
    path: FieldPath,
}

impl PresentationKey {
    pub const fn new(name: &'static str, path: FieldPath) -> Self { Self { name, path } }

    pub const fn name(self) -> &'static str { self.name }

    pub const fn path(self) -> FieldPath { self.path }
}

/// Static closed member projection tree for one exact owned raw field (`CQC-API-02`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MemberSelection {
    /// Selects one scalar/null terminal value.
    Scalar,
    /// Selects literal object members by exact name, each with its own closed subtree.
    Fields(&'static [(&'static str, MemberSelection)]),
    /// Selects every map entry value with one static child subtree; dynamic keys are data only.
    Map(&'static MemberSelection),
    /// Selects every array item with one static child subtree, preserving item order.
    Array(&'static MemberSelection),
    /// Masks an arbitrary member value or subtree without reading or tainting it.
    Hidden,
}

impl MemberSelection {
    /// Returns whether this selection wholly masks its value without reading or inspecting it (`CQC-API-02`).
    ///
    /// Only `Hidden` and recursively wholly masked `Map`/`Array` selections are hidden; `Fields`
    /// always classifies named members rather than masking the whole table.
    pub fn is_hidden(&self) -> bool {
        match self {
            Self::Hidden => true,
            Self::Map(child) | Self::Array(child) => child.is_hidden(),
            Self::Scalar | Self::Fields(_) => false,
        }
    }
}

/// Closed safe dynamic value completion hint for `InputSyntax` (`CQC-API-02`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ValueCompletion {
    Providers,
    PhysicalProviders,
    Models,
    ModelSpecs,
    ThinkingLevels,
    Roles,
    Tools,
    CompactionStrategies,
    Sessions,
    StatusVariables,
    NotificationKinds,
    FilePaths,
    DirectoryPaths,
}

impl ValueCompletion {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Providers => "providers",
            Self::PhysicalProviders => "physical_providers",
            Self::Models => "models",
            Self::ModelSpecs => "model_specs",
            Self::ThinkingLevels => "thinking_levels",
            Self::Roles => "roles",
            Self::Tools => "tools",
            Self::CompactionStrategies => "compaction_strategies",
            Self::Sessions => "sessions",
            Self::StatusVariables => "status_variables",
            Self::NotificationKinds => "notification_kinds",
            Self::FilePaths => "file_paths",
            Self::DirectoryPaths => "directory_paths",
        }
    }
}

/// Static input syntax hint for safe completion (`CQC-API-02`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum InputSyntax {
    Bool,
    String,
    Enum(&'static [&'static str]),
    BoolArray,
    StringArray,
    EnumArray(&'static [&'static str]),
    ConstrainedString(&'static str),
    SuggestedString {
        rule: &'static str,
        completion: ValueCompletion,
    },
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
    pub min: Option<&'static str>,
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

/// Closed public registration metadata source attachable to a presentation guide (`CQC-API-02`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum GuideSource {
    /// Every registered status-variable declaration (`PROTO-API-09`, `PROTO-API-11`).
    StatusVariables,
    /// Visible registered tool names without definition callbacks (`PROTO-API-04`).
    ToolNames,
    /// Registered public virtual-file prefixes (`PROTO-API-04`).
    VirtualPrefixes,
}

/// Owner-static description and roots for one safe presentation row (`CQC-API-02`).
#[derive(Clone, Debug)]
pub struct PresentationDeclaration {
    pub key: PresentationKey,
    pub description: &'static str,
    pub fact_roots: Vec<FactId>,
    pub field_roots: Vec<FieldKey>,
    syntax: Option<InputSyntax>,
    member_selection: Option<MemberSelection>,
    member_schema: Option<MemberSelection>,
    guide: Option<&'static str>,
    guide_sources: &'static [GuideSource],
}

impl PresentationDeclaration {
    pub fn new(
        key: PresentationKey,
        description: &'static str,
        fact_roots: impl IntoIterator<Item = FactId>,
        field_roots: impl IntoIterator<Item = FieldKey>,
    ) -> Self {
        Self {
            key,
            description,
            fact_roots: fact_roots.into_iter().collect(),
            field_roots: field_roots.into_iter().collect(),
            syntax: None,
            member_selection: None,
            member_schema: None,
            guide: None,
            guide_sources: &[],
        }
    }

    /// Attaches optional static public usage Markdown to this presentation (`CQC-API-02`).
    pub fn with_guide(mut self, guide: &'static str) -> Self {
        self.guide = Some(guide);
        self
    }

    /// Attaches closed static public-metadata appendices alongside static guidance (`CQC-API-02`).
    pub fn with_guide_sources(mut self, sources: &'static [GuideSource]) -> Self {
        self.guide_sources = sources;
        self
    }

    /// Attaches a static input syntax hint to this presentation (`CQC-API-02`).
    pub fn with_syntax(mut self, syntax: InputSyntax) -> Self {
        self.syntax = Some(syntax);
        self
    }

    /// Declares a closed member projection for this exact owned field (`CQC-API-02`).
    ///
    /// A member-selected presentation must have no fact roots and may not evaluate full-field facts.
    pub fn with_member_selection(mut self, selection: MemberSelection) -> Self {
        self.member_selection = Some(selection);
        self
    }

    /// Declares the known typed member schema for an ordinary pre-existing owner composite (`CQC-API-02`).
    ///
    /// Schema metadata classifies known members in the name-only inventory; it never hides a member.
    pub fn with_member_schema(mut self, schema: MemberSelection) -> Self {
        self.member_schema = Some(schema);
        self
    }
}

/// An exact field identity and path included in verified metadata (`CQC-API-02`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DeclaredField {
    key: FieldKey,
    path: FieldPath,
}

impl DeclaredField {
    pub const fn key(&self) -> &FieldKey { &self.key }

    pub const fn path(&self) -> &FieldPath { &self.path }
}

/// Verified description and complete transitive closure for one presentation key (`CQC-API-02`).
#[derive(Clone, Debug)]
pub struct PresentationMetadata {
    key: PresentationKey,
    description: &'static str,
    fact_closure: Vec<FactId>,
    field_closure: Vec<DeclaredField>,
    restart_paths: Vec<FieldPath>,
    syntax: Option<InputSyntax>,
    member_selection: Option<MemberSelection>,
    member_schema: Option<MemberSelection>,
    guide: Option<&'static str>,
    guide_sources: &'static [GuideSource],
}

impl PresentationMetadata {
    pub const fn key(&self) -> &PresentationKey { &self.key }
    pub const fn guide(&self) -> Option<&'static str> { self.guide }
    pub const fn guide_sources(&self) -> &'static [GuideSource] { self.guide_sources }
    pub const fn description(&self) -> &'static str { self.description }

    pub fn fact_closure(&self) -> &[FactId] { &self.fact_closure }

    pub fn field_closure(&self) -> &[DeclaredField] { &self.field_closure }

    pub fn restart_paths(&self) -> &[FieldPath] { &self.restart_paths }

    /// Returns the optional static input syntax hint (`CQC-API-02`).
    pub const fn syntax(&self) -> Option<InputSyntax> { self.syntax }

    /// Returns the verified closed member selection for this exact field, when any (`CQC-API-02`).
    pub fn member_selection(&self) -> Option<&MemberSelection> { self.member_selection.as_ref() }

    /// Returns the verified known member schema for an ordinary presentation, when any (`CQC-API-02`).
    pub fn member_schema(&self) -> Option<&MemberSelection> { self.member_schema.as_ref() }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum BindingGraphErrorKind {
    InvalidDeclaration,
    DuplicateOwner,
    DuplicateField,
    DuplicateProducer,
    MissingRequiredProducer,
    TypeMismatch,
    DependencyCycle,
    DuplicatePresentationKey,
    DuplicatePresentationPath,
}

impl BindingGraphErrorKind {
    fn label(self) -> &'static str {
        match self {
            Self::InvalidDeclaration => "invalid declaration",
            Self::DuplicateOwner => "duplicate owner",
            Self::DuplicateField => "duplicate field",
            Self::DuplicateProducer => "duplicate producer",
            Self::MissingRequiredProducer => "missing required producer",
            Self::TypeMismatch => "fact type mismatch",
            Self::DependencyCycle => "fact dependency cycle",
            Self::DuplicatePresentationKey => "duplicate presentation key",
            Self::DuplicatePresentationPath => "duplicate presentation path",
        }
    }

    const fn code(self) -> &'static str {
        match self {
            Self::InvalidDeclaration => "invalid_declaration",
            Self::DuplicateOwner => "duplicate_owner",
            Self::DuplicateField => "duplicate_field",
            Self::DuplicateProducer => "duplicate_producer",
            Self::MissingRequiredProducer => "missing_required_producer",
            Self::TypeMismatch => "type_mismatch",
            Self::DependencyCycle => "dependency_cycle",
            Self::DuplicatePresentationKey => "duplicate_presentation_key",
            Self::DuplicatePresentationPath => "duplicate_presentation_path",
        }
    }

    const fn guidance(self) -> &'static str {
        match self {
            Self::InvalidDeclaration => {
                "declare non-empty unique owner, namespace, validator, field, fact and presentation identities"
            }
            Self::DuplicateOwner => "register each owner name and namespace exactly once",
            Self::DuplicateField => "declare each exact field path and field key exactly once",
            Self::DuplicateProducer => "register exactly one fact producer per fact id",
            Self::MissingRequiredProducer => "register the producer for every required input fact",
            Self::TypeMismatch => "bind each fact input only to a producer with the same Rust type",
            Self::DependencyCycle => "remove the cycle so fact dependencies form a DAG",
            Self::DuplicatePresentationKey => "register each presentation key name exactly once",
            Self::DuplicatePresentationPath => "register each exact presentation path exactly once",
        }
    }
}

/// Stable value-free whole-graph verification failure (`CQC-API-01`, `CQC-ACC-02`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BindingGraphError {
    kind: BindingGraphErrorKind,
    ids: Vec<String>,
}

impl BindingGraphError {
    pub fn kind(&self) -> BindingGraphErrorKind { self.kind }

    pub fn ids(&self) -> &[String] { &self.ids }

    /// Stable value-free owner diagnostic retaining the graph's sorted stable IDs (`CQC-API-01`, `CQC-ACC-02`).
    pub fn diagnostic(&self, owner: &'static str) -> ConfigDiagnostic {
        ConfigDiagnostic::new(
            owner,
            "binding_graph",
            self.kind.code(),
            self.kind.guidance(),
        )
        .with_stable_ids(self.ids.iter().cloned())
    }
}

impl fmt::Display for BindingGraphError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.kind.label())?;
        if !self.ids.is_empty() {
            write!(f, ": {}", self.ids.join(", "))?;
        }
        Ok(())
    }
}

impl std::error::Error for BindingGraphError {}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct GraphIssue { kind: BindingGraphErrorKind, ids: Vec<String> }

impl GraphIssue {
    fn new(kind: BindingGraphErrorKind, ids: impl IntoIterator<Item = String>) -> Self {
        let mut ids: Vec<_> = ids.into_iter().collect();
        ids.sort();
        ids.dedup();
        Self { kind, ids }
    }
}

struct OwnerToken { _identity: u8 }

struct OwnerRecord {
    token: Arc<OwnerToken>,
    declaration: OwnerDeclaration,
    facts: Vec<RegisteredFact>,
    presentations: Vec<PresentationDeclaration>,
    session_fields: Vec<RegisteredSessionField>,
}

impl Clone for OwnerRecord {
    fn clone(&self) -> Self {
        Self {
            token: Arc::clone(&self.token),
            declaration: self.declaration.clone(),
            facts: self.facts.iter().map(RegisteredFact::clone).collect(),
            presentations: self.presentations.clone(),
            session_fields: self.session_fields.iter().map(RegisteredSessionField::clone).collect(),
        }
    }
}

#[derive(Default)]
struct RegistryState { owners: Vec<OwnerRecord> }

#[derive(Default)]
struct RegistryIdentity { _identity: u8 }

#[derive(Default)]
struct RegistryInner {
    state: Mutex<RegistryState>,
    identity: Arc<RegistryIdentity>,
}

/// Composition-scoped mutable registration root (`CQC-API-01`).
#[derive(Clone, Default)]
pub struct BindingRegistry { inner: Arc<RegistryInner> }

impl BindingRegistry {
    pub fn new() -> Self { Self::default() }

    pub fn register_owner(&self, declaration: OwnerDeclaration) -> OwnerRegistration {
        let token = Arc::new(OwnerToken { _identity: 0 });
        lock_recover(&self.inner.state).owners.push(OwnerRecord {
            token: Arc::clone(&token),
            declaration,
            facts: Vec::new(),
            presentations: Vec::new(),
            session_fields: Vec::new(),
        });
        OwnerRegistration { registry: Arc::clone(&self.inner), token }
    }

    /// Verifies the entire graph read-only before any fact computation (`CQC-API-01`, `CQC-ACC-01..02`).
    pub fn verify(&self) -> Result<BindingGraph, BindingGraphError> {
        let owners = lock_recover(&self.inner.state).owners.clone();
        verify_owners(owners, Arc::clone(&self.inner.identity))
    }
    /// Returns verified metadata for one exact registered presentation path.
    pub fn presentation_for_path(
        &self,
        path: &ConfigPath,
    ) -> Result<Option<PresentationMetadata>, BindingGraphError> {
        let graph = self.verify()?;
        Ok(graph.presentation_for_path(path).cloned())
    }

    /// Returns all explicitly registered safe public presentation metadata in deterministic key order.
    pub fn presentation_metadata(&self) -> Result<Vec<PresentationMetadata>, BindingGraphError> {
        let graph = self.verify()?;
        Ok(graph.presentation_metadata_iter().cloned().collect())
    }

    /// Returns whether a canonical path is an authorized public name for display/status (`CQC-API-02/03`).
    pub fn is_authorized_public_path(&self, path: &ConfigPath) -> Result<bool, BindingGraphError> {
        Ok(self.verify()?.is_authorized_public_path(path))
    }

    /// Returns sensitivity for one exact declared leaf, independent of disclosure policy.
    pub fn persistence_sensitivity(
        &self,
        path: &ConfigPath,
    ) -> Result<Option<PersistenceSensitivity>, BindingGraphError> {
        let graph = self.verify()?;
        Ok(graph.persistence_sensitivity(path))
    }

    /// Returns unverified static declaration scope for an exact declared field path; never an admission gate (`CQC-API-01`).
    pub fn field_scope(&self, path: &ConfigPath) -> Option<FieldScope> {
        let state = lock_recover(&self.inner.state);
        state
            .owners
            .iter()
            .flat_map(|owner| owner.declaration.fields.iter())
            .find(|field| field.path.matches_core_path(path))
            .map(FieldDeclaration::scope)
    }
}

/// Owner-bound registration handle for facts, presentation roots, and exact-candidate evaluations (`CQC-API-01..02`).
#[derive(Clone)]
pub struct OwnerRegistration {
    registry: Arc<RegistryInner>,
    token: Arc<OwnerToken>,
}

impl OwnerRegistration {
    pub fn register_fact<T: Send + Sync + 'static>(&self, fact: FactDeclaration<T>) -> CoreResult<()> {
        let mut state = lock_recover(&self.registry.state);
        let Some(owner) = state.owners.iter_mut().find(|owner| Arc::ptr_eq(&owner.token, &self.token)) else {
            return Err(CoreError::Config("owner registration is not part of this composition".to_string()));
        };
        owner.facts.push(fact.into_record());
        Ok(())
    }

    pub fn register_presentation(&self, declaration: PresentationDeclaration) -> CoreResult<()> {
        let mut state = lock_recover(&self.registry.state);
        let Some(owner) = state.owners.iter_mut().find(|owner| Arc::ptr_eq(&owner.token, &self.token)) else {
            return Err(CoreError::Config("owner registration is not part of this composition".to_string()));
        };
        owner.presentations.push(declaration);
        Ok(())
    }

    /// Binds one declared `NewSession` field's final fact to its safe projection and validator (`CQC-INV-90`).
    pub fn register_session_field<T: Send + Sync + 'static>(
        &self,
        field: FieldKey,
        encode: SessionValueEncoder<T>,
        validate: SessionValueValidator,
    ) -> CoreResult<()> {
        let mut state = lock_recover(&self.registry.state);
        let Some(owner) = state.owners.iter_mut().find(|owner| Arc::ptr_eq(&owner.token, &self.token)) else {
            return Err(CoreError::Config("owner registration is not part of this composition".to_string()));
        };
        owner.session_fields.push(RegisteredSessionField {
            field,
            type_id: TypeId::of::<T>(),
            encode: Arc::new(TypedSessionEncoder(encode)),
            validate,
            selection: false,
        });
        Ok(())
    }

    /// Binds one live field's final fact to a selection projection and validator (`CQC-INV-90`).
    ///
    /// The encoder receives the selected name, or `None` for normal and missing-only capture.
    pub fn register_session_selection<T: Send + Sync + 'static>(
        &self,
        field: FieldKey,
        encode: SessionSelectionEncoder<T>,
        validate: SessionValueValidator,
    ) -> CoreResult<()> {
        let mut state = lock_recover(&self.registry.state);
        let Some(owner) = state.owners.iter_mut().find(|owner| Arc::ptr_eq(&owner.token, &self.token)) else {
            return Err(CoreError::Config("owner registration is not part of this composition".to_string()));
        };
        owner.session_fields.push(RegisteredSessionField {
            field,
            type_id: TypeId::of::<T>(),
            encode: Arc::new(TypedSessionSelectionEncoder(encode)),
            validate,
            selection: true,
        });
        Ok(())
    }

    /// Creates a fresh memoized evaluation of the exact supplied snapshot (`CQC-API-01`, `CQC-ACC-04`).
    pub fn evaluation(&self, graph: &BindingGraph, snapshot: Arc<ConfigSnapshot>) -> CoreResult<OwnerEvaluation> {
        let Some(owner_index) = graph.inner.owners.iter().position(|owner| Arc::ptr_eq(&owner.token, &self.token)) else {
            return Err(CoreError::Config("owner is not present in the verified binding graph".to_string()));
        };
        Ok(OwnerEvaluation::new(graph.clone(), owner_index, snapshot, None))
    }
}

struct VerifiedOwner {
    token: Arc<OwnerToken>,
    declaration: OwnerDeclaration,
    facts: Vec<RegisteredFact>,
    presentations: Vec<PresentationDeclaration>,
    session_fields: Vec<RegisteredSessionField>,
}

struct Producer {
    type_id: TypeId,
    context: Arc<ConfigResolutionContext>,
    raw_fields: Vec<DeclaredField>,
    inputs: Vec<InputEdge>,
    compute: Arc<dyn ErasedCompute>,
}

struct VerifiedPresentation {
    owner_index: usize,
    metadata: PresentationMetadata,
    fact_roots: BTreeSet<FactId>,
}

struct VerifiedSessionField {
    owner_index: usize,
    path: FieldPath,
    final_fact: FactId,
    type_id: TypeId,
    encode: Arc<dyn ErasedSessionEncoder>,
    validate: SessionValueValidator,
    selection: bool,
}

struct VerifiedGraph {
    registry_identity: Arc<RegistryIdentity>,
    owners: Vec<VerifiedOwner>,
    producers: BTreeMap<FactId, Producer>,
    presentations: BTreeMap<PresentationKey, VerifiedPresentation>,
    fields_by_path: BTreeMap<FieldPath, FieldDeclaration>,
    restart_by_path: BTreeMap<FieldPath, RestartDeclaration>,
    protected_entries: Vec<ProtectedEntry>,
    session_fields: BTreeMap<String, VerifiedSessionField>,
}

/// Immutable, cloneable result of whole-graph verification (`CQC-API-01..02`).
///
/// Clones share only verified graph data. Each evaluation owns an independent candidate-local memo.
#[derive(Clone)]
pub struct BindingGraph { inner: Arc<VerifiedGraph> }

/// Compatibility name for the verified immutable binding graph.
pub type FinalizedBindings = BindingGraph;

impl BindingGraph {
    fn field_path_is_protected(&self, path: FieldPath) -> bool {
        self.inner.fields_by_path.values().any(|field| {
            if field.protected_subtree {
                path.segments().starts_with(field.path.segments())
            } else {
                field.protected_name && field.path == path
            }
        })
    }

    pub(crate) fn declared_fields(&self) -> impl Iterator<Item = &FieldDeclaration> {
        self.inner.fields_by_path.values()
    }

    fn presentation_is_public(&self, presentation: &VerifiedPresentation) -> bool {
        !self.field_path_is_protected(presentation.metadata.key.path)
    }

    fn presentation_for_path(&self, path: &ConfigPath) -> Option<&PresentationMetadata> {
        self.inner.presentations.values()
            .filter(|presentation| self.presentation_is_public(presentation))
            .find(|presentation| presentation.metadata.key.path.matches_core_path(path))
            .map(|presentation| &presentation.metadata)
    }

    pub(crate) fn presentation_metadata(&self, key: &PresentationKey) -> Option<&PresentationMetadata> {
        let presentation = self.inner.presentations.get(key)?;
        self.presentation_is_public(presentation).then_some(&presentation.metadata)
    }

    /// Returns the source-independent declared default fact for a verified public key (`CQC-API-02`).
    pub(crate) fn source_free_default_fact(&self, key: &PresentationKey) -> Option<FactId> {
        let presentation = self.inner.presentations.get(key)?;
        if !self.presentation_is_public(presentation) {
            return None;
        }
        let field = self.inner.fields_by_path.get(&key.path())?;
        let default = field.default_value?;
        let producer = self.inner.producers.get(&default)?;
        (producer.raw_fields.is_empty() && producer.inputs.is_empty()).then_some(default)
    }

    /// Selects public verified presentation metadata by exact decoded segment prefix (`CQC-API-02`).
    pub fn select_presentation_metadata(&self, selector: &[String]) -> Vec<PresentationMetadata> {
        let mut selected: Vec<_> = self
            .inner
            .presentations
            .values()
            .filter(|presentation| self.presentation_is_public(presentation))
            .filter(|presentation| {
                selector.is_empty()
                    || (presentation.metadata.key.path.segments().len() >= selector.len()
                        && presentation
                            .metadata
                            .key
                            .path
                            .segments()
                            .iter()
                            .zip(selector)
                            .all(|(segment, selected)| *segment == selected.as_str()))
            })
            .map(|presentation| presentation.metadata.clone())
            .collect();
        selected.sort_by_key(|metadata| (metadata.key.name(), metadata.key.path()));
        selected
    }

    /// Returns the complete verified static protected inventory (`CQC-API-02`).
    pub fn protected_entries(&self) -> Vec<ProtectedEntry> {
        self.inner.protected_entries.clone()
    }

    /// Selects verified static protected entries by exact decoded segment prefix (`CQC-API-02`).
    pub fn select_protected_entries(&self, selector: &[String]) -> Vec<ProtectedEntry> {
        self.inner
            .protected_entries
            .iter()
            .filter(|entry| entry.path.matches_selector(selector))
            .cloned()
            .collect()
    }

    /// Returns whether a canonical path matches an authorized public display name (`CQC-API-02/03`).
    pub fn is_authorized_public_path(&self, path: &ConfigPath) -> bool {
        if self
            .inner
            .protected_entries
            .iter()
            .any(|entry| entry.path.matches_core_path(path))
        {
            return true;
        }
        self.inner
            .presentations
            .values()
            .filter(|presentation| self.presentation_is_public(presentation))
            .any(|presentation| presentation.metadata.key.path.matches_core_path(path))
    }
    pub(crate) fn presentation_owner_matches(
        &self,
        owner: &OwnerRegistration,
        key: &PresentationKey,
    ) -> CoreResult<bool> {
        if !Arc::ptr_eq(&self.inner.registry_identity, &owner.registry.identity) {
            return Err(CoreError::Config(
                "presentation owner registration belongs to another composition".to_string(),
            ));
        }
        let Some(owner_index) = self.inner.owners.iter()
            .position(|verified| Arc::ptr_eq(&verified.token, &owner.token))
        else {
            return Err(CoreError::Config(
                "presentation owner registration is not in the verified graph".to_string(),
            ));
        };
        Ok(self.inner.presentations.get(key)
            .is_some_and(|presentation| presentation.owner_index == owner_index))
    }

    pub(crate) fn verify_presentation_owner(
        &self,
        owner: &OwnerRegistration,
        key: &PresentationKey,
    ) -> CoreResult<()> {
        if self.presentation_owner_matches(owner, key)? {
            Ok(())
        } else {
            Err(CoreError::Config(
                "presentation key is not registered to this owner".to_string(),
            ))
        }
    }

    /// Borrows every verified public presentation in deterministic key order (`CQC-API-02`).
    pub fn presentation_metadata_iter(&self) -> impl Iterator<Item = &PresentationMetadata> {
        self.inner
            .presentations
            .values()
            .filter(|presentation| self.presentation_is_public(presentation))
            .map(|presentation| &presentation.metadata)
    }

    /// Returns verified static declaration scope only for an exact declared field path (`CQC-API-01`).
    pub fn field_scope(&self, path: &ConfigPath) -> Option<FieldScope> {
        self.inner
            .fields_by_path
            .iter()
            .find(|(field_path, _)| field_path.matches_core_path(path))
            .map(|(_, field)| field.scope())
    }

    /// Returns verified static declaration scope for an exact or nearest enclosing declared field (`CQC-API-01`).
    pub fn enclosing_field_scope(&self, path: &ConfigPath) -> Option<FieldScope> {
        self.inner
            .fields_by_path
            .values()
            .filter(|field| {
                let field_segments = field.path.segments();
                let path_segments = path.segments();
                path_segments.len() >= field_segments.len()
                    && field_segments
                        .iter()
                        .zip(path_segments)
                        .all(|(field_segment, segment)| *field_segment == segment.as_str())
            })
            .max_by_key(|field| field.path.segments().len())
            .map(FieldDeclaration::scope)
    }

    /// Returns only an exact registered leaf classification; unknown paths remain unowned.
    fn persistence_sensitivity(&self, path: &ConfigPath) -> Option<PersistenceSensitivity> {
        self.inner.fields_by_path.iter()
            .find(|(field_path, _)| field_path.matches_core_path(path))
            .map(|(_, field)| field.persistence_sensitivity)
    }

    /// Returns exact restart comparator metadata, without path-prefix inference.
    pub fn restart_declaration_for_path(&self, path: &ConfigPath) -> Option<&RestartDeclaration> {
        self.inner.restart_by_path.iter()
            .find(|(field_path, _)| field_path.matches_core_path(path))
            .map(|(_, restart)| restart)
    }

    pub(crate) fn evaluation_for_presentation(
        &self,
        snapshot: Arc<ConfigSnapshot>,
        key: &PresentationKey,
    ) -> CoreResult<OwnerEvaluation> {
        let Some(presentation) = self.inner.presentations.get(key) else {
            return Err(CoreError::Config("presentation key is not registered".to_string()));
        };
        Ok(OwnerEvaluation::new(
            self.clone(),
            presentation.owner_index,
            snapshot,
            Some(presentation.fact_roots.clone()),
        ))
    }

    pub(crate) fn evaluation_for_default_only_presentation(
        &self,
        snapshot: Arc<ConfigSnapshot>,
        key: &PresentationKey,
        default_fact: FactId,
    ) -> CoreResult<OwnerEvaluation> {
        let Some(presentation) = self.inner.presentations.get(key) else {
            return Err(CoreError::Config("presentation key is not registered".to_string()));
        };
        let mut roots = presentation.fact_roots.clone();
        roots.insert(default_fact);
        Ok(OwnerEvaluation::new(
            self.clone(),
            presentation.owner_index,
            snapshot,
            Some(roots),
        ))
    }

    /// Captures every registered `NewSession` field from one effective snapshot (`CQC-INV-90`).
    ///
    /// Selection projections encode explicit absence (`None`). Returns no partial document when
    /// any field fails to evaluate, encode, or validate.
    pub fn capture_session_settings(&self, snapshot: Arc<ConfigSnapshot>) -> CoreResult<ConfigDocument> {
        let existing = ConfigDocument::new();
        self.capture_missing_session_settings(snapshot, &existing)
    }

    /// Captures every registered session setting, passing `selection` only to the projection
    /// registered at `path` (`CQC-INV-90`).
    ///
    /// Every other selection projection encodes explicit absence (`None`). Rejects unknown or
    /// non-selection paths and encoder failures atomically with no partial document.
    pub fn capture_session_settings_with_selection(
        &self,
        snapshot: Arc<ConfigSnapshot>,
        path: FieldPath,
        selection: &str,
    ) -> CoreResult<ConfigDocument> {
        let Some(key) = encode_session_path(path) else {
            return Err(invalid_session_selection(path));
        };
        let Some(target) = self.inner.session_fields.get(&key) else {
            return Err(invalid_session_selection(path));
        };
        if !target.selection {
            return Err(invalid_session_selection(path));
        }
        let mut evaluations: HashMap<usize, OwnerEvaluation> = HashMap::new();
        let mut document = ConfigDocument::new();
        for (field_key, session) in &self.inner.session_fields {
            let selected = (field_key == &key).then_some(selection);
            let encoded = self.evaluate_session_setting(&mut evaluations, &snapshot, session, selected)?;
            document.insert(field_key.clone(), encoded);
        }
        Ok(document)
    }

    /// Returns whether every registered session path is present in the document (`CQC-INV-90`).
    pub fn session_settings_complete(&self, document: &ConfigDocument) -> bool {
        self.inner
            .session_fields
            .keys()
            .all(|key| document.contains_key(key))
    }

    /// Captures only registered session paths absent from `existing` (`CQC-INV-90`).
    ///
    /// Present paths are never evaluated, encoded, or validated. Selection projections encode
    /// explicit absence (`None`). Returns no partial document.
    pub fn capture_missing_session_settings(
        &self,
        snapshot: Arc<ConfigSnapshot>,
        existing: &ConfigDocument,
    ) -> CoreResult<ConfigDocument> {
        let mut evaluations: HashMap<usize, OwnerEvaluation> = HashMap::new();
        let mut document = ConfigDocument::new();
        for (key, session) in &self.inner.session_fields {
            if existing.contains_key(key) {
                continue;
            }
            let encoded = self.evaluate_session_setting(&mut evaluations, &snapshot, session, None)?;
            document.insert(key.clone(), encoded);
        }
        Ok(document)
    }

    fn evaluate_session_setting(
        &self,
        evaluations: &mut HashMap<usize, OwnerEvaluation>,
        snapshot: &Arc<ConfigSnapshot>,
        session: &VerifiedSessionField,
        selection: Option<&str>,
    ) -> CoreResult<ConfigValue> {
        let evaluation = evaluations.entry(session.owner_index).or_insert_with(|| {
            OwnerEvaluation::new(
                self.clone(),
                session.owner_index,
                Arc::clone(snapshot),
                None,
            )
        });
        let value = evaluation
            .get_erased(session.final_fact, session.type_id)
            .map_err(|_| invalid_session_setting(session.path))?;
        let encoded = session
            .encode
            .encode(&value, selection)
            .map_err(|_| invalid_session_setting(session.path))?;
        (session.validate)(&encoded).map_err(|_| invalid_session_setting(session.path))?;
        Ok(encoded)
    }

    /// Validates present registered session values while preserving every unknown path (`CQC-INV-90`).
    pub fn validate_session_settings(&self, document: &ConfigDocument) -> CoreResult<()> {
        for (key, session) in &self.inner.session_fields {
            let Some(value) = document.get(key) else { continue; };
            (session.validate)(value).map_err(|_| invalid_session_setting(session.path))?;
        }
        Ok(())
    }
}

/// Reads one exact qualified session setting path, distinguishing absence from a present null (`CQC-INV-90`).
pub fn session_setting<'a>(
    document: &'a ConfigDocument,
    path: FieldPath,
) -> Option<&'a ConfigValue> {
    let key = encode_session_path(path)?;
    document.get(&key)
}

/// Exact-snapshot fact evaluation with a local memo, never shared across candidates (`CQC-API-01`, `CQC-ACC-04`).
pub struct OwnerEvaluation {
    graph: BindingGraph,
    owner_index: usize,
    snapshot: Arc<ConfigSnapshot>,
    memo: RefCell<HashMap<FactId, ErasedValue>>,
    in_progress: RefCell<HashSet<FactId>>,
    presentation_roots: Option<BTreeSet<FactId>>,
}

/// Result of one presentation-root evaluation: an admitted value or producer value rejection (`CQC-API-02`).
pub(crate) enum PresentationFact<T> {
    Value(Arc<T>),
    Rejected(CoreError),
}

impl OwnerEvaluation {
    fn new(
        graph: BindingGraph,
        owner_index: usize,
        snapshot: Arc<ConfigSnapshot>,
        presentation_roots: Option<BTreeSet<FactId>>,
    ) -> Self {
        Self { graph, owner_index, snapshot, memo: RefCell::new(HashMap::new()), in_progress: RefCell::new(HashSet::new()), presentation_roots }
    }

    pub fn get<T: Send + Sync + 'static>(&self, key: &FactKey<T>) -> CoreResult<Arc<T>> {
        let owner = &self.graph.inner.owners[self.owner_index].declaration;
        let allowed = owner.fields.iter().any(|field| {
            field.final_value == key.id() || field.default_value == Some(key.id())
        });
        if !allowed {
            return Err(CoreError::Config("fact is not a final or default value declared by this owner".to_string()));
        }
        self.get_erased(key.id(), TypeId::of::<T>())?.downcast::<T>()
            .map_err(|_| CoreError::Config("registered fact type does not match requested type".to_string()))
    }

    pub(crate) fn get_presentation_fact<T: Send + Sync + 'static>(&self, key: &FactKey<T>) -> CoreResult<Arc<T>> {
        match self.get_presentation_fact_outcome(key)? {
            PresentationFact::Value(value) => Ok(value),
            PresentationFact::Rejected(error) => Err(error),
        }
    }

    /// Separates producer value rejection from structural presentation evaluation errors (`CQC-API-02`).
    pub(crate) fn get_presentation_fact_outcome<T: Send + Sync + 'static>(
        &self,
        key: &FactKey<T>,
    ) -> CoreResult<PresentationFact<T>> {
        if !self.presentation_roots.as_ref().is_some_and(|roots| roots.contains(&key.id())) {
            return Err(CoreError::Config("fact is not a direct root of this presentation".to_string()));
        }
        let Some(producer) = self.graph.inner.producers.get(&key.id()) else {
            return Err(CoreError::Config("fact producer is not registered".to_string()));
        };
        if producer.type_id != TypeId::of::<T>() {
            return Err(CoreError::Config("registered fact type does not match requested type".to_string()));
        }
        if let Some(value) = self.memo.borrow().get(&key.id()).cloned() {
            return value
                .downcast::<T>()
                .map(PresentationFact::Value)
                .map_err(|_| CoreError::Config("registered fact type does not match requested type".to_string()));
        }
        if !self.in_progress.borrow_mut().insert(key.id()) {
            return Err(CoreError::Config("fact evaluation encountered a dependency cycle".to_string()));
        }
        let candidate = Candidate {
            document: self.snapshot.document(),
            context: producer.context.as_ref(),
            raw_fields: &producer.raw_fields,
        };
        let inputs = DeclaredInputs { evaluation: self, edges: &producer.inputs };
        let result = producer.compute.run(&candidate, &inputs);
        self.in_progress.borrow_mut().remove(&key.id());
        match result {
            Ok(value) => {
                self.memo.borrow_mut().insert(key.id(), Arc::clone(&value));
                value
                    .downcast::<T>()
                    .map(PresentationFact::Value)
                    .map_err(|_| CoreError::Config("registered fact type does not match requested type".to_string()))
            }
            Err(error) => Ok(PresentationFact::Rejected(error)),
        }
    }

    fn get_erased(&self, id: FactId, expected_type: TypeId) -> CoreResult<ErasedValue> {
        let Some(producer) = self.graph.inner.producers.get(&id) else {
            return Err(CoreError::Config("fact producer is not registered".to_string()));
        };
        if producer.type_id != expected_type {
            return Err(CoreError::Config("registered fact type does not match requested type".to_string()));
        }
        if let Some(value) = self.memo.borrow().get(&id).cloned() { return Ok(value); }
        if !self.in_progress.borrow_mut().insert(id) {
            return Err(CoreError::Config("fact evaluation encountered a dependency cycle".to_string()));
        }

        let candidate = Candidate {
            document: self.snapshot.document(),
            context: producer.context.as_ref(),
            raw_fields: &producer.raw_fields,
        };
        let inputs = DeclaredInputs { evaluation: self, edges: &producer.inputs };
        let result = producer.compute.run(&candidate, &inputs);
        self.in_progress.borrow_mut().remove(&id);
        if let Ok(value) = &result { self.memo.borrow_mut().insert(id, Arc::clone(value)); }
        result
    }
}

/// Typed access to only one producer's statically declared edges (`CQC-API-01`, `CQC-ACC-03`).
pub struct DeclaredInputs<'a> {
    evaluation: &'a OwnerEvaluation,
    edges: &'a [InputEdge],
}

impl DeclaredInputs<'_> {
    pub fn get<T: Send + Sync + 'static>(&self, key: &FactKey<T>) -> CoreResult<Arc<T>> {
        let edge = self.find_edge(key, InputKind::Required)?;
        let value = self.evaluation.get_erased(edge.key, edge.type_id)?;
        value.downcast::<T>().map_err(|_| CoreError::Config("registered fact type does not match declared input".to_string()))
    }

    pub fn optional<T: Send + Sync + 'static>(&self, key: &FactKey<T>) -> CoreResult<Option<Arc<T>>> {
        let edge = self.find_edge(key, InputKind::Optional)?;
        if !self.evaluation.graph.inner.producers.contains_key(&edge.key) { return Ok(None); }
        let value = self.evaluation.get_erased(edge.key, edge.type_id)?;
        value.downcast::<T>().map(Some).map_err(|_| CoreError::Config("registered fact type does not match declared input".to_string()))
    }

    fn find_edge<T: Send + Sync + 'static>(&self, key: &FactKey<T>, kind: InputKind) -> CoreResult<InputEdge> {
        let Some(edge) = self.edges.iter().find(|edge| edge.key == key.id()) else {
            return Err(CoreError::Config("fact access was not declared as an input edge".to_string()));
        };
        if edge.kind != kind {
            return Err(CoreError::Config("fact access does not match the declared edge policy".to_string()));
        }
        if edge.type_id != TypeId::of::<T>() {
            return Err(CoreError::Config("requested fact type does not match declared input".to_string()));
        }
        Ok(*edge)
    }
}

fn verify_owners(
    owners: Vec<OwnerRecord>,
    registry_identity: Arc<RegistryIdentity>,
) -> Result<BindingGraph, BindingGraphError> {
    let mut issues = BTreeSet::new();
    validate_owners(&owners, &mut issues);
    if let Some(issue) = issues.into_iter().next() {
        return Err(BindingGraphError { kind: issue.kind, ids: issue.ids });
    }

    let mut verified_owners = Vec::with_capacity(owners.len());
    let mut field_maps = Vec::with_capacity(owners.len());
    let mut fields_by_path = BTreeMap::new();
    let mut restart_by_path = BTreeMap::new();
    for owner in owners {
        let mut field_map = BTreeMap::new();
        for field in &owner.declaration.fields {
            let declared = DeclaredField { key: field.key, path: field.path };
            field_map.insert(field.key, declared);
            fields_by_path.insert(field.path, field.clone());
            if let Some(restart) = field.restart { restart_by_path.insert(field.path, restart); }
        }
        field_maps.push(field_map);
        verified_owners.push(VerifiedOwner {
            token: owner.token,
            declaration: owner.declaration,
            facts: owner.facts,
            presentations: owner.presentations,
            session_fields: owner.session_fields,
        });
    }

    let mut producers = BTreeMap::new();
    for (owner_index, owner) in verified_owners.iter().enumerate() {
        for fact in &owner.facts {
            let raw_fields = fact.raw_fields.iter()
                .filter_map(|key| field_maps[owner_index].get(key).copied())
                .collect();
            producers.insert(fact.id, Producer {
                type_id: fact.type_id,
                context: Arc::clone(&fact.context),
                raw_fields,
                inputs: fact.inputs.clone(),
                compute: Arc::clone(&fact.compute),
            });
        }
    }

    let mut presentations = BTreeMap::new();
    for (owner_index, owner) in verified_owners.iter().enumerate() {
        for declaration in &owner.presentations {
            let fact_roots: BTreeSet<_> = declaration.fact_roots.iter().copied().collect();
            let mut fact_closure = BTreeSet::new();
            let mut field_closure = BTreeSet::new();
            let mut pending: Vec<_> = declaration.fact_roots.iter().copied().collect();
            if let Some(field) = owner.declaration.fields.iter().find(|field| field.path == declaration.key.path()) {
                if let Some(declared) = field_maps[owner_index].get(&field.key) {
                    field_closure.insert(*declared);
                }
            }
            for field_key in &declaration.field_roots {
                if let Some(field) = field_maps[owner_index].get(field_key) {
                    field_closure.insert(*field);
                }
            }
            while let Some(id) = pending.pop() {
                if !fact_closure.insert(id) { continue; }
                let Some(producer) = producers.get(&id) else { continue; };
                field_closure.extend(producer.raw_fields.iter().copied());
                pending.extend(producer.inputs.iter().filter_map(|edge| {
                    producers.contains_key(&edge.key).then_some(edge.key)
                }));
            }
            let restart_paths: BTreeSet<_> = field_closure.iter()
                .filter_map(|field| fields_by_path.get(&field.path)
                    .and_then(|declaration| declaration.restart.map(|_| field.path)))
                .collect();
            let metadata = PresentationMetadata {
                key: declaration.key,
                description: declaration.description,
                fact_closure: fact_closure.into_iter().collect(),
                field_closure: field_closure.into_iter().collect(),
                restart_paths: restart_paths.into_iter().collect(),
                syntax: declaration.syntax,
                member_selection: declaration.member_selection,
                member_schema: declaration.member_schema,
                guide: declaration.guide,
                guide_sources: declaration.guide_sources,
            };
            presentations.insert(declaration.key, VerifiedPresentation { owner_index, metadata, fact_roots });
        }
    }

    let mut session_fields = BTreeMap::new();
    for (owner_index, owner) in verified_owners.iter().enumerate() {
        for session in &owner.session_fields {
            let Some(field) = owner
                .declaration
                .fields
                .iter()
                .find(|field| field.key == session.field)
            else {
                continue;
            };
            let Some(key) = encode_session_path(field.path) else { continue; };
            session_fields.insert(
                key,
                VerifiedSessionField {
                    owner_index,
                    path: field.path,
                    final_fact: field.final_value,
                    type_id: session.type_id,
                    encode: Arc::clone(&session.encode),
                    validate: session.validate,
                    selection: session.selection,
                },
            );
        }
    }

    let mut protected_entries: Vec<ProtectedEntry> = fields_by_path
        .values()
        .filter(|field| field.protected_name || field.protected_subtree)
        .map(|field| ProtectedEntry {
            path: ProtectedPath::from_field_path(field.path),
            subtree: field.protected_subtree,
        })
        .collect();
    for presentation in presentations.values() {
        if let Some(selection) = presentation.metadata.member_selection() {
            crate::inventory::static_hidden_entries(
                *selection,
                presentation.metadata.key().path(),
                &mut protected_entries,
            );
        }
    }
    protected_entries.sort();
    protected_entries.dedup();
    let markers: Vec<ProtectedPath> = protected_entries
        .iter()
        .filter(|entry| entry.subtree)
        .map(|entry| entry.path.clone())
        .collect();
    protected_entries.retain(|entry| {
        !markers.iter().any(|marker| {
            entry.path.segments().starts_with(marker.segments())
                && (marker != &entry.path || !entry.subtree)
        })
    });

    for owner in &mut verified_owners {
        owner.facts = Vec::new();
        owner.presentations = Vec::new();
        owner.session_fields = Vec::new();
    }
    Ok(BindingGraph { inner: Arc::new(VerifiedGraph { registry_identity, owners: verified_owners, producers, presentations, fields_by_path, restart_by_path, protected_entries, session_fields }) })
}

fn validate_owners(owners: &[OwnerRecord], issues: &mut BTreeSet<GraphIssue>) {
    let mut owner_ids: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut namespaces: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut validator_ids: BTreeMap<&str, Vec<&str>> = BTreeMap::new();
    let mut field_paths: BTreeMap<FieldPath, Vec<(&str, &str)>> = BTreeMap::new();
    let mut field_keys: BTreeMap<(usize, FieldKey), Vec<&str>> = BTreeMap::new();
    let mut fact_producers: BTreeMap<FactId, Vec<(usize, &RegisteredFact)>> = BTreeMap::new();
    let mut input_types = BTreeMap::<FactId, TypeId>::new();
    let mut conflicting_input_types = BTreeSet::new();
    let mut presentation_names: BTreeMap<&str, Vec<String>> = BTreeMap::new();
    let mut presentation_paths: BTreeMap<FieldPath, Vec<String>> = BTreeMap::new();

    for (owner_index, owner) in owners.iter().enumerate() {
        let declaration = &owner.declaration;
        if declaration.owner.is_empty()
            || !namespace_is_valid(declaration.namespace)
            || declaration.validator_id.is_empty()
            || section_absent_id_is_empty(declaration.section_absent)
            || section_null_id_is_empty(declaration.section_null)
            || partial_section_id_is_empty(declaration.partial_section)
            || unknown_fields_id_is_empty(declaration.unknown_fields)
        {
            issue(issues, BindingGraphErrorKind::InvalidDeclaration, [declaration.owner, declaration.namespace, declaration.validator_id].into_iter().map(str::to_string));
        }
        owner_ids.entry(declaration.owner).or_default().push(declaration.namespace);
        namespaces.entry(declaration.namespace).or_default().push(declaration.owner);
        validator_ids.entry(declaration.validator_id).or_default().push(declaration.owner);

        for field in &declaration.fields {
            let path_id = field.path.display_id();
            if field.key.name().is_empty()
                || !field.path.is_valid()
                || !path_is_in_namespace(field.path, declaration.namespace)
                || field_absent_id_is_empty(field.absent)
                || field_null_id_is_empty(field.null)
                || matches!(field.apply, ApplyTiming::OwnerDefined(id) if id.is_empty())
                || (matches!(field.absent, FieldAbsent::DefaultFact) && field.default_value.is_none())
                || (field.restart.is_some() != matches!(field.apply, ApplyTiming::Restart))
            {
                issue(issues, BindingGraphErrorKind::InvalidDeclaration, [declaration.owner.to_string(), field.key.name().to_string(), path_id.clone()]);
            }
            field_paths.entry(field.path).or_default().push((declaration.owner, field.key.name()));
            field_keys.entry((owner_index, field.key)).or_default().push(declaration.owner);
            if field.final_value.as_str().is_empty() || field.default_value.is_some_and(|id| id.as_str().is_empty()) {
                issue(issues, BindingGraphErrorKind::InvalidDeclaration, [declaration.owner.to_string(), field.key.name().to_string()]);
            }
            if let Some(restart) = field.restart {
                if restart.comparator_id.is_empty() || restart.path != field.path || !restart.path.is_valid()
                    || !path_is_in_namespace(restart.path, declaration.namespace)
                {
                    issue(issues, BindingGraphErrorKind::InvalidDeclaration, [declaration.owner.to_string(), field.key.name().to_string(), restart.path.display_id()]);
                }
            }
        }

        for fact in &owner.facts {
            fact_producers.entry(fact.id).or_default().push((owner_index, fact));
            if fact.id.as_str().is_empty() {
                issue(issues, BindingGraphErrorKind::InvalidDeclaration, [declaration.owner.to_string(), fact.id.as_str().to_string()]);
            }
            let mut seen_fields = BTreeSet::new();
            for field in &fact.raw_fields {
                let declared = declaration.fields.iter().find(|declared| declared.key == *field);
                if !seen_fields.insert(*field) || declared.is_none() {
                    issue(issues, BindingGraphErrorKind::InvalidDeclaration, [declaration.owner.to_string(), fact.id.as_str().to_string(), field.name().to_string()]);
                } else if declared.is_some_and(|declared| {
                    presentation_only_public_descendant(owners, declared)
                }) {
                    issue(issues, BindingGraphErrorKind::InvalidDeclaration, [declaration.owner.to_string(), fact.id.as_str().to_string(), field.name().to_string()]);
                }
            }
            let mut seen_inputs = BTreeSet::new();
            for input in &fact.inputs {
                if input_types.get(&input.key).is_some_and(|known| *known != input.type_id) {
                    conflicting_input_types.insert(input.key);
                } else {
                    input_types.entry(input.key).or_insert(input.type_id);
                }
                if input.key.as_str().is_empty() || !seen_inputs.insert(input.key) {
                    issue(issues, BindingGraphErrorKind::InvalidDeclaration, [declaration.owner.to_string(), fact.id.as_str().to_string(), input.key.as_str().to_string()]);
                }
            }
        }

        for presentation in &owner.presentations {
            let key = presentation.key;
            let key_id = format!("{}@{}", key.name(), key.path().segments().join("."));
            let has_declared_path = declaration.fields.iter().any(|field| field.path == key.path());
            if key.name().is_empty() || !key.path.is_valid()
                || !presentation_description_is_valid(presentation.description)
                || presentation.guide.is_some_and(|guide| !presentation_guide_is_valid(guide))
                || presentation.syntax.is_some_and(|syntax| {
                    !input_syntax_is_valid(syntax)
                        || !syntax_matches_selection(syntax, presentation.member_selection.as_ref())
                        || owners.iter().flat_map(|owner| &owner.declaration.fields).any(|field| {
                            let target = key.path().segments();
                            let path = field.path.segments();
                            field_is_independently_hidden(field)
                                && path.len() > target.len()
                                && path.starts_with(target)
                                && syntax_reaches(syntax, &path[target.len()..])
                        })
                })
                || !path_is_in_namespace(key.path(), declaration.namespace)
                || !has_declared_path
            {
                issue(issues, BindingGraphErrorKind::InvalidDeclaration, [declaration.owner.to_string(), key_id.clone()]);
            }
            presentation_names.entry(key.name()).or_default().push(key_id.clone());
            presentation_paths.entry(key.path()).or_default().push(key_id.clone());
            let mut seen_facts = BTreeSet::new();
            for fact in &presentation.fact_roots {
                if fact.as_str().is_empty() || !seen_facts.insert(*fact) {
                    issue(issues, BindingGraphErrorKind::InvalidDeclaration, [declaration.owner.to_string(), key.name().to_string(), fact.as_str().to_string()]);
                }
            }
            let mut seen_fields = BTreeSet::new();
            for field in &presentation.field_roots {
                let declared = declaration.fields.iter().find(|declared| declared.key == *field);
                if !seen_fields.insert(*field) || declared.is_none() {
                    issue(issues, BindingGraphErrorKind::InvalidDeclaration, [declaration.owner.to_string(), key.name().to_string(), field.name().to_string()]);
                } else if declared.is_some_and(|declared| {
                    presentation_only_public_descendant(owners, declared)
                        && !(key.path() == declared.path && presentation.member_selection.is_some())
                }) {
                    issue(issues, BindingGraphErrorKind::InvalidDeclaration, [declaration.owner.to_string(), key.name().to_string(), field.name().to_string()]);
                }
            }
            if let Some(selection) = presentation.member_selection {
                let target_key = declaration
                    .fields
                    .iter()
                    .find(|field| field.path == key.path())
                    .map(|field| field.key);
                let invalid_roots = !presentation.fact_roots.is_empty()
                    || presentation
                        .field_roots
                        .iter()
                        .any(|field| Some(*field) != target_key);
                if invalid_roots || !member_selection_is_valid(selection) {
                    issue(
                        issues,
                        BindingGraphErrorKind::InvalidDeclaration,
                        [declaration.owner.to_string(), key_id.clone()],
                    );
                }
            }
            if presentation.member_selection.is_some() && presentation.member_schema.is_some() {
                issue(
                    issues,
                    BindingGraphErrorKind::InvalidDeclaration,
                    [declaration.owner.to_string(), key_id.clone()],
                );
            }
            if let Some(schema) = presentation.member_schema {
                if !member_selection_is_valid(schema) || member_selection_contains_hidden(schema) {
                    issue(
                        issues,
                        BindingGraphErrorKind::InvalidDeclaration,
                        [declaration.owner.to_string(), key_id.clone()],
                    );
                }
            }
        }
    }

    for (id, names) in owner_ids {
        if names.len() > 1 { issue(issues, BindingGraphErrorKind::DuplicateOwner, std::iter::once(id.to_string()).chain(names.into_iter().map(str::to_string))); }
    }
    for (namespace, owners) in namespaces {
        if owners.len() > 1 { issue(issues, BindingGraphErrorKind::DuplicateOwner, std::iter::once(namespace.to_string()).chain(owners.into_iter().map(str::to_string))); }
    }
    for (id, owners) in validator_ids {
        if owners.len() > 1 { issue(issues, BindingGraphErrorKind::InvalidDeclaration, std::iter::once(id.to_string()).chain(owners.into_iter().map(str::to_string))); }
    }
    for ((owner_index, key), owners_for_key) in field_keys {
        if owners_for_key.len() > 1 {
            let owner = owners[owner_index].declaration.owner;
            issue(issues, BindingGraphErrorKind::DuplicateField, [owner.to_string(), key.name().to_string()]);
        }
    }
    for (path, claims) in field_paths {
        if claims.len() > 1 {
            issue(issues, BindingGraphErrorKind::DuplicateField, std::iter::once(path.display_id()).chain(claims.into_iter().map(|(owner, key)| format!("{owner}.{key}"))));
        }
    }
    for (id, producers) in &fact_producers {
        if producers.len() > 1 {
            issue(issues, BindingGraphErrorKind::DuplicateProducer, std::iter::once(id.as_str().to_string()).chain(producers.iter().map(|(index, _)| owners[*index].declaration.owner.to_string())));
        }
    }
    for (name, keys) in presentation_names {
        if keys.len() > 1 { issue(issues, BindingGraphErrorKind::DuplicatePresentationKey, std::iter::once(name.to_string()).chain(keys)); }
    }
    for (path, keys) in presentation_paths {
        if keys.len() > 1 { issue(issues, BindingGraphErrorKind::DuplicatePresentationPath, std::iter::once(path.display_id()).chain(keys)); }
    }

    for owner in owners {
        let declaration = &owner.declaration;
        for field in &declaration.fields {
            validate_field_fact(declaration, field, &fact_producers, owners, issues);
        }
    }

    let mut dependencies: BTreeMap<FactId, BTreeSet<FactId>> = fact_producers.keys().map(|id| (*id, BTreeSet::new())).collect();
    for (owner_index, owner) in owners.iter().enumerate() {
        for fact in &owner.facts {
            for input in &fact.inputs {
                match fact_producers.get(&input.key) {
                    None if input.kind == InputKind::Required => issue(
                        issues,
                        BindingGraphErrorKind::MissingRequiredProducer,
                        [owners[owner_index].declaration.owner.to_string(), fact.id.as_str().to_string(), input.key.as_str().to_string()],
                    ),
                    None => {}
                    Some(candidates) => {
                        if candidates.iter().any(|(_, candidate)| candidate.type_id != input.type_id) {
                            issue(issues, BindingGraphErrorKind::TypeMismatch, [fact.id.as_str().to_string(), input.key.as_str().to_string()]);
                        }
                        dependencies.entry(fact.id).or_default().insert(input.key);
                    }
                }
            }
        }
    }
    for key in conflicting_input_types {
        issue(issues, BindingGraphErrorKind::TypeMismatch, [key.as_str().to_string()]);
    }
    validate_restart_closures(owners, &fact_producers, issues);
    validate_session_registrations(owners, &fact_producers, issues);
    for components in cyclic_components(&dependencies) {
        if !components.is_empty() {
            issue(issues, BindingGraphErrorKind::DependencyCycle, components.into_iter().map(|id| id.as_str().to_string()));
        }
    }

    for owner in owners {
        for presentation in &owner.presentations {
            for fact in &presentation.fact_roots {
                if !fact_producers.contains_key(fact) {
                    issue(issues, BindingGraphErrorKind::MissingRequiredProducer, [owner.declaration.owner.to_string(), presentation.key.name().to_string(), fact.as_str().to_string()]);
                }
            }
        }
    }
    validate_presentation_authority(owners, &fact_producers, issues);
}
fn validate_presentation_authority(
    owners: &[OwnerRecord],
    fact_producers: &BTreeMap<FactId, Vec<(usize, &RegisteredFact)>>,
    issues: &mut BTreeSet<GraphIssue>,
) {
    for (owner_index, owner) in owners.iter().enumerate() {
        for presentation in &owner.presentations {
            let key = presentation.key;
            let mut field_closure = BTreeSet::new();
            for field in owner.declaration.fields.iter().filter(|field| field.path == key.path()) {
                field_closure.insert((owner_index, field.key));
            }
            for field_key in &presentation.field_roots {
                if owner.declaration.fields.iter().any(|field| field.key == *field_key) {
                    field_closure.insert((owner_index, *field_key));
                }
            }

            let mut pending = presentation.fact_roots.clone();
            for fact in &presentation.fact_roots {
                if fact_producers.get(fact).is_some_and(|producers| {
                    producers.iter().any(|(producer_owner, _)| *producer_owner != owner_index)
                }) {
                    issue(
                        issues,
                        BindingGraphErrorKind::InvalidDeclaration,
                        [owner.declaration.owner.to_string(), key.name().to_string(), fact.as_str().to_string()],
                    );
                }
            }
            let mut visited = BTreeSet::new();
            while let Some(fact) = pending.pop() {
                if !visited.insert(fact) { continue; }
                let Some(producers) = fact_producers.get(&fact) else { continue; };
                for (producer_owner, producer) in producers {
                    field_closure.extend(producer.raw_fields.iter().map(|field| (*producer_owner, *field)));
                    pending.extend(producer.inputs.iter().map(|edge| edge.key));
                }
            }
            let target_path = key.path();
            let target_segments = target_path.segments();
            let target_field = owner
                .declaration
                .fields
                .iter()
                .find(|field| field.path == target_path);
            let target_is_protected = field_path_is_independently_protected(owners, target_path);
            let check_item_protection = presentation.member_selection.is_none();
            for (field_owner, field_key) in field_closure {
                if let Some(field) = owners[field_owner].declaration.fields.iter()
                    .find(|field| field.key == field_key)
                {
                    if field.disclosure == DisclosurePolicy::Withhold {
                        issue(
                            issues,
                            BindingGraphErrorKind::InvalidDeclaration,
                            [owner.declaration.owner.to_string(), key.name().to_string(), field.path.display_id()],
                        );
                    }
                    if check_item_protection
                        && !(field_owner == owner_index
                            && field.path == target_path
                            && target_is_protected)
                    {
                        if let Some(overlap) =
                            field_path_overlaps_independently_protected(owners, field.path)
                        {
                            issue(
                                issues,
                                BindingGraphErrorKind::InvalidDeclaration,
                                [
                                    owner.declaration.owner.to_string(),
                                    key.name().to_string(),
                                    field.path.display_id(),
                                    overlap.display_id(),
                                ],
                            );
                        }
                    }
                }
            }
            let member_only_target = target_field.is_some_and(|target| {
                member_only_presentation_target(presentation, target)
            });
            for (candidate_index, candidate_owner) in owners.iter().enumerate() {
                for field in &candidate_owner.declaration.fields {
                    let field_segments = field.path.segments();
                    if field.disclosure == DisclosurePolicy::Withhold
                        && field_segments.len() < target_segments.len()
                        && target_segments.starts_with(field_segments)
                    {
                        let allowed =
                            candidate_index == owner_index && member_only_target;
                        if !allowed {
                            issue(
                                issues,
                                BindingGraphErrorKind::InvalidDeclaration,
                                [
                                    owner.declaration.owner.to_string(),
                                    key.name().to_string(),
                                    field.path.display_id(),
                                ],
                            );
                        }
                    }
                    if field.path == key.path() {
                        continue;
                    }
                    if let Some(selection) = presentation.member_selection {
                        if field_segments.len() < target_segments.len()
                            && target_segments.starts_with(field_segments)
                        {
                            if candidate_index != owner_index
                                || (field_is_independently_hidden(field)
                                    && field.disclosure != DisclosurePolicy::Withhold)
                            {
                                issue(
                                    issues,
                                    BindingGraphErrorKind::InvalidDeclaration,
                                    [
                                        owner.declaration.owner.to_string(),
                                        key.name().to_string(),
                                        field.path.display_id(),
                                    ],
                                );
                            }
                        } else if field_segments.len() > target_segments.len()
                            && field_segments.starts_with(target_segments)
                        {
                            let relative = &field_segments[target_segments.len()..];
                            let reaches = member_selection_reaches(selection, relative);
                            let hidden_collision = member_selection_hidden_reaches(selection, relative);
                            let omitted_public = candidate_index == owner_index
                                && !field_is_independently_hidden(field)
                                && !reaches;
                            if (reaches
                                && (candidate_index != owner_index
                                    || field_is_independently_hidden(field)
                                    || hidden_collision))
                                || omitted_public
                            {
                                issue(
                                    issues,
                                    BindingGraphErrorKind::InvalidDeclaration,
                                    [
                                        owner.declaration.owner.to_string(),
                                        key.name().to_string(),
                                        field.path.display_id(),
                                    ],
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}

fn validate_restart_closures(
    owners: &[OwnerRecord],
    fact_producers: &BTreeMap<FactId, Vec<(usize, &RegisteredFact)>>,
    issues: &mut BTreeSet<GraphIssue>,
) {
    for owner in owners {
        for restart_field in owner.declaration.fields.iter().filter(|field| field.restart.is_some()) {
            let mut pending = vec![restart_field.final_value];
            pending.extend(restart_field.default_value);
            let mut visited = BTreeSet::new();
            while let Some(id) = pending.pop() {
                if !visited.insert(id) { continue; }
                let Some(producers) = fact_producers.get(&id) else { continue; };
                for (producer_owner, producer) in producers {
                    for raw_field in &producer.raw_fields {
                        if let Some(dependency) = owners[*producer_owner].declaration.fields.iter()
                            .find(|field| field.key == *raw_field)
                        {
                            if dependency.restart.is_none() {
                                issue(
                                    issues,
                                    BindingGraphErrorKind::InvalidDeclaration,
                                    [owner.declaration.owner.to_string(), restart_field.path.display_id(), dependency.path.display_id()],
                                );
                            }
                        }
                    }
                    pending.extend(producer.inputs.iter()
                        .filter_map(|edge| fact_producers.contains_key(&edge.key).then_some(edge.key)));
                }
            }
        }
    }
}

fn validate_session_registrations(
    owners: &[OwnerRecord],
    fact_producers: &BTreeMap<FactId, Vec<(usize, &RegisteredFact)>>,
    issues: &mut BTreeSet<GraphIssue>,
) {
    for (owner_index, owner) in owners.iter().enumerate() {
        let declaration = &owner.declaration;
        let mut registered = BTreeSet::new();
        let mut session_field_registered = BTreeSet::new();
        for session in &owner.session_fields {
            let Some(field) = declaration
                .fields
                .iter()
                .find(|field| field.key == session.field)
            else {
                issue(
                    issues,
                    BindingGraphErrorKind::InvalidDeclaration,
                    [
                        declaration.owner.to_string(),
                        session.field.name().to_string(),
                    ],
                );
                continue;
            };
            if !registered.insert(session.field) {
                issue(
                    issues,
                    BindingGraphErrorKind::InvalidDeclaration,
                    [
                        declaration.owner.to_string(),
                        field.key.name().to_string(),
                        field.path.display_id(),
                    ],
                );
            }
            if !session.selection {
                session_field_registered.insert(session.field);
            }
            let timing_valid = if session.selection {
                !matches!(field.apply, ApplyTiming::NewSession)
            } else {
                matches!(field.apply, ApplyTiming::NewSession) && field.restart.is_none()
            };
            if !timing_valid || !session_field_is_safe(field) {
                issue(
                    issues,
                    BindingGraphErrorKind::InvalidDeclaration,
                    [
                        declaration.owner.to_string(),
                        field.key.name().to_string(),
                        field.path.display_id(),
                    ],
                );
            }
            if let Some(producers) = fact_producers.get(&field.final_value) {
                if producers
                    .iter()
                    .any(|(_, producer)| producer.type_id != session.type_id)
                {
                    issue(
                        issues,
                        BindingGraphErrorKind::TypeMismatch,
                        [
                            declaration.owner.to_string(),
                            field.key.name().to_string(),
                            field.final_value.as_str().to_string(),
                        ],
                    );
                }
            }
            validate_session_dependency_closure(
                owners,
                fact_producers,
                owner_index,
                field,
                issues,
            );
        }
        for field in &declaration.fields {
            if matches!(field.apply, ApplyTiming::NewSession)
                && !session_field_registered.contains(&field.key)
            {
                issue(
                    issues,
                    BindingGraphErrorKind::InvalidDeclaration,
                    [
                        declaration.owner.to_string(),
                        field.key.name().to_string(),
                        field.path.display_id(),
                    ],
                );
            }
        }
    }
}

fn session_field_is_safe(field: &FieldDeclaration) -> bool {
    field.persistence_sensitivity == PersistenceSensitivity::Ordinary
}

fn validate_session_dependency_closure(
    owners: &[OwnerRecord],
    fact_producers: &BTreeMap<FactId, Vec<(usize, &RegisteredFact)>>,
    owner_index: usize,
    field: &FieldDeclaration,
    issues: &mut BTreeSet<GraphIssue>,
) {
    let owner = &owners[owner_index];
    let mut pending = vec![field.final_value];
    pending.extend(field.default_value);
    let mut visited = BTreeSet::new();
    while let Some(id) = pending.pop() {
        if !visited.insert(id) {
            continue;
        }
        let Some(producers) = fact_producers.get(&id) else { continue; };
        for (producer_owner, producer) in producers {
            for raw_field in &producer.raw_fields {
                if let Some(dependency) = owners[*producer_owner]
                    .declaration
                    .fields
                    .iter()
                    .find(|candidate| candidate.key == *raw_field)
                {
                    if !session_field_is_safe(dependency) {
                        issue(
                            issues,
                            BindingGraphErrorKind::InvalidDeclaration,
                            [
                                owner.declaration.owner.to_string(),
                                field.key.name().to_string(),
                                field.path.display_id(),
                                dependency.path.display_id(),
                            ],
                        );
                    }
                }
            }
            pending.extend(
                producer
                    .inputs
                    .iter()
                    .filter_map(|edge| fact_producers.contains_key(&edge.key).then_some(edge.key)),
            );
        }
    }
}

fn cyclic_components(graph: &BTreeMap<FactId, BTreeSet<FactId>>) -> Vec<Vec<FactId>> {
    let mut visited = BTreeSet::new();
    let mut order = Vec::with_capacity(graph.len());
    for &start in graph.keys() {
        if visited.contains(&start) { continue; }
        let mut stack = vec![(start, false)];
        while let Some((node, expanded)) = stack.pop() {
            if expanded { order.push(node); continue; }
            if !visited.insert(node) { continue; }
            stack.push((node, true));
            if let Some(dependencies) = graph.get(&node) {
                for dependency in dependencies.iter().rev() {
                    if !visited.contains(dependency) { stack.push((*dependency, false)); }
                }
            }
        }
    }
    let mut reverse: BTreeMap<FactId, BTreeSet<FactId>> = graph.keys().map(|id| (*id, BTreeSet::new())).collect();
    for (node, dependencies) in graph {
        for dependency in dependencies { reverse.entry(*dependency).or_default().insert(*node); }
    }
    visited.clear();
    let mut cycles = Vec::new();
    for start in order.into_iter().rev() {
        if !visited.insert(start) { continue; }
        let mut component = Vec::new();
        let mut stack = vec![start];
        while let Some(node) = stack.pop() {
            component.push(node);
            if let Some(neighbors) = reverse.get(&node) {
                for next in neighbors.iter().rev() {
                    if visited.insert(*next) { stack.push(*next); }
                }
            }
        }
        if component.len() > 1 || graph.get(&start).is_some_and(|edges| edges.contains(&start)) {
            component.sort();
            cycles.push(component);
        }
    }
    cycles.sort();
    cycles
}


fn validate_field_fact(
    owner: &OwnerDeclaration,
    field: &FieldDeclaration,
    fact_producers: &BTreeMap<FactId, Vec<(usize, &RegisteredFact)>>,
    owners: &[OwnerRecord],
    issues: &mut BTreeSet<GraphIssue>,
) {
    let final_type = fact_producers.get(&field.final_value)
        .and_then(|producers| producers.first().map(|(_, producer)| producer.type_id));
    let references = std::iter::once(field.final_value).chain(field.default_value);
    for id in references {
        match fact_producers.get(&id) {
            None => issue(issues, BindingGraphErrorKind::MissingRequiredProducer, [owner.owner.to_string(), field.key.name().to_string(), id.as_str().to_string()]),
            Some(producers) => {
                for (producer_owner, producer) in producers {
                    if owners[*producer_owner].declaration.owner != owner.owner {
                        issue(issues, BindingGraphErrorKind::InvalidDeclaration, [owner.owner.to_string(), field.key.name().to_string(), id.as_str().to_string()]);
                    }
                    if final_type.is_some_and(|expected| producer.type_id != expected) {
                        issue(issues, BindingGraphErrorKind::TypeMismatch, [owner.owner.to_string(), field.key.name().to_string(), id.as_str().to_string()]);
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    static CYCLE_RUNS: AtomicUsize = AtomicUsize::new(0);
    static MEMO_RUNS: AtomicUsize = AtomicUsize::new(0);
    static EDGE_RUNS: AtomicUsize = AtomicUsize::new(0);
    static AUTHORITY_RUNS: AtomicUsize = AtomicUsize::new(0);
    static OPTIONAL_RUNS: AtomicUsize = AtomicUsize::new(0);
    const DUPLICATE: FactKey<usize> = FactKey::new("test.duplicate");
    const CYCLE_A: FactKey<usize> = FactKey::new("test.cycle_a");
    const CYCLE_B: FactKey<usize> = FactKey::new("test.cycle_b");
    const VALUE: FactKey<usize> = FactKey::new("test.value");
    const MISSING: FactKey<usize> = FactKey::new("test.missing");
    const TYPE_SOURCE_STRING: FactKey<String> = FactKey::new("test.type_source");
    const TYPE_SOURCE_NUMBER: FactKey<usize> = FactKey::new("test.type_source");
    const TYPE_CONSUMER: FactKey<usize> = FactKey::new("test.type_consumer");
    const VALUE_FIELD: FieldKey = FieldKey::new("value");
    const VALUE_PATH: FieldPath = FieldPath::new(&["test", "value"]);
    const PROTECTED_RAW_FIELD: FieldKey = FieldKey::new("secret");

    fn owner(name: &'static str, namespace: &'static str, fields: Vec<FieldDeclaration>) -> OwnerDeclaration {
        OwnerDeclaration::new(
            name,
            namespace,
            match name { "first" => "validate.first", "second" => "validate.second", _ => "validate.test" },
            SectionAbsent::Reject,
            SectionNull::Reject,
            PartialSection::RequireComplete,
            UnknownFields::Reject,
            fields,
        )
    }
    fn declared_field(
        key: FieldKey,
        path: FieldPath,
        fact: FactId,
        disclosure: DisclosurePolicy,
    ) -> FieldDeclaration {
        FieldDeclaration::new(
            key,
            path,
            fact,
            None,
            FieldAbsent::Required,
            FieldNull::Reject,
            ApplyTiming::Immediate,
            None,
            disclosure,
            PersistenceSensitivity::Ordinary,
        )
    }

    #[test]
    fn sourced_field_scope_defaults_and_exact_query() {
        let global = declared_field(
            FieldKey::new("global_value"),
            FieldPath::new(&["test", "global_value"]),
            FactId::new("test.global_value"),
            DisclosurePolicy::OwnerSafeProjection,
        );
        assert_eq!(global.scope(), FieldScope::Global);
        assert_eq!(FieldScope::default(), FieldScope::Global);

        let workspace = declared_field(
            FieldKey::new("workspace_value"),
            FieldPath::new(&["test", "workspace", "value"]),
            FactId::new("test.workspace_value"),
            DisclosurePolicy::OwnerSafeProjection,
        )
        .with_scope(FieldScope::Workspace);
        assert_eq!(workspace.scope(), FieldScope::Workspace);
        assert_eq!(workspace.clone().with_scope(FieldScope::Global).scope(), FieldScope::Global);

        let registry = BindingRegistry::new();
        registry.register_owner(owner("first", "test", vec![global, workspace]));
        assert_eq!(
            registry.field_scope(&ConfigPath::new(["test", "global_value"]).unwrap()),
            Some(FieldScope::Global)
        );
        assert_eq!(
            registry.field_scope(&ConfigPath::new(["test", "workspace", "value"]).unwrap()),
            Some(FieldScope::Workspace)
        );
        for segments in [
            &["test"][..],
            &["test", "workspace"][..],
            &["test", "workspace", "value", "child"][..],
            &["test", "unregistered"][..],
        ] {
            assert_eq!(registry.field_scope(&ConfigPath::new(segments.iter().copied()).unwrap()), None);
        }
    }

    #[test]
    fn project_field_scope_verified_graph_exact_and_enclosing() {
        const GLOBAL_FACT: FactKey<usize> = FactKey::new("test.global_value");
        const WORKSPACE_FACT: FactKey<usize> = FactKey::new("test.workspace_value");
        let global = declared_field(
            FieldKey::new("global_value"),
            FieldPath::new(&["test", "global_value"]),
            GLOBAL_FACT.id(),
            DisclosurePolicy::OwnerSafeProjection,
        );
        let workspace = declared_field(
            FieldKey::new("workspace_value"),
            FieldPath::new(&["test", "workspace", "value"]),
            WORKSPACE_FACT.id(),
            DisclosurePolicy::OwnerSafeProjection,
        )
        .with_scope(FieldScope::Workspace);
        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner("first", "test", vec![global, workspace]));
        registration
            .register_fact(FactDeclaration::new(
                GLOBAL_FACT,
                ConfigResolutionContext::new(None),
                [],
                [],
                never_compute,
            ))
            .unwrap();
        registration
            .register_fact(FactDeclaration::new(
                WORKSPACE_FACT,
                ConfigResolutionContext::new(None),
                [],
                [],
                never_compute,
            ))
            .unwrap();
        let graph = registry.verify().expect("verified graph");

        let workspace_exact = ConfigPath::new(["test", "workspace", "value"]).unwrap();
        let workspace_child = ConfigPath::new(["test", "workspace", "value", "child"]).unwrap();
        let workspace_ancestor = ConfigPath::new(["test", "workspace"]).unwrap();
        assert_eq!(graph.field_scope(&workspace_exact), Some(FieldScope::Workspace));
        assert_eq!(graph.field_scope(&workspace_child), None);
        assert_eq!(graph.field_scope(&workspace_ancestor), None);
        assert_eq!(graph.enclosing_field_scope(&workspace_exact), Some(FieldScope::Workspace));
        assert_eq!(graph.enclosing_field_scope(&workspace_child), Some(FieldScope::Workspace));
        assert_eq!(graph.enclosing_field_scope(&workspace_ancestor), None);

        let global_exact = ConfigPath::new(["test", "global_value"]).unwrap();
        let global_child = ConfigPath::new(["test", "global_value", "child"]).unwrap();
        assert_eq!(graph.field_scope(&global_exact), Some(FieldScope::Global));
        assert_eq!(graph.field_scope(&global_child), None);
        assert_eq!(graph.enclosing_field_scope(&global_child), Some(FieldScope::Global));
        assert_eq!(
            graph.enclosing_field_scope(&ConfigPath::new(["test", "unregistered"]).unwrap()),
            None
        );
        assert_eq!(
            graph.field_scope(&ConfigPath::new(["unrelated"]).unwrap()),
            None
        );
    }

    fn never_compute(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<usize> {
        CYCLE_RUNS.fetch_add(1, Ordering::SeqCst);
        Ok(1)
    }

    fn counted_compute(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<usize> {
        Ok(MEMO_RUNS.fetch_add(1, Ordering::SeqCst) + 1)
    }
    fn never_edge_compute(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<usize> {
        EDGE_RUNS.fetch_add(1, Ordering::SeqCst);
        Ok(1)
    }

    fn never_string_compute(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<String> {
        EDGE_RUNS.fetch_add(1, Ordering::SeqCst);
        Ok(String::new())
    }
    fn pure_compute(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<usize> {
        Ok(1)
    }

    fn protected_raw_compute(
        candidate: &Candidate<'_>,
        _: &DeclaredInputs<'_>,
    ) -> CoreResult<usize> {
        candidate.with_raw_field(&PROTECTED_RAW_FIELD, |_, _| Ok(7))
    }

    fn authority_compute(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<usize> {
        AUTHORITY_RUNS.fetch_add(1, Ordering::SeqCst);
        Ok(1)
    }

    fn optional_number_compute(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<usize> {
        OPTIONAL_RUNS.fetch_add(1, Ordering::SeqCst);
        Ok(1)
    }

    fn optional_string_compute(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<String> {
        OPTIONAL_RUNS.fetch_add(1, Ordering::SeqCst);
        Ok(String::new())
    }

    const SESSION_FIELD: FieldKey = FieldKey::new("value");
    const SESSION_PATH: FieldPath = FieldPath::new(&["session", "value"]);
    const SESSION_DEFAULT: FactKey<String> = FactKey::new("test.session.value.default");
    const SESSION_FINAL: FactKey<String> = FactKey::new("test.session.value.final");
    const SESSION_SECRET_FIELD: FieldKey = FieldKey::new("secret");
    const SESSION_SECRET_PATH: FieldPath = FieldPath::new(&["session", "secret"]);
    const SESSION_SECRET_FACT: FactKey<String> = FactKey::new("test.session.secret.final");
    const SESSION_NUMBER_FINAL: FactKey<usize> = FactKey::new("test.session.number.final");
    const SELECTION_FIELD: FieldKey = FieldKey::new("roles");
    const SELECTION_PATH: FieldPath = FieldPath::new(&["session", "roles"]);
    const SELECTION_FINAL: FactKey<String> = FactKey::new("test.session.roles.final");
    const OTHER_SELECTION_FIELD: FieldKey = FieldKey::new("other");
    const OTHER_SELECTION_PATH: FieldPath = FieldPath::new(&["session", "other"]);
    const OTHER_SELECTION_FINAL: FactKey<String> = FactKey::new("test.session.other.final");

    fn session_field_decl(
        key: FieldKey,
        path: FieldPath,
        final_fact: FactId,
        default_fact: Option<FactId>,
        apply: ApplyTiming,
        disclosure: DisclosurePolicy,
        sensitivity: PersistenceSensitivity,
    ) -> FieldDeclaration {
        FieldDeclaration::new(
            key,
            path,
            final_fact,
            default_fact,
            if default_fact.is_some() {
                FieldAbsent::DefaultFact
            } else {
                FieldAbsent::Required
            },
            FieldNull::Reject,
            apply,
            None,
            disclosure,
            sensitivity,
        )
    }

    fn encode_session_string(value: &String) -> CoreResult<ConfigValue> {
        Ok(ConfigValue::String(value.clone()))
    }

    fn validate_session_string(value: &ConfigValue) -> CoreResult<()> {
        if value.is_string() {
            Ok(())
        } else {
            Err(CoreError::Config("session value must be a string".to_string()))
        }
    }

    fn encode_session_string_leaky(_: &String) -> CoreResult<ConfigValue> {
        Err(CoreError::Config("encoder-secret-canary".to_string()))
    }

    fn validate_session_string_leaky(_: &ConfigValue) -> CoreResult<()> {
        Err(CoreError::Config("validator-secret-canary".to_string()))
    }

    fn encode_session_selection(value: &String, selection: Option<&str>) -> CoreResult<ConfigValue> {
        Ok(match selection {
            Some(name) => ConfigValue::String(format!("{value}:{name}")),
            None => ConfigValue::Null,
        })
    }

    fn encode_session_selection_rejecting(
        value: &String,
        selection: Option<&str>,
    ) -> CoreResult<ConfigValue> {
        if selection == Some("invalid") {
            return Err(CoreError::Config(
                "selection-encoder-secret-canary".to_string(),
            ));
        }
        encode_session_selection(value, selection)
    }

    fn encode_session_selection_leaky(
        _: &String,
        _: Option<&str>,
    ) -> CoreResult<ConfigValue> {
        Err(CoreError::Config(
            "selection-encoder-secret-canary".to_string(),
        ))
    }

    fn validate_session_selection(value: &ConfigValue) -> CoreResult<()> {
        if value.is_string() || matches!(value, ConfigValue::Null) {
            Ok(())
        } else {
            Err(CoreError::Config(
                "session selection must be a string or null".to_string(),
            ))
        }
    }

    fn live_selection_field(
        key: FieldKey,
        path: FieldPath,
        final_fact: FactId,
    ) -> FieldDeclaration {
        FieldDeclaration::new(
            key,
            path,
            final_fact,
            None,
            FieldAbsent::Required,
            FieldNull::Reject,
            ApplyTiming::NextTurn,
            None,
            DisclosurePolicy::OwnerSafeProjection,
            PersistenceSensitivity::Ordinary,
        )
    }

    fn session_roles_compute(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<String> {
        Ok("roles".to_string())
    }

    fn session_other_compute(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<String> {
        Ok("other".to_string())
    }

    fn session_default_string_compute(
        _: &Candidate<'_>,
        _: &DeclaredInputs<'_>,
    ) -> CoreResult<String> {
        Ok("default".to_string())
    }

    fn raw_string_at(document: &ConfigDocument, path: &FieldPath) -> Option<String> {
        let mut segments = path.segments().iter();
        let mut value = document.get(*segments.next()?)?;
        for segment in segments {
            value = value.as_object()?.get(*segment)?;
        }
        value.as_str().map(str::to_string)
    }

    fn session_final_string_compute(
        candidate: &Candidate<'_>,
        inputs: &DeclaredInputs<'_>,
    ) -> CoreResult<String> {
        candidate.with_raw_field(&SESSION_FIELD, |document, path| match raw_string_at(document, path) {
            Some(value) => Ok(value),
            None => Ok(inputs.get(&SESSION_DEFAULT)?.as_ref().clone()),
        })
    }

    fn session_secret_string_compute(
        candidate: &Candidate<'_>,
        _: &DeclaredInputs<'_>,
    ) -> CoreResult<String> {
        candidate.with_raw_field(&SESSION_SECRET_FIELD, |document, path| {
            Ok(raw_string_at(document, path).unwrap_or_else(|| "safe".to_string()))
        })
    }

    fn session_input_string_compute(
        _: &Candidate<'_>,
        inputs: &DeclaredInputs<'_>,
    ) -> CoreResult<String> {
        Ok(inputs.get(&SESSION_SECRET_FACT)?.as_ref().clone())
    }

    fn session_left_compute(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<String> {
        Ok("left".to_string())
    }

    fn session_right_compute(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<String> {
        Ok("right".to_string())
    }

    fn session_percent_compute(_: &Candidate<'_>, _: &DeclaredInputs<'_>) -> CoreResult<String> {
        Ok("percent".to_string())
    }

    fn default_session_graph() -> BindingGraph {
        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner(
            "session",
            "session",
            vec![session_field_decl(
                SESSION_FIELD,
                SESSION_PATH,
                SESSION_FINAL.id(),
                Some(SESSION_DEFAULT.id()),
                ApplyTiming::NewSession,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            )],
        ));
        registration
            .register_fact(FactDeclaration::new(
                SESSION_DEFAULT,
                ConfigResolutionContext::new(None),
                [],
                [],
                session_default_string_compute,
            ))
            .unwrap();
        registration
            .register_fact(FactDeclaration::new(
                SESSION_FINAL,
                ConfigResolutionContext::new(None),
                [SESSION_FIELD],
                [InputDeclaration::required(SESSION_DEFAULT)],
                session_final_string_compute,
            ))
            .unwrap();
        registration
            .register_session_field(SESSION_FIELD, encode_session_string, validate_session_string)
            .unwrap();
        registry.verify().unwrap()
    }

    fn selection_session_graph_with(
        encode: SessionSelectionEncoder<String>,
    ) -> BindingGraph {
        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner(
            "session",
            "session",
            vec![
                session_field_decl(
                    SESSION_FIELD,
                    SESSION_PATH,
                    SESSION_FINAL.id(),
                    Some(SESSION_DEFAULT.id()),
                    ApplyTiming::NewSession,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                ),
                live_selection_field(SELECTION_FIELD, SELECTION_PATH, SELECTION_FINAL.id()),
                live_selection_field(
                    OTHER_SELECTION_FIELD,
                    OTHER_SELECTION_PATH,
                    OTHER_SELECTION_FINAL.id(),
                ),
            ],
        ));
        registration
            .register_fact(FactDeclaration::new(
                SESSION_DEFAULT,
                ConfigResolutionContext::new(None),
                [],
                [],
                session_default_string_compute,
            ))
            .unwrap();
        registration
            .register_fact(FactDeclaration::new(
                SESSION_FINAL,
                ConfigResolutionContext::new(None),
                [SESSION_FIELD],
                [InputDeclaration::required(SESSION_DEFAULT)],
                session_final_string_compute,
            ))
            .unwrap();
        registration
            .register_fact(FactDeclaration::new(
                SELECTION_FINAL,
                ConfigResolutionContext::new(None),
                [],
                [],
                session_roles_compute,
            ))
            .unwrap();
        registration
            .register_fact(FactDeclaration::new(
                OTHER_SELECTION_FINAL,
                ConfigResolutionContext::new(None),
                [],
                [],
                session_other_compute,
            ))
            .unwrap();
        registration
            .register_session_field(SESSION_FIELD, encode_session_string, validate_session_string)
            .unwrap();
        registration
            .register_session_selection(SELECTION_FIELD, encode, validate_session_selection)
            .unwrap();
        registration
            .register_session_selection(
                OTHER_SELECTION_FIELD,
                encode_session_selection,
                validate_session_selection,
            )
            .unwrap();
        registry.verify().unwrap()
    }

    fn selection_session_graph() -> BindingGraph {
        selection_session_graph_with(encode_session_selection)
    }

    fn duplicate_graph(reverse: bool) -> BindingGraphError {
        let registry = BindingRegistry::new();
        let first = owner("first", "first", Vec::new());
        let second = owner("second", "second", Vec::new());
        let (first_owner, second_owner) = if reverse {
            (registry.register_owner(second), registry.register_owner(first))
        } else {
            (registry.register_owner(first), registry.register_owner(second))
        };
        let context = || ConfigResolutionContext::new(None);
        first_owner.register_fact(FactDeclaration::new(DUPLICATE, context(), [], [], never_compute)).unwrap();
        second_owner.register_fact(FactDeclaration::new(DUPLICATE, context(), [], [], never_compute)).unwrap();
        registry.verify().err().unwrap()
    }

    #[test]
    fn disconnected_duplicate_producers_are_order_independent_and_never_run() {
        CYCLE_RUNS.store(0, Ordering::SeqCst);
        let forward = duplicate_graph(false);
        let reverse = duplicate_graph(true);
        assert_eq!(forward, reverse);
        assert_eq!(forward.kind(), BindingGraphErrorKind::DuplicateProducer);
        assert_eq!(CYCLE_RUNS.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn disconnected_cycles_fail_verification_before_any_compute() {
        CYCLE_RUNS.store(0, Ordering::SeqCst);
        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner("cycle", "cycle", Vec::new()));
        let context = || ConfigResolutionContext::new(None);
        registration.register_fact(FactDeclaration::new(
            CYCLE_A, context(), [], [InputDeclaration::required(CYCLE_B)], never_compute,
        )).unwrap();
        registration.register_fact(FactDeclaration::new(
            CYCLE_B, context(), [], [InputDeclaration::required(CYCLE_A)], never_compute,
        )).unwrap();
        let error = registry.verify().err().unwrap();
        assert_eq!(error.kind(), BindingGraphErrorKind::DependencyCycle);
        assert_eq!(error.ids(), &["test.cycle_a".to_string(), "test.cycle_b".to_string()]);
        let diagnostic = error.diagnostic("test");
        assert_eq!(diagnostic.owner(), "test");
        assert_eq!(diagnostic.field(), "binding_graph");
        assert_eq!(diagnostic.code(), "dependency_cycle");
        assert_eq!(
            diagnostic.stable_ids(),
            &["test.cycle_a".to_string(), "test.cycle_b".to_string()]
        );
        assert_eq!(
            diagnostic.to_string(),
            "test.binding_graph: remove the cycle so fact dependencies form a DAG (ids: test.cycle_a, test.cycle_b)"
        );
        assert_eq!(CYCLE_RUNS.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn missing_and_mistyped_edges_fail_before_any_compute() {
        EDGE_RUNS.store(0, Ordering::SeqCst);
        let missing_registry = BindingRegistry::new();
        let missing_owner = missing_registry.register_owner(owner("missing", "missing", Vec::new()));
        missing_owner.register_fact(FactDeclaration::new(
            CYCLE_A,
            ConfigResolutionContext::new(None),
            [],
            [InputDeclaration::required(MISSING)],
            never_edge_compute,
        )).unwrap();
        let missing = missing_registry.verify().err().unwrap();
        assert_eq!(missing.kind(), BindingGraphErrorKind::MissingRequiredProducer);

        let mismatch_registry = BindingRegistry::new();
        let mismatch_owner = mismatch_registry.register_owner(owner("mismatch", "mismatch", Vec::new()));
        mismatch_owner.register_fact(FactDeclaration::new(
            TYPE_SOURCE_STRING,
            ConfigResolutionContext::new(None),
            [],
            [],
            never_string_compute,
        )).unwrap();
        mismatch_owner.register_fact(FactDeclaration::new(
            TYPE_CONSUMER,
            ConfigResolutionContext::new(None),
            [],
            [InputDeclaration::required(TYPE_SOURCE_NUMBER)],
            never_edge_compute,
        )).unwrap();
        let mismatch = mismatch_registry.verify().err().unwrap();
        assert_eq!(mismatch.kind(), BindingGraphErrorKind::TypeMismatch);
        assert_eq!(EDGE_RUNS.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn desired_effective_and_pinned_evaluations_have_separate_memos() {
        MEMO_RUNS.store(0, Ordering::SeqCst);
        let field = FieldDeclaration::new(
            VALUE_FIELD,
            VALUE_PATH,
            VALUE.id(),
            None,
            FieldAbsent::Required,
            FieldNull::Reject,
            ApplyTiming::Immediate,
            None,
            DisclosurePolicy::Withhold,
            PersistenceSensitivity::Ordinary,
        );
        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner("value", "test", vec![field]));
        registration.register_fact(FactDeclaration::new(
            VALUE,
            ConfigResolutionContext::new(None),
            [],
            [],
            counted_compute,
        )).unwrap();
        let graph = registry.verify().unwrap();
        let pinned_snapshot = rcode_core::ConfigStore::new(ConfigDocument::new()).current();
        let desired_snapshot = rcode_core::ConfigStore::new(ConfigDocument::new()).current();
        let effective_snapshot = rcode_core::ConfigStore::new(ConfigDocument::new()).current();
        assert_eq!(pinned_snapshot.version(), desired_snapshot.version());
        assert_eq!(desired_snapshot.version(), effective_snapshot.version());
        assert!(!Arc::ptr_eq(&pinned_snapshot, &desired_snapshot));
        assert!(!Arc::ptr_eq(&desired_snapshot, &effective_snapshot));

        for snapshot in [Arc::clone(&pinned_snapshot), desired_snapshot, effective_snapshot] {
            let evaluation = registration.evaluation(&graph, snapshot).unwrap();
            let first = evaluation.get(&VALUE).unwrap();
            let repeated = evaluation.get(&VALUE).unwrap();
            assert!(Arc::ptr_eq(&first, &repeated));
        }
        assert_eq!(MEMO_RUNS.load(Ordering::SeqCst), 3);
        assert_eq!(pinned_snapshot.version(), 1);
    }
    #[test]
    fn presentation_queries_are_exact_and_sensitivity_is_disclosure_independent() {
        const FRONTEND_FIELD: FieldKey = FieldKey::new("frontend.enabled");
        const FRONTEND_PATH: FieldPath = FieldPath::new(&["frontend", "enabled"]);
        const FRONTEND_FACT: FactKey<usize> = FactKey::new("test.frontend.enabled");
        const CLI_FIELD: FieldKey = FieldKey::new("cli.enabled");
        const CLI_PATH: FieldPath = FieldPath::new(&["frontend", "cli", "enabled"]);
        const CLI_FACT: FactKey<usize> = FactKey::new("test.frontend.cli.enabled");
        const PRIVATE_FIELD: FieldKey = FieldKey::new("cli.secret");
        const PRIVATE_PATH: FieldPath = FieldPath::new(&["frontend", "cli", "secret"]);
        const PRIVATE_FACT: FactKey<usize> = FactKey::new("test.frontend.cli.secret");
        const DAEMON_FIELD: FieldKey = FieldKey::new("daemon.enabled");
        const DAEMON_PATH: FieldPath = FieldPath::new(&["frontend", "daemon", "enabled"]);
        const DAEMON_FACT: FactKey<usize> = FactKey::new("test.frontend.daemon.enabled");

        let make_owner = |name: &'static str,
                          namespace: &'static str,
                          validator: &'static str,
                          fields: Vec<FieldDeclaration>| {
            OwnerDeclaration::new(
                name,
                namespace,
                validator,
                SectionAbsent::Reject,
                SectionNull::Reject,
                PartialSection::RequireComplete,
                UnknownFields::Reject,
                fields,
            )
        };
        let field = |key: FieldKey,
                     path: FieldPath,
                     fact: FactKey<usize>,
                     disclosure: DisclosurePolicy,
                     sensitivity: PersistenceSensitivity| {
            FieldDeclaration::new(
                key,
                path,
                fact.id(),
                None,
                FieldAbsent::Required,
                FieldNull::Reject,
                ApplyTiming::Immediate,
                None,
                disclosure,
                sensitivity,
            )
        };
        let registry = BindingRegistry::new();
        let frontend = registry.register_owner(make_owner(
            "frontend",
            "frontend",
            "validate.frontend",
            vec![field(
                FRONTEND_FIELD,
                FRONTEND_PATH,
                FRONTEND_FACT,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            )],
        ));
        let cli = registry.register_owner(make_owner(
            "frontend.cli",
            "frontend.cli",
            "validate.frontend.cli",
            vec![
                field(
                    CLI_FIELD,
                    CLI_PATH,
                    CLI_FACT,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                ),
                field(
                    PRIVATE_FIELD,
                    PRIVATE_PATH,
                    PRIVATE_FACT,
                    DisclosurePolicy::Withhold,
                    PersistenceSensitivity::Credential,
                ),
            ],
        ));
        let daemon = registry.register_owner(make_owner(
            "frontend.daemon",
            "frontend.daemon",
            "validate.frontend.daemon",
            vec![field(
                DAEMON_FIELD,
                DAEMON_PATH,
                DAEMON_FACT,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            )],
        ));
        for (owner, fact) in [
            (&frontend, FRONTEND_FACT),
            (&cli, CLI_FACT),
            (&cli, PRIVATE_FACT),
            (&daemon, DAEMON_FACT),
        ] {
            owner.register_fact(FactDeclaration::new(
                fact,
                ConfigResolutionContext::new(None),
                [],
                [],
                pure_compute,
            )).unwrap();
        }
        let cli_key = PresentationKey::new("frontend.cli.enabled", CLI_PATH);
        let daemon_key = PresentationKey::new("frontend.daemon.enabled", DAEMON_PATH);
        cli.register_presentation(PresentationDeclaration::new(
            cli_key,
            "enable command-line controls",
            [CLI_FACT.id()],
            [CLI_FIELD],
        )).unwrap();
        daemon.register_presentation(PresentationDeclaration::new(
            daemon_key,
            "enable daemon access",
            [DAEMON_FACT.id()],
            [DAEMON_FIELD],
        )).unwrap();

        let graph = registry.verify().unwrap();
        let graph_metadata: Vec<_> = graph.presentation_metadata_iter().collect();
        assert_eq!(
            graph_metadata.iter().map(|metadata| (metadata.key().name(), metadata.description())).collect::<Vec<_>>(),
            vec![
                ("frontend.cli.enabled", "enable command-line controls"),
                ("frontend.daemon.enabled", "enable daemon access"),
            ],
        );
        let registry_metadata = registry.presentation_metadata().unwrap();
        assert_eq!(
            registry_metadata.iter().map(|metadata| (metadata.key().name(), metadata.description())).collect::<Vec<_>>(),
            vec![
                ("frontend.cli.enabled", "enable command-line controls"),
                ("frontend.daemon.enabled", "enable daemon access"),
            ],
        );
        let public_path = CLI_PATH.to_core_path().unwrap();
        let private_path = PRIVATE_PATH.to_core_path().unwrap();
        let parent_path = FieldPath::new(&["frontend", "cli"]).to_core_path().unwrap();
        let unregistered_path =
            FieldPath::new(&["frontend", "cli", "unregistered"]).to_core_path().unwrap();
        assert_eq!(
            registry.presentation_for_path(&public_path).unwrap()
                .map(|metadata| (metadata.key().name(), metadata.description())),
            Some(("frontend.cli.enabled", "enable command-line controls")),
        );
        assert!(registry.presentation_for_path(&private_path).unwrap().is_none());
        assert!(registry.presentation_for_path(&parent_path).unwrap().is_none());
        assert!(registry.presentation_for_path(&unregistered_path).unwrap().is_none());
        assert_eq!(
            registry.persistence_sensitivity(&private_path).unwrap(),
            Some(PersistenceSensitivity::Credential),
        );
        assert_eq!(registry.persistence_sensitivity(&parent_path).unwrap(), None);
    }
    #[test]
    fn presentation_descriptions_reject_blank_and_unsafe_text_without_exposing_it() {
        const VALUE_FIELD: FieldKey = FieldKey::new("value");
        const VALUE_PATH: FieldPath = FieldPath::new(&["description", "value"]);
        const VALUE_FACT: FactKey<usize> = FactKey::new("test.description.value");
        const VALUE_KEY: PresentationKey = PresentationKey::new("description.value", VALUE_PATH);

        for description in [
            "",
            " \t",
            "\u{2003}",
            "line one\nprivate-description",
            "line one\rprivate-description",
            "\0private-description",
            "\u{2028}private-description",
            "\u{2029}private-description",
        ] {
            let registry = BindingRegistry::new();
            let registration = registry.register_owner(owner(
                "description",
                "description",
                vec![declared_field(
                    VALUE_FIELD,
                    VALUE_PATH,
                    VALUE_FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                )],
            ));
            registration.register_fact(FactDeclaration::new(
                VALUE_FACT,
                ConfigResolutionContext::new(None),
                [],
                [],
                pure_compute,
            )).unwrap();
            registration.register_presentation(PresentationDeclaration::new(
                VALUE_KEY,
                description,
                [VALUE_FACT.id()],
                [VALUE_FIELD],
            )).unwrap();

            let error = registry.verify().err().unwrap();
            assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
            assert!(error.ids().contains(&"description".to_string()));
            assert!(error.ids().contains(&"description.value@description.value".to_string()));
            assert!(!error.ids().iter().any(|id| id.contains("private-description")));
        }
    }

    #[test]
    fn presentation_description_validation_does_not_authorize_withheld_fields() {
        const HIDDEN_FIELD: FieldKey = FieldKey::new("value");
        const HIDDEN_PATH: FieldPath = FieldPath::new(&["description", "value"]);
        const HIDDEN_FACT: FactKey<usize> = FactKey::new("test.description.hidden");
        const HIDDEN_KEY: PresentationKey = PresentationKey::new("description.value", HIDDEN_PATH);
        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner(
            "description",
            "description",
            vec![declared_field(
                HIDDEN_FIELD,
                HIDDEN_PATH,
                HIDDEN_FACT.id(),
                DisclosurePolicy::Withhold,
            )],
        ));
        registration.register_fact(FactDeclaration::new(
            HIDDEN_FACT,
            ConfigResolutionContext::new(None),
            [],
            [],
            pure_compute,
        )).unwrap();
        registration.register_presentation(PresentationDeclaration::new(
            HIDDEN_KEY,
            "show hidden setting",
            [HIDDEN_FACT.id()],
            [HIDDEN_FIELD],
        )).unwrap();

        let error = registry.verify().err().unwrap();
        assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(error.ids().contains(&"description.value".to_string()));
        assert!(!error.ids().contains(&"show hidden setting".to_string()));
    }

    #[test]
    fn presentation_guides_are_optional_shared_and_preserved_in_verified_metadata() {
        // Spec: CQC-API-02
        const GUIDE_FIELD: FieldKey = FieldKey::new("value");
        const GUIDE_PATH: FieldPath = FieldPath::new(&["guide_test", "value"]);
        const GUIDE_FACT: FactKey<usize> = FactKey::new("test.guide.value");
        const GUIDE_KEY: PresentationKey = PresentationKey::new("guide_test.value", GUIDE_PATH);
        const OTHER_FIELD: FieldKey = FieldKey::new("other");
        const OTHER_PATH: FieldPath = FieldPath::new(&["guide_test", "other"]);
        const OTHER_FACT: FactKey<usize> = FactKey::new("test.guide.other");
        const OTHER_KEY: PresentationKey = PresentationKey::new("guide_test.other", OTHER_PATH);
        const PLAIN_FIELD: FieldKey = FieldKey::new("plain");
        const PLAIN_PATH: FieldPath = FieldPath::new(&["guide_test", "plain"]);
        const PLAIN_FACT: FactKey<usize> = FactKey::new("test.guide.plain");
        const PLAIN_KEY: PresentationKey = PresentationKey::new("guide_test.plain", PLAIN_PATH);
        static SHARED_GUIDE: &str =
            "# Usage\n\nSet a synthetic TOML value such as `value = 1`.\n\tIndented detail.\n";

        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner(
            "guide_test",
            "guide_test",
            vec![
                declared_field(GUIDE_FIELD, GUIDE_PATH, GUIDE_FACT.id(), DisclosurePolicy::OwnerSafeProjection),
                declared_field(OTHER_FIELD, OTHER_PATH, OTHER_FACT.id(), DisclosurePolicy::OwnerSafeProjection),
                declared_field(PLAIN_FIELD, PLAIN_PATH, PLAIN_FACT.id(), DisclosurePolicy::OwnerSafeProjection),
            ],
        ));
        for fact in [GUIDE_FACT, OTHER_FACT, PLAIN_FACT] {
            registration
                .register_fact(FactDeclaration::new(
                    fact,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    pure_compute,
                ))
                .unwrap();
        }
        registration
            .register_presentation(
                PresentationDeclaration::new(
                    GUIDE_KEY,
                    "show a guided setting",
                    [GUIDE_FACT.id()],
                    [GUIDE_FIELD],
                )
                .with_guide(SHARED_GUIDE),
            )
            .unwrap();
        registration
            .register_presentation(
                PresentationDeclaration::new(
                    OTHER_KEY,
                    "show another guided setting",
                    [OTHER_FACT.id()],
                    [OTHER_FIELD],
                )
                .with_guide(SHARED_GUIDE),
            )
            .unwrap();
        registration
            .register_presentation(PresentationDeclaration::new(
                PLAIN_KEY,
                "show a legacy setting without a guide",
                [PLAIN_FACT.id()],
                [PLAIN_FIELD],
            ))
            .unwrap();

        let graph = registry.verify().unwrap();
        let guided = graph.presentation_metadata(&GUIDE_KEY).unwrap();
        assert_eq!(guided.guide(), Some(SHARED_GUIDE));
        assert!(std::ptr::eq(guided.guide().unwrap().as_ptr(), SHARED_GUIDE.as_ptr()));
        let other = graph.presentation_metadata(&OTHER_KEY).unwrap();
        assert_eq!(other.guide(), Some(SHARED_GUIDE));
        assert!(std::ptr::eq(other.guide().unwrap().as_ptr(), SHARED_GUIDE.as_ptr()));
        let plain = graph.presentation_metadata(&PLAIN_KEY).unwrap();
        assert_eq!(plain.guide(), None);

        let selected = graph.select_presentation_metadata(&["guide_test".to_string()]);
        assert_eq!(selected.len(), 3);
        assert!(selected.iter().any(|metadata| metadata.key() == &GUIDE_KEY && metadata.guide() == Some(SHARED_GUIDE)));
        assert!(selected.iter().any(|metadata| metadata.key() == &PLAIN_KEY && metadata.guide().is_none()));
        assert_eq!(
            registry
                .presentation_for_path(&GUIDE_PATH.to_core_path().unwrap())
                .unwrap()
                .and_then(|metadata| metadata.guide()),
            Some(SHARED_GUIDE),
        );
        let registry_metadata = registry.presentation_metadata().unwrap();
        assert_eq!(
            registry_metadata
                .iter()
                .map(|metadata| (metadata.key().name(), metadata.guide()))
                .collect::<Vec<_>>(),
            vec![
                ("guide_test.other", Some(SHARED_GUIDE)),
                ("guide_test.plain", None),
                ("guide_test.value", Some(SHARED_GUIDE)),
            ],
        );
    }

    #[test]
    fn presentation_guide_sources_are_closed_static_metadata_preserved_by_verification() {
        // Spec: CQC-API-02, CQC-ACC-20
        const GUIDED_FIELD: FieldKey = FieldKey::new("value");
        const GUIDED_PATH: FieldPath = FieldPath::new(&["guide_sources", "value"]);
        const GUIDED_FACT: FactKey<usize> = FactKey::new("test.guide_sources.value");
        const GUIDED_KEY: PresentationKey =
            PresentationKey::new("guide_sources.value", GUIDED_PATH);
        const SOURCE_ONLY_FIELD: FieldKey = FieldKey::new("sources");
        const SOURCE_ONLY_PATH: FieldPath = FieldPath::new(&["guide_sources", "sources"]);
        const SOURCE_ONLY_FACT: FactKey<usize> = FactKey::new("test.guide_sources.sources");
        const SOURCE_ONLY_KEY: PresentationKey =
            PresentationKey::new("guide_sources.sources", SOURCE_ONLY_PATH);
        const PLAIN_FIELD: FieldKey = FieldKey::new("plain");
        const PLAIN_PATH: FieldPath = FieldPath::new(&["guide_sources", "plain"]);
        const PLAIN_FACT: FactKey<usize> = FactKey::new("test.guide_sources.plain");
        const PLAIN_KEY: PresentationKey = PresentationKey::new("guide_sources.plain", PLAIN_PATH);
        const GUIDE: &str = "# Usage\n\nSet a synthetic TOML value such as `value = 1`.\n";
        static SOURCES: &[GuideSource] = &[
            GuideSource::StatusVariables,
            GuideSource::ToolNames,
            GuideSource::VirtualPrefixes,
        ];
        static SOURCE_ONLY: &[GuideSource] = &[GuideSource::VirtualPrefixes];

        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner(
            "guide_sources",
            "guide_sources",
            vec![
                declared_field(
                    GUIDED_FIELD,
                    GUIDED_PATH,
                    GUIDED_FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                ),
                declared_field(
                    SOURCE_ONLY_FIELD,
                    SOURCE_ONLY_PATH,
                    SOURCE_ONLY_FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                ),
                declared_field(
                    PLAIN_FIELD,
                    PLAIN_PATH,
                    PLAIN_FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                ),
            ],
        ));
        for fact in [GUIDED_FACT, SOURCE_ONLY_FACT, PLAIN_FACT] {
            registration
                .register_fact(FactDeclaration::new(
                    fact,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    pure_compute,
                ))
                .unwrap();
        }
        registration
            .register_presentation(
                PresentationDeclaration::new(
                    GUIDED_KEY,
                    "show a setting with static guidance and appendices",
                    [GUIDED_FACT.id()],
                    [GUIDED_FIELD],
                )
                .with_guide(GUIDE)
                .with_guide_sources(SOURCES),
            )
            .unwrap();
        registration
            .register_presentation(
                PresentationDeclaration::new(
                    SOURCE_ONLY_KEY,
                    "show a setting with appendices only",
                    [SOURCE_ONLY_FACT.id()],
                    [SOURCE_ONLY_FIELD],
                )
                .with_guide_sources(SOURCE_ONLY),
            )
            .unwrap();
        registration
            .register_presentation(PresentationDeclaration::new(
                PLAIN_KEY,
                "show a setting without guidance",
                [PLAIN_FACT.id()],
                [PLAIN_FIELD],
            ))
            .unwrap();

        let graph = registry.verify().unwrap();
        let guided = graph.presentation_metadata(&GUIDED_KEY).unwrap();
        assert_eq!(guided.guide(), Some(GUIDE));
        assert!(std::ptr::eq(guided.guide().unwrap().as_ptr(), GUIDE.as_ptr()));
        assert_eq!(guided.guide_sources(), SOURCES);
        assert!(std::ptr::eq(guided.guide_sources().as_ptr(), SOURCES.as_ptr()));
        let source_only = graph.presentation_metadata(&SOURCE_ONLY_KEY).unwrap();
        assert_eq!(source_only.guide(), None);
        assert_eq!(source_only.guide_sources(), SOURCE_ONLY);
        assert!(std::ptr::eq(
            source_only.guide_sources().as_ptr(),
            SOURCE_ONLY.as_ptr(),
        ));
        let plain = graph.presentation_metadata(&PLAIN_KEY).unwrap();
        assert!(plain.guide_sources().is_empty());
        assert_eq!(
            registry
                .presentation_for_path(&SOURCE_ONLY_PATH.to_core_path().unwrap())
                .unwrap()
                .unwrap()
                .guide_sources(),
            SOURCE_ONLY,
        );
        let selected = graph.select_presentation_metadata(&["guide_sources".to_string()]);
        assert_eq!(selected.len(), 3);
        assert!(selected.iter().any(|metadata| {
            metadata.key() == &GUIDED_KEY
                && metadata.guide() == Some(GUIDE)
                && metadata.guide_sources() == SOURCES
        }));
        assert!(selected.iter().any(|metadata| {
            metadata.key() == &SOURCE_ONLY_KEY
                && metadata.guide().is_none()
                && metadata.guide_sources() == SOURCE_ONLY
        }));
        assert!(selected
            .iter()
            .any(|metadata| metadata.key() == &PLAIN_KEY && metadata.guide_sources().is_empty()));
    }

    #[test]
    fn presentation_guides_reject_blank_oversize_and_unsafe_text_without_exposing_it() {
        // Spec: CQC-API-02
        const VALUE_FIELD: FieldKey = FieldKey::new("value");
        const VALUE_PATH: FieldPath = FieldPath::new(&["guide_validation", "value"]);
        const VALUE_FACT: FactKey<usize> = FactKey::new("test.guide_validation.value");
        const VALUE_KEY: PresentationKey = PresentationKey::new("guide_validation.value", VALUE_PATH);

        let verify_guide = |guide: &'static str| {
            let registry = BindingRegistry::new();
            let registration = registry.register_owner(owner(
                "guide_validation",
                "guide_validation",
                vec![declared_field(
                    VALUE_FIELD,
                    VALUE_PATH,
                    VALUE_FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                )],
            ));
            registration
                .register_fact(FactDeclaration::new(
                    VALUE_FACT,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    pure_compute,
                ))
                .unwrap();
            registration
                .register_presentation(
                    PresentationDeclaration::new(
                        VALUE_KEY,
                        "show the guided setting",
                        [VALUE_FACT.id()],
                        [VALUE_FIELD],
                    )
                    .with_guide(guide)
                    .with_guide_sources(&[GuideSource::ToolNames]),
                )
                .unwrap();
            registry.verify()
        };

        for guide in [
            "",
            " \t\n",
            "\u{2003}",
            "line one\rprivate-guide",
            "\0private-guide",
            "\u{7f}private-guide",
            "\u{85}private-guide",
        ] {
            let error = verify_guide(guide).err().expect("invalid guide must fail");
            assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
            assert!(error.ids().contains(&"guide_validation".to_string()));
            assert!(error
                .ids()
                .contains(&"guide_validation.value@guide_validation.value".to_string()));
            assert!(!error.ids().iter().any(|id| id.contains("private-guide")));
        }

        static OVERSIZED_GUIDE: std::sync::LazyLock<String> =
            std::sync::LazyLock::new(|| format!("{}private-guide", "a".repeat(8_000)));
        static MAX_SCALARS_GUIDE: std::sync::LazyLock<String> =
            std::sync::LazyLock::new(|| "\u{e9}".repeat(8_000));

        let oversized = OVERSIZED_GUIDE.as_str();
        let error = verify_guide(oversized).err().expect("oversized guide must fail");
        assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(error
            .ids()
            .contains(&"guide_validation.value@guide_validation.value".to_string()));
        assert!(!error.ids().iter().any(|id| id.contains("private-guide")));

        let max_scalars = MAX_SCALARS_GUIDE.as_str();
        assert_eq!(
            verify_guide(max_scalars)
                .unwrap()
                .presentation_metadata(&VALUE_KEY)
                .unwrap()
                .guide(),
            Some(max_scalars),
        );
        assert!(verify_guide("# Usage\n\n\tvalue = 1\nline two").is_ok());
    }

    #[test]
    fn presentation_guides_do_not_authorize_withheld_fields_or_expose_content() {
        // Spec: CQC-API-02
        const HIDDEN_FIELD: FieldKey = FieldKey::new("value");
        const HIDDEN_PATH: FieldPath = FieldPath::new(&["guide_hidden", "value"]);
        const HIDDEN_FACT: FactKey<usize> = FactKey::new("test.guide_hidden.value");
        const HIDDEN_KEY: PresentationKey = PresentationKey::new("guide_hidden.value", HIDDEN_PATH);
        const GUIDE: &str = "private-guide-body";

        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner(
            "guide_hidden",
            "guide_hidden",
            vec![declared_field(
                HIDDEN_FIELD,
                HIDDEN_PATH,
                HIDDEN_FACT.id(),
                DisclosurePolicy::Withhold,
            )],
        ));
        registration
            .register_fact(FactDeclaration::new(
                HIDDEN_FACT,
                ConfigResolutionContext::new(None),
                [],
                [],
                pure_compute,
            ))
            .unwrap();
        registration
            .register_presentation(
                PresentationDeclaration::new(
                    HIDDEN_KEY,
                    "show hidden setting",
                    [HIDDEN_FACT.id()],
                    [HIDDEN_FIELD],
                )
                .with_guide(GUIDE)
                .with_guide_sources(&[GuideSource::StatusVariables]),
            )
            .unwrap();

        let error = registry.verify().err().expect("withheld presentation must fail");
        assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(error.ids().contains(&"guide_hidden.value".to_string()));
        assert!(!error.ids().iter().any(|id| id.contains(GUIDE)));
    }

    #[test]
    fn presentation_descriptions_are_available_only_as_verified_metadata() {
        const VALUE_FIELD: FieldKey = FieldKey::new("value");
        const VALUE_PATH: FieldPath = FieldPath::new(&["metadata", "value"]);
        const VALUE_FACT: FactKey<usize> = FactKey::new("test.metadata.value");
        const VALUE_KEY: PresentationKey = PresentationKey::new("metadata.value", VALUE_PATH);
        const DESCRIPTION: &str = "enable the metadata value";

        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner(
            "metadata",
            "metadata",
            vec![declared_field(
                VALUE_FIELD,
                VALUE_PATH,
                VALUE_FACT.id(),
                DisclosurePolicy::OwnerSafeProjection,
            )],
        ));
        registration.register_fact(FactDeclaration::new(
            VALUE_FACT,
            ConfigResolutionContext::new(None),
            [],
            [],
            pure_compute,
        )).unwrap();
        registration.register_presentation(PresentationDeclaration::new(
            VALUE_KEY,
            DESCRIPTION,
            [VALUE_FACT.id()],
            [VALUE_FIELD],
        )).unwrap();

        let graph = registry.verify().unwrap();
        let metadata = graph.presentation_metadata(&VALUE_KEY).unwrap();
        assert_eq!(metadata.key(), &VALUE_KEY);
        assert_eq!(metadata.description(), DESCRIPTION);
    }

    #[test]
    fn dotted_namespaces_require_exact_nonempty_path_components() {
        const BAD_FIELD: FieldKey = FieldKey::new("daemon.value");
        const BAD_PATH: FieldPath = FieldPath::new(&["frontend", "daemonX", "value"]);
        const BAD_FACT: FactKey<usize> = FactKey::new("test.bad.daemon.value");
        let registry = BindingRegistry::new();
        let owner = registry.register_owner(OwnerDeclaration::new(
            "frontend.daemon",
            "frontend.daemon",
            "validate.frontend.daemon",
            SectionAbsent::Reject,
            SectionNull::Reject,
            PartialSection::RequireComplete,
            UnknownFields::Reject,
            vec![FieldDeclaration::new(
                BAD_FIELD,
                BAD_PATH,
                BAD_FACT.id(),
                None,
                FieldAbsent::Required,
                FieldNull::Reject,
                ApplyTiming::Immediate,
                None,
                DisclosurePolicy::Withhold,
                PersistenceSensitivity::Ordinary,
            )],
        ));
        owner.register_fact(FactDeclaration::new(
            BAD_FACT,
            ConfigResolutionContext::new(None),
            [],
            [],
            pure_compute,
        )).unwrap();
        assert_eq!(
            registry.verify().err().unwrap().kind(),
            BindingGraphErrorKind::InvalidDeclaration,
        );

        let registry = BindingRegistry::new();
        registry.register_owner(OwnerDeclaration::new(
            "malformed",
            "frontend..daemon",
            "validate.malformed",
            SectionAbsent::Reject,
            SectionNull::Reject,
            PartialSection::RequireComplete,
            UnknownFields::Reject,
            Vec::new(),
        ));
        assert_eq!(
            registry.verify().err().unwrap().kind(),
            BindingGraphErrorKind::InvalidDeclaration,
        );
    }
    #[test]
    fn conflicting_absent_optional_types_fail_deterministically_before_compute() {
        const ABSENT_NUMBER: FactKey<usize> = FactKey::new("test.optional.absent");
        const ABSENT_STRING: FactKey<String> = FactKey::new("test.optional.absent");
        const NUMBER_CONSUMER: FactKey<usize> = FactKey::new("test.optional.number_consumer");
        const STRING_CONSUMER: FactKey<String> = FactKey::new("test.optional.string_consumer");

        let conflict = |reverse: bool| {
            let registry = BindingRegistry::new();
            let (number_owner, string_owner) = if reverse {
                let string_owner = registry.register_owner(owner("second", "second", Vec::new()));
                let number_owner = registry.register_owner(owner("first", "first", Vec::new()));
                (number_owner, string_owner)
            } else {
                let number_owner = registry.register_owner(owner("first", "first", Vec::new()));
                let string_owner = registry.register_owner(owner("second", "second", Vec::new()));
                (number_owner, string_owner)
            };
            number_owner.register_fact(FactDeclaration::new(
                NUMBER_CONSUMER,
                ConfigResolutionContext::new(None),
                [],
                [InputDeclaration::optional(ABSENT_NUMBER)],
                optional_number_compute,
            )).unwrap();
            string_owner.register_fact(FactDeclaration::new(
                STRING_CONSUMER,
                ConfigResolutionContext::new(None),
                [],
                [InputDeclaration::optional(ABSENT_STRING)],
                optional_string_compute,
            )).unwrap();
            registry.verify().err().unwrap()
        };

        OPTIONAL_RUNS.store(0, Ordering::SeqCst);
        let forward = conflict(false);
        let reverse = conflict(true);
        assert_eq!(forward, reverse);
        assert_eq!(forward.kind(), BindingGraphErrorKind::TypeMismatch);
        assert_eq!(forward.ids(), &["test.optional.absent".to_string()]);
        assert_eq!(OPTIONAL_RUNS.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn presentation_owner_proof_binds_registry_and_allows_typed_cross_owner_edges() {
        AUTHORITY_RUNS.store(0, Ordering::SeqCst);
        const FIRST_FIELD: FieldKey = FieldKey::new("first.value");
        const FIRST_PATH: FieldPath = FieldPath::new(&["first", "value"]);
        const FIRST_FACT: FactKey<usize> = FactKey::new("test.first.value");
        const SECOND_FIELD: FieldKey = FieldKey::new("second.value");
        const SECOND_PATH: FieldPath = FieldPath::new(&["second", "value"]);
        const SECOND_FACT: FactKey<usize> = FactKey::new("test.second.value");
        const FIRST_KEY: PresentationKey = PresentationKey::new("first.value", FIRST_PATH);

        let registry = BindingRegistry::new();
        let first = registry.register_owner(owner(
            "first",
            "first",
            vec![declared_field(
                FIRST_FIELD,
                FIRST_PATH,
                FIRST_FACT.id(),
                DisclosurePolicy::OwnerSafeProjection,
            )],
        ));
        let second = registry.register_owner(owner(
            "second",
            "second",
            vec![declared_field(
                SECOND_FIELD,
                SECOND_PATH,
                SECOND_FACT.id(),
                DisclosurePolicy::OwnerSafeProjection,
            )],
        ));
        first.register_fact(FactDeclaration::new(
            FIRST_FACT,
            ConfigResolutionContext::new(None),
            [],
            [InputDeclaration::required(SECOND_FACT)],
            authority_compute,
        )).unwrap();
        second.register_fact(FactDeclaration::new(
            SECOND_FACT,
            ConfigResolutionContext::new(None),
            [SECOND_FIELD],
            [],
            authority_compute,
        )).unwrap();
        first.register_presentation(PresentationDeclaration::new(
            FIRST_KEY,
            "show first setting",
            [FIRST_FACT.id()],
            [FIRST_FIELD],
        )).unwrap();

        let graph = registry.verify().unwrap();
        let cloned_first = first.clone();
        graph.verify_presentation_owner(&cloned_first, &FIRST_KEY).unwrap();
        assert!(graph.presentation_owner_matches(&cloned_first, &FIRST_KEY).unwrap());
        assert!(graph.verify_presentation_owner(&second, &FIRST_KEY).is_err());
        assert!(!graph.presentation_owner_matches(&second, &FIRST_KEY).unwrap());
        let foreign_registry = BindingRegistry::new();
        let foreign_owner = foreign_registry.register_owner(owner("first", "first", Vec::new()));
        assert!(graph.verify_presentation_owner(&foreign_owner, &FIRST_KEY).is_err());
        assert!(graph.presentation_owner_matches(&foreign_owner, &FIRST_KEY).is_err());
        assert!(graph.presentation_metadata(&FIRST_KEY).unwrap().field_closure()
            .iter().any(|field| field.key() == &SECOND_FIELD));
        assert_eq!(AUTHORITY_RUNS.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn presentation_verification_rejects_withheld_targets_and_derived_fields() {
        const HIDDEN_FIELD: FieldKey = FieldKey::new("hidden");
        const HIDDEN_PATH: FieldPath = FieldPath::new(&["first", "hidden"]);
        const HIDDEN_FACT: FactKey<usize> = FactKey::new("test.first.hidden");
        const HIDDEN_KEY: PresentationKey = PresentationKey::new("first.hidden", HIDDEN_PATH);
        let registry = BindingRegistry::new();
        let hidden_owner = registry.register_owner(owner(
            "first",
            "first",
            vec![declared_field(
                HIDDEN_FIELD,
                HIDDEN_PATH,
                HIDDEN_FACT.id(),
                DisclosurePolicy::Withhold,
            )],
        ));
        hidden_owner.register_fact(FactDeclaration::new(
            HIDDEN_FACT,
            ConfigResolutionContext::new(None),
            [],
            [],
            pure_compute,
        )).unwrap();
        hidden_owner.register_presentation(PresentationDeclaration::new(
            HIDDEN_KEY,
            "show hidden setting",
            [HIDDEN_FACT.id()],
            [HIDDEN_FIELD],
        )).unwrap();
        let error = registry.verify().err().unwrap();
        assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(error.ids().contains(&"first.hidden".to_string()));
        assert!(!error.ids().contains(&"show hidden setting".to_string()));

        const FIRST_FIELD: FieldKey = FieldKey::new("first.value");
        const FIRST_PATH: FieldPath = FieldPath::new(&["first", "value"]);
        const FIRST_FACT: FactKey<usize> = FactKey::new("test.first.value");
        const SECOND_FIELD: FieldKey = FieldKey::new("second.secret");
        const SECOND_PATH: FieldPath = FieldPath::new(&["second", "secret"]);
        const SECOND_FACT: FactKey<usize> = FactKey::new("test.second.secret");
        const FIRST_KEY: PresentationKey = PresentationKey::new("first.value", FIRST_PATH);
        let registry = BindingRegistry::new();
        let first = registry.register_owner(owner(
            "first",
            "first",
            vec![declared_field(
                FIRST_FIELD,
                FIRST_PATH,
                FIRST_FACT.id(),
                DisclosurePolicy::OwnerSafeProjection,
            )],
        ));
        let second = registry.register_owner(owner(
            "second",
            "second",
            vec![declared_field(
                SECOND_FIELD,
                SECOND_PATH,
                SECOND_FACT.id(),
                DisclosurePolicy::Withhold,
            )],
        ));
        first.register_fact(FactDeclaration::new(
            FIRST_FACT,
            ConfigResolutionContext::new(None),
            [],
            [InputDeclaration::required(SECOND_FACT)],
            pure_compute,
        )).unwrap();
        second.register_fact(FactDeclaration::new(
            SECOND_FACT,
            ConfigResolutionContext::new(None),
            [SECOND_FIELD],
            [],
            pure_compute,
        )).unwrap();
        first.register_presentation(PresentationDeclaration::new(
            FIRST_KEY,
            "show first setting",
            [FIRST_FACT.id()],
            [FIRST_FIELD],
        )).unwrap();
        let error = registry.verify().err().unwrap();
        assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(error.ids().contains(&"second.secret".to_string()));
    }

    #[test]
    fn presentation_verification_rejects_cross_owner_direct_roots() {
        const FIRST_FIELD: FieldKey = FieldKey::new("first.value");
        const FIRST_PATH: FieldPath = FieldPath::new(&["first", "value"]);
        const FIRST_FACT: FactKey<usize> = FactKey::new("test.first.value");
        const SECOND_FIELD: FieldKey = FieldKey::new("second.value");
        const SECOND_PATH: FieldPath = FieldPath::new(&["second", "value"]);
        const SECOND_FACT: FactKey<usize> = FactKey::new("test.second.value");
        const FIRST_KEY: PresentationKey = PresentationKey::new("first.value", FIRST_PATH);

        let verify_roots = |fact_root: FactId, field_root: FieldKey| {
            let registry = BindingRegistry::new();
            let first = registry.register_owner(owner(
                "first",
                "first",
                vec![declared_field(FIRST_FIELD, FIRST_PATH, FIRST_FACT.id(), DisclosurePolicy::OwnerSafeProjection)],
            ));
            let second = registry.register_owner(owner(
                "second",
                "second",
                vec![declared_field(SECOND_FIELD, SECOND_PATH, SECOND_FACT.id(), DisclosurePolicy::OwnerSafeProjection)],
            ));
            first.register_fact(FactDeclaration::new(
                FIRST_FACT,
                ConfigResolutionContext::new(None),
                [],
                [],
                pure_compute,
            )).unwrap();
            second.register_fact(FactDeclaration::new(
                SECOND_FACT,
                ConfigResolutionContext::new(None),
                [SECOND_FIELD],
                [],
                pure_compute,
            )).unwrap();
            first.register_presentation(PresentationDeclaration::new(
                FIRST_KEY,
                "show first setting",
                [fact_root],
                [field_root],
            )).unwrap();
            registry.verify().err().unwrap()
        };
        let fact_error = verify_roots(SECOND_FACT.id(), FIRST_FIELD);
        assert_eq!(fact_error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(fact_error.ids().contains(&SECOND_FACT.id().as_str().to_string()));
        let field_error = verify_roots(FIRST_FACT.id(), SECOND_FIELD);
        assert_eq!(field_error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(field_error.ids().contains(&SECOND_FIELD.name().to_string()));
    }

    #[test]
    fn recursive_syntax_rejects_cycles_bounds_and_hidden_members() {
        // Spec: CQC-API-02
        static CYCLE: ArraySyntax = ArraySyntax {
            items: InputSyntax::Array(&CYCLE),
            min_items: None,
            max_items: None,
            unique: false,
            rule: None,
        };
        static BAD_BOUNDS: IntegerSyntax = IntegerSyntax { min: Some(2), max: Some(1), rule: None };
        static BAD_FLOAT: FloatSyntax = FloatSyntax { min: Some("NaN"), max: None, finite: true, rule: None };
        static CHILD: ArraySyntax = ArraySyntax {
            items: InputSyntax::String, min_items: None, max_items: None, unique: false, rule: None,
        };
        static SHARED: OneOfSyntax = OneOfSyntax {
            alternatives: &[InputSyntax::Array(&CHILD), InputSyntax::Array(&CHILD)], rule: None,
        };
        static FIELDS: &[ObjectFieldSyntax] = &[
            ObjectFieldSyntax { name: "visible", required: true, syntax: InputSyntax::String },
            ObjectFieldSyntax { name: "secret", required: false, syntax: InputSyntax::String },
        ];
        static OPT_IN: MapSyntax = MapSyntax {
            key: MapKeySyntax { non_empty: true, rule: None },
            value: InputSyntax::String,
            key_completion: MapKeyCompletion::ConfiguredIds,
            rule: None,
        };
        static NESTED: ArraySyntax = ArraySyntax {
            items: InputSyntax::Map(&OPT_IN), min_items: None, max_items: None, unique: false, rule: None,
        };
        static OBJECT: ObjectSyntax = ObjectSyntax { fields: FIELDS, unknown_fields: UnknownFields::Reject, rule: None };
        static SELECTION: MemberSelection = MemberSelection::Fields(&[
            ("visible", MemberSelection::Scalar), ("secret", MemberSelection::Hidden),
        ]);
        assert!(!input_syntax_is_valid(InputSyntax::Array(&CYCLE)));
        assert!(!input_syntax_is_valid(InputSyntax::Integer(&BAD_BOUNDS)));
        assert!(!input_syntax_is_valid(InputSyntax::Float(&BAD_FLOAT)));
        assert!(input_syntax_is_valid(InputSyntax::OneOf(&SHARED)));
        assert!(input_syntax_is_valid(InputSyntax::Map(&OPT_IN)));
        assert!(!input_syntax_is_valid(InputSyntax::Array(&NESTED)));
        assert!(!syntax_matches_selection(InputSyntax::Object(&OBJECT), Some(&SELECTION)));
        assert!(syntax_reaches(InputSyntax::Object(&OBJECT), &["secret"]));
    }

    #[test]
    fn presentation_syntax_hints_validate_and_expose_static_metadata() {
        const FIELD: FieldKey = FieldKey::new("value");
        const PATH: FieldPath = FieldPath::new(&["syntax_test", "value"]);
        const FACT: FactKey<usize> = FactKey::new("test.syntax.value");
        const KEY: PresentationKey = PresentationKey::new("syntax_test.value", PATH);
        const CHOICES: &[&str] = &["one", "two"];

        let build = |syntax: Option<InputSyntax>| {
            let registry = BindingRegistry::new();
            let owner = registry.register_owner(owner(
                "syntax_test",
                "syntax_test",
                vec![declared_field(
                    FIELD,
                    PATH,
                    FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                )],
            ));
            owner
                .register_fact(FactDeclaration::new(
                    FACT,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    pure_compute,
                ))
                .unwrap();
            let declaration = PresentationDeclaration::new(
                KEY,
                "show a syntax hinted setting",
                [FACT.id()],
                [FIELD],
            );
            let declaration = match syntax {
                Some(syntax) => declaration.with_syntax(syntax),
                None => declaration,
            };
            owner.register_presentation(declaration).unwrap();
            registry.verify()
        };

        let graph = build(Some(InputSyntax::Enum(CHOICES))).unwrap();
        let metadata = graph.presentation_metadata(&KEY).unwrap();
        assert_eq!(metadata.syntax(), Some(InputSyntax::Enum(CHOICES)));
        assert!(build(None).unwrap().presentation_metadata(&KEY).unwrap().syntax().is_none());
        for syntax in [
            InputSyntax::Bool,
            InputSyntax::String,
            InputSyntax::BoolArray,
            InputSyntax::StringArray,
            InputSyntax::EnumArray(CHOICES),
        ] {
            assert!(build(Some(syntax)).is_ok());
        }
        for invalid in [
            InputSyntax::Enum(&[]),
            InputSyntax::Enum(&["one", "one"]),
            InputSyntax::Enum(&["bad\nchoice"]),
            InputSyntax::EnumArray(&[" "]),
        ] {
            let error = build(Some(invalid)).err().unwrap();
            assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
            assert!(error.ids().contains(&"syntax_test.value@syntax_test.value".to_string()));
        }
    }

    #[test]
    fn protected_inventory_and_selectors_hide_protected_fields_and_subtrees() {
        const PUBLIC_FIELD: FieldKey = FieldKey::new("public");
        const PUBLIC_PATH: FieldPath = FieldPath::new(&["visibility", "public"]);
        const PUBLIC_FACT: FactKey<usize> = FactKey::new("test.visibility.public");
        const SECRET_FIELD: FieldKey = FieldKey::new("secret");
        const SECRET_PATH: FieldPath = FieldPath::new(&["visibility", "secret"]);
        const SECRET_FACT: FactKey<usize> = FactKey::new("test.visibility.secret");
        const PROVIDER_FIELD: FieldKey = FieldKey::new("providers");
        const PROVIDER_PATH: FieldPath = FieldPath::new(&["providers"]);
        const PROVIDER_FACT: FactKey<usize> = FactKey::new("test.providers.section");
        const CHILD_FIELD: FieldKey = FieldKey::new("value");
        const CHILD_PATH: FieldPath = FieldPath::new(&["providers", "child", "value"]);
        const CHILD_FACT: FactKey<usize> = FactKey::new("test.providers.child.value");

        let registry = BindingRegistry::new();
        let make_owner = |name: &'static str,
                          namespace: &'static str,
                          validator: &'static str,
                          fields: Vec<FieldDeclaration>| {
            OwnerDeclaration::new(
                name,
                namespace,
                validator,
                SectionAbsent::Reject,
                SectionNull::Reject,
                PartialSection::RequireComplete,
                UnknownFields::Reject,
                fields,
            )
        };
        let visibility = registry.register_owner(make_owner(
            "visibility",
            "visibility",
            "validate.visibility",
            vec![
                declared_field(
                    PUBLIC_FIELD,
                    PUBLIC_PATH,
                    PUBLIC_FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                ),
                declared_field(
                    SECRET_FIELD,
                    SECRET_PATH,
                    SECRET_FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                )
                .with_protected_name(),
            ],
        ));
        let providers = registry.register_owner(make_owner(
            "providers",
            "providers",
            "validate.providers",
            vec![declared_field(
                PROVIDER_FIELD,
                PROVIDER_PATH,
                PROVIDER_FACT.id(),
                DisclosurePolicy::OwnerSafeProjection,
            )
            .with_protected_subtree()],
        ));
        let child = registry.register_owner(make_owner(
            "providers.child",
            "providers.child",
            "validate.providers.child",
            vec![declared_field(
                CHILD_FIELD,
                CHILD_PATH,
                CHILD_FACT.id(),
                DisclosurePolicy::OwnerSafeProjection,
            )],
        ));

        for (registration, fact) in [
            (&visibility, PUBLIC_FACT),
            (&visibility, SECRET_FACT),
            (&providers, PROVIDER_FACT),
            (&child, CHILD_FACT),
        ] {
            registration
                .register_fact(FactDeclaration::new(
                    fact,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    pure_compute,
                ))
                .unwrap();
        }
        let public_key = PresentationKey::new("visibility.public", PUBLIC_PATH);
        let secret_key = PresentationKey::new("visibility.secret", SECRET_PATH);
        let provider_key = PresentationKey::new("providers", PROVIDER_PATH);
        let child_key = PresentationKey::new("providers.child.value", CHILD_PATH);
        visibility
            .register_presentation(PresentationDeclaration::new(
                public_key,
                "show the public setting",
                [PUBLIC_FACT.id()],
                [PUBLIC_FIELD],
            ))
            .unwrap();
        visibility
            .register_presentation(PresentationDeclaration::new(
                secret_key,
                "show the protected name",
                [SECRET_FACT.id()],
                [SECRET_FIELD],
            ))
            .unwrap();
        providers
            .register_presentation(PresentationDeclaration::new(
                provider_key,
                "show the opaque section",
                [PROVIDER_FACT.id()],
                [PROVIDER_FIELD],
            ))
            .unwrap();
        child
            .register_presentation(PresentationDeclaration::new(
                child_key,
                "show a provider child",
                [CHILD_FACT.id()],
                [CHILD_FIELD],
            ))
            .unwrap();

        let graph = registry.verify().unwrap();
        let expected_protected = vec![
            ProtectedEntry {
                path: ProtectedPath::new([
                    crate::inventory::ProtectedPathSegment::Key("providers".to_string()),
                ]),
                subtree: true,
            },
            ProtectedEntry {
                path: ProtectedPath::new([
                    crate::inventory::ProtectedPathSegment::Key("visibility".to_string()),
                    crate::inventory::ProtectedPathSegment::Key("secret".to_string()),
                ]),
                subtree: false,
            },
        ];
        assert_eq!(graph.protected_entries(), expected_protected);
        assert_eq!(graph.select_protected_entries(&[]), expected_protected);
        assert_eq!(
            graph.select_protected_entries(&["providers".to_string()]),
            vec![expected_protected[0].clone()]
        );
        assert!(graph
            .select_protected_entries(&["providers".to_string(), "child".to_string()])
            .is_empty());
        assert_eq!(
            graph.select_protected_entries(&["visibility".to_string()]),
            vec![expected_protected[1].clone()]
        );

        let all_public: Vec<_> = graph
            .select_presentation_metadata(&[])
            .into_iter()
            .map(|metadata| *metadata.key())
            .collect();
        assert_eq!(all_public, vec![public_key]);
        assert_eq!(
            graph
                .select_presentation_metadata(&["visibility".to_string()])
                .into_iter()
                .map(|metadata| *metadata.key())
                .collect::<Vec<_>>(),
            vec![public_key]
        );
        assert!(graph
            .select_presentation_metadata(&["visibility".to_string(), "secret".to_string()])
            .is_empty());
        assert!(graph
            .select_presentation_metadata(&["providers".to_string()])
            .is_empty());
        assert_eq!(
            graph.presentation_metadata_iter().count(),
            1
        );
        assert!(graph.presentation_metadata(&secret_key).is_none());
        assert!(graph.presentation_metadata(&provider_key).is_none());
        assert!(graph.presentation_metadata(&child_key).is_none());
        assert!(registry.presentation_for_path(&SECRET_PATH.to_core_path().unwrap()).unwrap().is_none());
        assert!(registry.presentation_for_path(&PUBLIC_PATH.to_core_path().unwrap()).unwrap().is_some());

        assert!(graph.is_authorized_public_path(&PUBLIC_PATH.to_core_path().unwrap()));
        assert!(graph.is_authorized_public_path(&SECRET_PATH.to_core_path().unwrap()));
        assert!(graph.is_authorized_public_path(&PROVIDER_PATH.to_core_path().unwrap()));
        assert!(!graph.is_authorized_public_path(&CHILD_PATH.to_core_path().unwrap()));
        assert!(!graph.is_authorized_public_path(
            &ConfigPath::new(["visibility", "unregistered"]).unwrap()
        ));
    }

    #[test]
    fn member_selection_metadata_is_closed_and_rejects_ambiguous_or_rooted_declarations() {
        const FIELD: FieldKey = FieldKey::new("providers");
        const PATH: FieldPath = FieldPath::new(&["members", "providers"]);
        const FACT: FactKey<usize> = FactKey::new("test.members.providers");
        const KEY: PresentationKey = PresentationKey::new("members.providers", PATH);
        const SELECTION: MemberSelection = MemberSelection::Fields(&[
            ("kind", MemberSelection::Scalar),
            (
                "nested",
                MemberSelection::Fields(&[("enabled", MemberSelection::Scalar)]),
            ),
            (
                "items",
                MemberSelection::Array(&MemberSelection::Fields(&[(
                    "id",
                    MemberSelection::Scalar,
                )])),
            ),
            ("labels", MemberSelection::Map(&MemberSelection::Scalar)),
        ]);

        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner(
            "members",
            "members",
            vec![declared_field(
                FIELD,
                PATH,
                FACT.id(),
                DisclosurePolicy::OwnerSafeProjection,
            )],
        ));
        registration
            .register_fact(FactDeclaration::new(
                FACT,
                ConfigResolutionContext::new(None),
                [],
                [],
                pure_compute,
            ))
            .unwrap();
        registration
            .register_presentation(
                PresentationDeclaration::new(KEY, "show selected provider members", [], [])
                    .with_member_selection(SELECTION),
            )
            .unwrap();
        let graph = registry.verify().unwrap();
        let metadata = graph.presentation_metadata(&KEY).unwrap();
        assert_eq!(metadata.member_selection(), Some(&SELECTION));
        assert!(metadata.fact_closure().is_empty());
        assert_eq!(metadata.field_closure().len(), 1);
        assert_eq!(metadata.field_closure()[0].key(), &FIELD);
        assert_eq!(metadata.field_closure()[0].path(), &PATH);

        let invalid_declarations = [
            PresentationDeclaration::new(KEY, "rooted member projection", [FACT.id()], [])
                .with_member_selection(SELECTION),
            PresentationDeclaration::new(KEY, "ambiguous member projection", [], [])
                .with_member_selection(MemberSelection::Fields(&[
                    ("a", MemberSelection::Scalar),
                    ("a", MemberSelection::Scalar),
                ])),
            PresentationDeclaration::new(KEY, "empty member projection", [], [])
                .with_member_selection(MemberSelection::Fields(&[])),
            PresentationDeclaration::new(KEY, "empty member name", [], [])
                .with_member_selection(MemberSelection::Fields(&[(
                    "",
                    MemberSelection::Scalar,
                )])),
            PresentationDeclaration::new(KEY, "nested ambiguous member projection", [], [])
                .with_member_selection(MemberSelection::Map(&MemberSelection::Fields(&[
                    ("x", MemberSelection::Scalar),
                    ("x", MemberSelection::Scalar),
                ]))),
        ];
        for declaration in invalid_declarations {
            let registry = BindingRegistry::new();
            let registration = registry.register_owner(owner(
                "members",
                "members",
                vec![declared_field(
                    FIELD,
                    PATH,
                    FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                )],
            ));
            registration
                .register_fact(FactDeclaration::new(
                    FACT,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    pure_compute,
                ))
                .unwrap();
            registration.register_presentation(declaration).unwrap();
            let error = registry.verify().err().unwrap();
            assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
            assert!(error.ids().contains(&"members".to_string()));
            assert!(error
                .ids()
                .contains(&"members.providers@members.providers".to_string()));
        }
    }

    #[test]
    fn member_selection_rejects_crossing_hidden_declared_fields_but_allows_excluded_siblings() {
        const TARGET_FIELD: FieldKey = FieldKey::new("providers");
        const TARGET_PATH: FieldPath = FieldPath::new(&["members", "providers"]);
        const TARGET_FACT: FactKey<usize> = FactKey::new("test.members.providers");
        const HIDDEN_FIELD: FieldKey = FieldKey::new("token");
        const HIDDEN_PATH: FieldPath =
            FieldPath::new(&["members", "providers", "secret", "token"]);
        const HIDDEN_FACT: FactKey<usize> = FactKey::new("test.members.secret.token");
        const KEY: PresentationKey = PresentationKey::new("members.providers", TARGET_PATH);

        let verify = |selection: MemberSelection, hidden_protected: bool| {
            let registry = BindingRegistry::new();
            let target = registry.register_owner(owner(
                "members",
                "members",
                vec![declared_field(
                    TARGET_FIELD,
                    TARGET_PATH,
                    TARGET_FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                )],
            ));
            let mut hidden_field = declared_field(
                HIDDEN_FIELD,
                HIDDEN_PATH,
                HIDDEN_FACT.id(),
                if hidden_protected {
                    DisclosurePolicy::OwnerSafeProjection
                } else {
                    DisclosurePolicy::Withhold
                },
            );
            if hidden_protected {
                hidden_field = hidden_field.with_protected_name();
            }
            let hidden = registry.register_owner(OwnerDeclaration::new(
                "hidden",
                "members.providers.secret",
                "validate.hidden",
                SectionAbsent::Reject,
                SectionNull::Reject,
                PartialSection::RequireComplete,
                UnknownFields::Reject,
                vec![hidden_field],
            ));
            target
                .register_fact(FactDeclaration::new(
                    TARGET_FACT,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    pure_compute,
                ))
                .unwrap();
            hidden
                .register_fact(FactDeclaration::new(
                    HIDDEN_FACT,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    pure_compute,
                ))
                .unwrap();
            target
                .register_presentation(
                    PresentationDeclaration::new(KEY, "show selected provider members", [], [])
                        .with_member_selection(selection),
                )
                .unwrap();
            registry.verify()
        };

        let crossing = MemberSelection::Map(&MemberSelection::Fields(&[(
            "token",
            MemberSelection::Scalar,
        )]));
        let error = verify(crossing, false).err().unwrap();
        assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(error
            .ids()
            .contains(&"members.providers.secret.token".to_string()));

        let error = verify(crossing, true).err().unwrap();
        assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(error
            .ids()
            .contains(&"members.providers.secret.token".to_string()));

        let excluded =
            MemberSelection::Fields(&[("public", MemberSelection::Scalar)]);
        assert!(verify(excluded, false).is_ok());
    }

    #[test]
    fn withheld_parent_allows_member_only_public_descendant_without_raw_fact_access() {
        const SECTION_FIELD: FieldKey = FieldKey::new("section");
        const SECTION_PATH: FieldPath = FieldPath::new(&["runtime"]);
        const CONFIG_FACT: FactKey<usize> = FactKey::new("test.runtime.config");
        const PROVIDERS_FIELD: FieldKey = FieldKey::new("providers");
        const PROVIDERS_PATH: FieldPath = FieldPath::new(&["runtime", "providers"]);
        const KEY: PresentationKey = PresentationKey::new("runtime.providers", PROVIDERS_PATH);
        const RAW_FACT: FactKey<usize> = FactKey::new("test.runtime.raw");

        let verify = |member_selected: bool, raw_providers_fact: bool| {
            let registry = BindingRegistry::new();
            let registration = registry.register_owner(owner(
                "runtime",
                "runtime",
                vec![
                    declared_field(
                        SECTION_FIELD,
                        SECTION_PATH,
                        CONFIG_FACT.id(),
                        DisclosurePolicy::Withhold,
                    ),
                    declared_field(
                        PROVIDERS_FIELD,
                        PROVIDERS_PATH,
                        CONFIG_FACT.id(),
                        DisclosurePolicy::OwnerSafeProjection,
                    ),
                ],
            ));
            registration
                .register_fact(FactDeclaration::new(
                    CONFIG_FACT,
                    ConfigResolutionContext::new(None),
                    [SECTION_FIELD],
                    [],
                    pure_compute,
                ))
                .unwrap();
            if raw_providers_fact {
                registration
                    .register_fact(FactDeclaration::new(
                        RAW_FACT,
                        ConfigResolutionContext::new(None),
                        [PROVIDERS_FIELD],
                        [],
                        pure_compute,
                    ))
                    .unwrap();
            }
            let declaration =
                PresentationDeclaration::new(KEY, "show runtime providers", [], []);
            registration
                .register_presentation(if member_selected {
                    declaration.with_member_selection(MemberSelection::Fields(&[(
                        "public",
                        MemberSelection::Scalar,
                    )]))
                } else {
                    declaration
                })
                .unwrap();
            registry.verify()
        };

        let graph = verify(true, false).unwrap();
        assert!(graph.presentation_metadata(&KEY).is_some());

        let error = verify(false, false).err().unwrap();
        assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(error.ids().contains(&"runtime".to_string()));

        let error = verify(true, true).err().unwrap();
        assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(error.ids().contains(&"test.runtime.raw".to_string()));
    }

    #[test]
    fn member_selection_rejects_direct_cross_owner_reads_for_public_foreign_fields() {
        const A_FACT: FactKey<usize> = FactKey::new("test.cross.a");
        const B_FACT: FactKey<usize> = FactKey::new("test.cross.b");

        let verify_ancestor = || {
            const A_FIELD: FieldKey = FieldKey::new("data");
            const A_PATH: FieldPath = FieldPath::new(&["shared", "data"]);
            const B_FIELD: FieldKey = FieldKey::new("child");
            const B_PATH: FieldPath = FieldPath::new(&["shared", "data", "child"]);
            const KEY: PresentationKey = PresentationKey::new("shared.data.child", B_PATH);
            let registry = BindingRegistry::new();
            let first = registry.register_owner(owner(
                "first",
                "shared",
                vec![declared_field(
                    A_FIELD,
                    A_PATH,
                    A_FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                )],
            ));
            first
                .register_fact(FactDeclaration::new(
                    A_FACT,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    pure_compute,
                ))
                .unwrap();
            let second = registry.register_owner(owner(
                "second",
                "shared.data",
                vec![declared_field(
                    B_FIELD,
                    B_PATH,
                    B_FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                )],
            ));
            second
                .register_fact(FactDeclaration::new(
                    B_FACT,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    pure_compute,
                ))
                .unwrap();
            second
                .register_presentation(
                    PresentationDeclaration::new(KEY, "show child", [], [])
                        .with_member_selection(MemberSelection::Fields(&[(
                            "public",
                            MemberSelection::Scalar,
                        )])),
                )
                .unwrap();
            registry.verify()
        };
        let error = verify_ancestor().err().unwrap();
        assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(error.ids().contains(&"shared.data".to_string()));

        let verify_descendant = |selection: MemberSelection| {
            const A_FIELD: FieldKey = FieldKey::new("secret");
            const A_PATH: FieldPath = FieldPath::new(&["foreign", "box", "secret"]);
            const B_FIELD: FieldKey = FieldKey::new("box");
            const B_PATH: FieldPath = FieldPath::new(&["foreign", "box"]);
            const KEY: PresentationKey = PresentationKey::new("foreign.box", B_PATH);
            let registry = BindingRegistry::new();
            let first = registry.register_owner(owner(
                "first",
                "foreign",
                vec![declared_field(
                    A_FIELD,
                    A_PATH,
                    A_FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                )],
            ));
            first
                .register_fact(FactDeclaration::new(
                    A_FACT,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    pure_compute,
                ))
                .unwrap();
            let second = registry.register_owner(owner(
                "second",
                "foreign.box",
                vec![declared_field(
                    B_FIELD,
                    B_PATH,
                    B_FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                )],
            ));
            second
                .register_fact(FactDeclaration::new(
                    B_FACT,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    pure_compute,
                ))
                .unwrap();
            second
                .register_presentation(
                    PresentationDeclaration::new(KEY, "show box", [], [])
                        .with_member_selection(selection),
                )
                .unwrap();
            registry.verify()
        };

        let crossing = MemberSelection::Fields(&[("secret", MemberSelection::Scalar)]);
        let error = verify_descendant(crossing).err().unwrap();
        assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(error.ids().contains(&"foreign.box.secret".to_string()));

        let excluded = MemberSelection::Fields(&[("public", MemberSelection::Scalar)]);
        assert!(verify_descendant(excluded).is_ok());
    }

    #[test]
    fn protected_name_inventory_lists_hidden_and_unknown_names_without_values_or_indices() {
        use crate::inventory::ProtectedPathSegment::{Array, Key};
        use rcode_core::ConfigValue;

        const DOC_FIELD: FieldKey = FieldKey::new("doc");
        const DOC_PATH: FieldPath = FieldPath::new(&["inventory", "doc"]);
        const DOC_FACT: FactKey<usize> = FactKey::new("test.inventory.doc");
        const ROLES_FIELD: FieldKey = FieldKey::new("roles");
        const ROLES_PATH: FieldPath = FieldPath::new(&["inventory", "roles"]);
        const ROLES_FACT: FactKey<usize> = FactKey::new("test.inventory.roles");
        const INTERNAL_FIELD: FieldKey = FieldKey::new("internal");
        const INTERNAL_PATH: FieldPath = FieldPath::new(&["inventory", "internal"]);
        const INTERNAL_FACT: FactKey<usize> = FactKey::new("test.inventory.internal");
        const LEGACY_FIELD: FieldKey = FieldKey::new("legacy_token");
        const LEGACY_PATH: FieldPath = FieldPath::new(&["inventory", "legacy_token"]);
        const LEGACY_FACT: FactKey<usize> = FactKey::new("test.inventory.legacy");
        const OPAQUE_FIELD: FieldKey = FieldKey::new("opaque");
        const OPAQUE_PATH: FieldPath = FieldPath::new(&["inventory", "opaque"]);
        const OPAQUE_FACT: FactKey<usize> = FactKey::new("test.inventory.opaque");
        const DOC_SELECTION: MemberSelection = MemberSelection::Fields(&[
            ("public", MemberSelection::Scalar),
            ("secret", MemberSelection::Hidden),
            (
                "nested",
                MemberSelection::Fields(&[
                    ("visible", MemberSelection::Scalar),
                    ("hidden_absent", MemberSelection::Hidden),
                ]),
            ),
            (
                "items",
                MemberSelection::Array(&MemberSelection::Fields(&[
                    ("id", MemberSelection::Scalar),
                    ("secret", MemberSelection::Hidden),
                ])),
            ),
            (
                "providers",
                MemberSelection::Map(&MemberSelection::Fields(&[
                    ("kind", MemberSelection::Scalar),
                    ("api_key", MemberSelection::Hidden),
                    (
                        "prompt_cache",
                        MemberSelection::Fields(&[
                            ("scope", MemberSelection::Hidden),
                            ("explicit_writes", MemberSelection::Scalar),
                        ]),
                    ),
                ])),
            ),
            ("hidden_bytes", MemberSelection::Hidden),
        ]);
        const ROLES_SCHEMA: MemberSelection = MemberSelection::Fields(&[(
            "worker",
            MemberSelection::Fields(&[("model", MemberSelection::Scalar)]),
        )]);

        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner(
            "inventory",
            "inventory",
            vec![
                declared_field(
                    DOC_FIELD,
                    DOC_PATH,
                    DOC_FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                ),
                declared_field(
                    ROLES_FIELD,
                    ROLES_PATH,
                    ROLES_FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                ),
                declared_field(
                    INTERNAL_FIELD,
                    INTERNAL_PATH,
                    INTERNAL_FACT.id(),
                    DisclosurePolicy::Withhold,
                ),
                declared_field(
                    LEGACY_FIELD,
                    LEGACY_PATH,
                    LEGACY_FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                )
                .with_protected_name(),
                declared_field(
                    OPAQUE_FIELD,
                    OPAQUE_PATH,
                    OPAQUE_FACT.id(),
                    DisclosurePolicy::OwnerSafeProjection,
                )
                .with_protected_subtree(),
            ],
        ));
        let compute: Compute<usize> = pure_compute;
        for fact in [
            DOC_FACT,
            ROLES_FACT,
            INTERNAL_FACT,
            LEGACY_FACT,
            OPAQUE_FACT,
        ] {
            registration
                .register_fact(FactDeclaration::new(
                    fact,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    compute,
                ))
                .unwrap();
        }
        registration
            .register_presentation(
                PresentationDeclaration::new(
                    PresentationKey::new("inventory.doc", DOC_PATH),
                    "show selected doc members",
                    [],
                    [],
                )
                .with_member_selection(DOC_SELECTION),
            )
            .unwrap();
        registration
            .register_presentation(
                PresentationDeclaration::new(
                    PresentationKey::new("inventory.roles", ROLES_PATH),
                    "show roles with known members",
                    [ROLES_FACT.id()],
                    [ROLES_FIELD],
                )
                .with_member_schema(ROLES_SCHEMA),
            )
            .unwrap();
        registration
            .register_presentation(PresentationDeclaration::new(
                PresentationKey::new("inventory.legacy", LEGACY_PATH),
                "show protected legacy name",
                [LEGACY_FACT.id()],
                [LEGACY_FIELD],
            ))
            .unwrap();
        let graph = registry.verify().unwrap();

        let map = |entries: Vec<(&str, ConfigValue)>| -> ConfigDocument {
            let mut object = ConfigDocument::new();
            for (key, value) in entries {
                object.insert(key.to_string(), value);
            }
            object
        };
        let document = map(vec![
            (
                "inventory",
                ConfigValue::Object(map(vec![
                    (
                        "doc",
                        ConfigValue::Object(map(vec![
                            ("public", ConfigValue::String("ok".to_string())),
                            ("secret", ConfigValue::String("SECRET-SENTINEL".to_string())),
                            (
                                "nested",
                                ConfigValue::Object(map(vec![
                                    ("visible", ConfigValue::String("visible".to_string())),
                                    (
                                        "weird",
                                        ConfigValue::String("UNKNOWN-NESTED".to_string()),
                                    ),
                                ])),
                            ),
                            (
                                "items",
                                ConfigValue::Array(vec![
                                    ConfigValue::Object(map(vec![
                                        ("id", ConfigValue::String("a".to_string())),
                                        (
                                            "extra_item",
                                            ConfigValue::String("UNKNOWN-ITEM".to_string()),
                                        ),
                                    ])),
                                    ConfigValue::Object(map(vec![(
                                        "id",
                                        ConfigValue::String("b".to_string()),
                                    )])),
                                ]),
                            ),
                            (
                                "providers",
                                ConfigValue::Object(map(vec![
                                    (
                                        "alpha",
                                        ConfigValue::Object(map(vec![
                                            ("kind", ConfigValue::String("x".to_string())),
                                            (
                                                "custom",
                                                ConfigValue::String("UNKNOWN-PROVIDER".to_string()),
                                            ),
                                        ])),
                                    ),
                                    ("beta", ConfigValue::Object(map(vec![]))),
                                ])),
                            ),
                            (
                                "hidden_bytes",
                                ConfigValue::Object(map(vec![(
                                    "nested",
                                    ConfigValue::String("SECRET-NESTED".to_string()),
                                )])),
                            ),
                            (
                                "unknown_under_doc",
                                ConfigValue::Object(map(vec![(
                                    "deep",
                                    ConfigValue::String("UNKNOWN-DEEP".to_string()),
                                )])),
                            ),
                        ])),
                    ),
                    (
                        "roles",
                        ConfigValue::Object(map(vec![(
                            "worker",
                            ConfigValue::Object(map(vec![
                                ("model", ConfigValue::String("gpt".to_string())),
                                (
                                    "unknown_role_field",
                                    ConfigValue::String("ROLE-SECRET".to_string()),
                                ),
                            ])),
                        )])),
                    ),
                    (
                        "internal",
                        ConfigValue::Object(map(vec![(
                            "dependency",
                            ConfigValue::String("INTERNAL-SECRET".to_string()),
                        )])),
                    ),
                    (
                        "legacy_token",
                        ConfigValue::String("LEGACY-SECRET".to_string()),
                    ),
                    (
                        "opaque",
                        ConfigValue::Object(map(vec![(
                            "nested",
                            ConfigValue::String("OPAQUE-SECRET".to_string()),
                        )])),
                    ),
                ])),
            ),
            (
                "unknown_section",
                ConfigValue::Object(map(vec![
                    (
                        "secret",
                        ConfigValue::String("TOP-SECRET".to_string()),
                    ),
                    (
                        "nested",
                        ConfigValue::Object(map(vec![(
                            "deeper",
                            ConfigValue::String("DEEPER-SECRET".to_string()),
                        )])),
                    ),
                    (
                        "items",
                        ConfigValue::Array(vec![ConfigValue::Object(map(vec![(
                            "array_secret",
                            ConfigValue::String("UNKNOWN-ARRAY-SECRET".to_string()),
                        )]))]),
                    ),
                ])),
            ),
        ]);

        let entries = graph.inventory_entries(Some(&document));
        let key = |value: &str| Key(value.to_string());
        let has = |segments: Vec<crate::inventory::ProtectedPathSegment>| {
            entries.contains(&ProtectedEntry::new(segments, false))
        };
        assert!(has(vec![key("inventory"), key("doc"), key("secret")]));
        assert!(has(vec![
            key("inventory"),
            key("doc"),
            key("nested"),
            key("hidden_absent"),
        ]));
        assert!(has(vec![
            key("inventory"),
            key("doc"),
            key("nested"),
            key("weird"),
        ]));
        assert!(has(vec![key("inventory"), key("doc"), key("hidden_bytes")]));
        assert!(!has(vec![
            key("inventory"),
            key("doc"),
            key("hidden_bytes"),
            key("nested"),
        ]));
        assert!(has(vec![
            key("inventory"),
            key("doc"),
            key("items"),
            Array,
            key("secret"),
        ]));
        assert!(has(vec![
            key("inventory"),
            key("doc"),
            key("items"),
            Array,
            key("extra_item"),
        ]));
        assert!(has(vec![
            key("inventory"),
            key("doc"),
            key("providers"),
            key("alpha"),
            key("api_key"),
        ]));
        assert!(has(vec![
            key("inventory"),
            key("doc"),
            key("providers"),
            key("alpha"),
            key("prompt_cache"),
            key("scope"),
        ]));
        assert!(has(vec![
            key("inventory"),
            key("doc"),
            key("providers"),
            key("beta"),
            key("api_key"),
        ]));
        assert!(has(vec![
            key("inventory"),
            key("doc"),
            key("providers"),
            key("beta"),
            key("prompt_cache"),
            key("scope"),
        ]));
        assert!(has(vec![
            key("inventory"),
            key("doc"),
            key("providers"),
            key("alpha"),
            key("custom"),
        ]));
        assert!(has(vec![key("inventory"), key("doc"), key("unknown_under_doc")]));
        assert!(has(vec![
            key("inventory"),
            key("doc"),
            key("unknown_under_doc"),
            key("deep"),
        ]));
        assert!(has(vec![key("unknown_section")]));
        assert!(has(vec![key("unknown_section"), key("secret")]));
        assert!(has(vec![key("unknown_section"), key("nested")]));
        assert!(has(vec![
            key("unknown_section"),
            key("nested"),
            key("deeper"),
        ]));
        assert!(has(vec![key("unknown_section"), key("items")]));
        assert!(has(vec![
            key("unknown_section"),
            key("items"),
            Array,
            key("array_secret"),
        ]));
        assert!(has(vec![
            key("inventory"),
            key("roles"),
            key("worker"),
            key("unknown_role_field"),
        ]));
        assert!(!has(vec![
            key("inventory"),
            key("roles"),
            key("worker"),
            key("model"),
        ]));
        assert!(has(vec![key("inventory"), key("legacy_token")]));
        assert!(entries.contains(&ProtectedEntry::new(
            vec![key("inventory"), key("opaque")],
            true,
        )));
        assert!(entries.iter().all(|entry| {
            let keys: Vec<_> = entry.path.keys().collect();
            entry.subtree == (keys == vec!["inventory", "opaque"])
        }));
        assert!(!entries.iter().any(|entry| {
            entry
                .path
                .keys()
                .collect::<Vec<_>>()
                .starts_with(&["inventory", "opaque", "nested"])
        }));
        assert!(!entries.iter().any(|entry| {
            entry
                .path
                .keys()
                .collect::<Vec<_>>()
                .starts_with(&["inventory", "internal"])
        }));
        assert!(entries.iter().all(|entry| {
            entry
                .path
                .segments()
                .iter()
                .all(|segment| match segment {
                    Array => true,
                    Key(name) => name.as_str() != "0" && name.as_str() != "1",
                })
        }));
        let array_secret_count = entries
            .iter()
            .filter(|entry| {
                entry.path.keys().collect::<Vec<_>>()
                    == vec!["inventory", "doc", "items", "secret"]
            })
            .count();
        assert_eq!(array_secret_count, 1);
        let debug = format!("{entries:?}");
        for sentinel in [
            "SECRET-SENTINEL",
            "SECRET-NESTED",
            "UNKNOWN-NESTED",
            "UNKNOWN-ITEM",
            "UNKNOWN-PROVIDER",
            "UNKNOWN-DEEP",
            "ROLE-SECRET",
            "INTERNAL-SECRET",
            "LEGACY-SECRET",
            "OPAQUE-SECRET",
            "TOP-SECRET",
            "DEEPER-SECRET",
            "UNKNOWN-ARRAY-SECRET",
        ] {
            assert!(!debug.contains(sentinel));
        }

        let static_entries = graph.inventory_entries(None);
        let has_static = |segments: Vec<crate::inventory::ProtectedPathSegment>| {
            static_entries.contains(&ProtectedEntry::new(segments, false))
        };
        assert!(has_static(vec![key("inventory"), key("doc"), key("secret")]));
        assert!(has_static(vec![
            key("inventory"),
            key("doc"),
            key("nested"),
            key("hidden_absent"),
        ]));
        assert!(has_static(vec![key("inventory"), key("doc"), key("hidden_bytes")]));
        assert!(has_static(vec![key("inventory"), key("legacy_token")]));
        assert!(static_entries.contains(&ProtectedEntry::new(
            vec![key("inventory"), key("opaque")],
            true,
        )));
        assert!(!has_static(vec![
            key("inventory"),
            key("doc"),
            key("providers"),
            key("alpha"),
            key("api_key"),
        ]));
        assert!(!has_static(vec![key("unknown_section")]));

        let alpha_selector = vec![
            "inventory".to_string(),
            "doc".to_string(),
            "providers".to_string(),
            "alpha".to_string(),
        ];
        let selected_alpha = graph.select_inventory(Some(&document), &alpha_selector);
        assert!(!selected_alpha.is_empty());
        assert!(selected_alpha.iter().all(|entry| {
            entry
                .path
                .keys()
                .take(alpha_selector.len())
                .eq(alpha_selector.iter().map(String::as_str))
        }));
        let array_selector = ["inventory", "doc", "items", "extra_item"]
            .map(|segment| segment.to_string());
        let selected_array = graph.select_inventory(Some(&document), &array_selector);
        assert!(selected_array.iter().any(|entry| {
            entry.path.segments().contains(&Array)
                && entry.path.keys().last() == Some("extra_item")
        }));
    }

    #[test]
    fn member_schema_and_hidden_collision_validation_rejects_ambiguous_ownership() {
        const TARGET_FIELD: FieldKey = FieldKey::new("providers");
        const TARGET_PATH: FieldPath = FieldPath::new(&["members", "providers"]);
        const TARGET_FACT: FactKey<usize> = FactKey::new("test.members.providers");
        const CHILD_FIELD: FieldKey = FieldKey::new("secret");
        const CHILD_PATH: FieldPath = FieldPath::new(&["members", "providers", "secret"]);
        const CHILD_FACT: FactKey<usize> = FactKey::new("test.members.providers.secret");
        const KEY: PresentationKey = PresentationKey::new("members.providers", TARGET_PATH);

        let verify = |fields: Vec<FieldDeclaration>, declaration: PresentationDeclaration| {
            let has_child = fields.iter().any(|field| field.key == CHILD_FIELD);
            let registry = BindingRegistry::new();
            let registration =
                registry.register_owner(owner("members", "members", fields));
            registration
                .register_fact(FactDeclaration::new(
                    TARGET_FACT,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    pure_compute,
                ))
                .unwrap();
            if has_child {
                registration
                    .register_fact(FactDeclaration::new(
                        CHILD_FACT,
                        ConfigResolutionContext::new(None),
                        [],
                        [],
                        pure_compute,
                    ))
                    .unwrap();
            }
            registration.register_presentation(declaration).unwrap();
            registry.verify()
        };
        let target_field = || {
            declared_field(
                TARGET_FIELD,
                TARGET_PATH,
                TARGET_FACT.id(),
                DisclosurePolicy::OwnerSafeProjection,
            )
        };
        let child_field = || {
            declared_field(
                CHILD_FIELD,
                CHILD_PATH,
                CHILD_FACT.id(),
                DisclosurePolicy::OwnerSafeProjection,
            )
        };

        let error = verify(
            vec![target_field(), child_field()],
            PresentationDeclaration::new(KEY, "both selection and schema", [], [])
                .with_member_selection(MemberSelection::Fields(&[(
                    "secret",
                    MemberSelection::Scalar,
                )]))
                .with_member_schema(MemberSelection::Fields(&[(
                    "secret",
                    MemberSelection::Scalar,
                )])),
        )
        .err()
        .unwrap();
        assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(error
            .ids()
            .contains(&"members.providers@members.providers".to_string()));

        let error = verify(
            vec![target_field(), child_field()],
            PresentationDeclaration::new(KEY, "schema with hidden member", [], [])
                .with_member_schema(MemberSelection::Fields(&[(
                    "secret",
                    MemberSelection::Hidden,
                )])),
        )
        .err()
        .unwrap();
        assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(error
            .ids()
            .contains(&"members.providers@members.providers".to_string()));

        let error = verify(
            vec![target_field(), child_field()],
            PresentationDeclaration::new(KEY, "hidden collides with declared child", [], [])
                .with_member_selection(MemberSelection::Fields(&[(
                    "secret",
                    MemberSelection::Hidden,
                )])),
        )
        .err()
        .unwrap();
        assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(error
            .ids()
            .contains(&"members.providers.secret".to_string()));

        let error = verify(
            vec![target_field(), child_field()],
            PresentationDeclaration::new(KEY, "public child omitted from selection", [], [])
                .with_member_selection(MemberSelection::Fields(&[(
                    "public",
                    MemberSelection::Scalar,
                )])),
        )
        .err()
        .unwrap();
        assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(error
            .ids()
            .contains(&"members.providers.secret".to_string()));
    }

    #[test]
    fn ordinary_presentation_rejects_direct_and_transitive_protected_raw_closures() {
        const PUBLIC_FIELD: FieldKey = FieldKey::new("public");
        const PUBLIC_PATH: FieldPath = FieldPath::new(&["guard", "public"]);
        const PUBLIC_FACT: FactKey<usize> = FactKey::new("test.guard.public");
        const SECRET_FIELD: FieldKey = PROTECTED_RAW_FIELD;
        const SECRET_PATH: FieldPath = FieldPath::new(&["guard", "secret"]);
        const SECRET_FACT: FactKey<usize> = FactKey::new("test.guard.secret");
        const TRANSITIVE_FACT: FactKey<usize> = FactKey::new("test.guard.transitive");
        const KEY: PresentationKey = PresentationKey::new("guard.public", PUBLIC_PATH);

        let build = |transitive: bool, include_presentation: bool| {
            let registry = BindingRegistry::new();
            let registration = registry.register_owner(owner(
                "guard",
                "guard",
                vec![
                    declared_field(
                        PUBLIC_FIELD,
                        PUBLIC_PATH,
                        PUBLIC_FACT.id(),
                        DisclosurePolicy::OwnerSafeProjection,
                    ),
                    declared_field(
                        SECRET_FIELD,
                        SECRET_PATH,
                        SECRET_FACT.id(),
                        DisclosurePolicy::OwnerSafeProjection,
                    )
                    .with_protected_name(),
                ],
            ));
            registration
                .register_fact(FactDeclaration::new(
                    PUBLIC_FACT,
                    ConfigResolutionContext::new(None),
                    [SECRET_FIELD],
                    [],
                    protected_raw_compute,
                ))
                .unwrap();
            registration
                .register_fact(FactDeclaration::new(
                    SECRET_FACT,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    pure_compute,
                ))
                .unwrap();
            if transitive {
                registration
                    .register_fact(FactDeclaration::new(
                        TRANSITIVE_FACT,
                        ConfigResolutionContext::new(None),
                        [],
                        [InputDeclaration::required(PUBLIC_FACT)],
                        pure_compute,
                    ))
                    .unwrap();
            }
            if include_presentation {
                registration
                    .register_presentation(PresentationDeclaration::new(
                        KEY,
                        "show guarded public field",
                        [if transitive {
                            TRANSITIVE_FACT.id()
                        } else {
                            PUBLIC_FACT.id()
                        }],
                        [PUBLIC_FIELD],
                    ))
                    .unwrap();
            }
            (registration, registry.verify())
        };

        let (_, direct) = build(false, true);
        let error = direct.err().unwrap();
        assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(error.ids().contains(&"guard.secret".to_string()));

        let (_, transitive) = build(true, true);
        let error = transitive.err().unwrap();
        assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(error.ids().contains(&"guard.secret".to_string()));

        let (registration, verified) = build(false, false);
        let graph = verified.unwrap();
        let snapshot =
            rcode_core::ConfigStore::new(ConfigDocument::new()).current();
        let value = registration
            .evaluation(&graph, snapshot)
            .unwrap()
            .get(&PUBLIC_FACT)
            .unwrap();
        assert_eq!(*value, 7);
    }

    #[test]
    fn ordinary_presentation_rejects_whole_parent_reads_over_protected_children() {
        const TARGET_FIELD: FieldKey = FieldKey::new("public");
        const TARGET_PATH: FieldPath = FieldPath::new(&["guard", "public"]);
        const TARGET_FACT: FactKey<usize> = FactKey::new("test.guard.public");
        const PARENT_FIELD: FieldKey = FieldKey::new("section");
        const PARENT_PATH: FieldPath = FieldPath::new(&["guard", "section"]);
        const PARENT_FACT: FactKey<usize> = FactKey::new("test.guard.section");
        const PROTECTED_FIELD: FieldKey = FieldKey::new("secret");
        const PROTECTED_PATH: FieldPath =
            FieldPath::new(&["guard", "section", "secret"]);
        const PROTECTED_FACT: FactKey<usize> = FactKey::new("test.guard.secret");
        const KEY: PresentationKey = PresentationKey::new("guard.public", TARGET_PATH);
        const PARENT_KEY: PresentationKey =
            PresentationKey::new("guard.section", PARENT_PATH);

        let verify = |protected_subtree: bool, read_parent: bool| {
            let registry = BindingRegistry::new();
            let protected = declared_field(
                PROTECTED_FIELD,
                PROTECTED_PATH,
                PROTECTED_FACT.id(),
                DisclosurePolicy::OwnerSafeProjection,
            );
            let protected = if protected_subtree {
                protected.with_protected_subtree()
            } else {
                protected.with_protected_name()
            };
            let registration = registry.register_owner(owner(
                "guard",
                "guard",
                vec![
                    declared_field(
                        TARGET_FIELD,
                        TARGET_PATH,
                        TARGET_FACT.id(),
                        DisclosurePolicy::OwnerSafeProjection,
                    ),
                    declared_field(
                        PARENT_FIELD,
                        PARENT_PATH,
                        PARENT_FACT.id(),
                        DisclosurePolicy::OwnerSafeProjection,
                    ),
                    protected,
                ],
            ));
            registration
                .register_fact(FactDeclaration::new(
                    TARGET_FACT,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    pure_compute,
                ))
                .unwrap();
            registration
                .register_fact(FactDeclaration::new(
                    PARENT_FACT,
                    ConfigResolutionContext::new(None),
                    [PARENT_FIELD],
                    [],
                    pure_compute,
                ))
                .unwrap();
            registration
                .register_fact(FactDeclaration::new(
                    PROTECTED_FACT,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    pure_compute,
                ))
                .unwrap();
            registration
                .register_presentation(PresentationDeclaration::new(
                    KEY,
                    "show guarded public field",
                    [if read_parent {
                        PARENT_FACT.id()
                    } else {
                        TARGET_FACT.id()
                    }],
                    [TARGET_FIELD],
                ))
                .unwrap();
            registry.verify()
        };

        for protected_subtree in [false, true] {
            let error = verify(protected_subtree, true).err().unwrap();
            assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
            assert!(error.ids().contains(&"guard.section".to_string()));
            assert!(error
                .ids()
                .contains(&"guard.section.secret".to_string()));
            assert!(verify(protected_subtree, false).is_ok());
        }

        let verify_member = |protected_subtree: bool| {
            let registry = BindingRegistry::new();
            let protected = declared_field(
                PROTECTED_FIELD,
                PROTECTED_PATH,
                PROTECTED_FACT.id(),
                DisclosurePolicy::OwnerSafeProjection,
            );
            let protected = if protected_subtree {
                protected.with_protected_subtree()
            } else {
                protected.with_protected_name()
            };
            let registration = registry.register_owner(owner(
                "guard",
                "guard",
                vec![
                    declared_field(
                        PARENT_FIELD,
                        PARENT_PATH,
                        PARENT_FACT.id(),
                        DisclosurePolicy::OwnerSafeProjection,
                    ),
                    protected,
                ],
            ));
            registration
                .register_fact(FactDeclaration::new(
                    PARENT_FACT,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    pure_compute,
                ))
                .unwrap();
            registration
                .register_fact(FactDeclaration::new(
                    PROTECTED_FACT,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    pure_compute,
                ))
                .unwrap();
            registration
                .register_presentation(
                    PresentationDeclaration::new(PARENT_KEY, "show selected members", [], [])
                        .with_member_selection(MemberSelection::Fields(&[(
                            "public",
                            MemberSelection::Scalar,
                        )])),
                )
                .unwrap();
            registry.verify()
        };
        assert!(verify_member(false).is_ok());
        assert!(verify_member(true).is_ok());
    }

    #[test]
    fn member_selection_is_hidden_masks_only_hidden_and_recursive_collections() {
        const HIDDEN: MemberSelection = MemberSelection::Hidden;
        const MASKED_MAP: MemberSelection = MemberSelection::Map(&MemberSelection::Hidden);
        const MASKED_ARRAY: MemberSelection =
            MemberSelection::Array(&MemberSelection::Map(&MemberSelection::Hidden));
        const FIELDS_WITH_HIDDEN: MemberSelection =
            MemberSelection::Fields(&[("secret", MemberSelection::Hidden)]);
        const MAP_OF_FIELDS: MemberSelection =
            MemberSelection::Map(&MemberSelection::Fields(&[(
                "secret",
                MemberSelection::Hidden,
            )]));

        assert!(HIDDEN.is_hidden());
        assert!(MASKED_MAP.is_hidden());
        assert!(MASKED_ARRAY.is_hidden());
        assert!(!MemberSelection::Scalar.is_hidden());
        assert!(!FIELDS_WITH_HIDDEN.is_hidden());
        assert!(!MAP_OF_FIELDS.is_hidden());
    }

    #[test]
    fn session_capture_uses_effective_snapshot_defaults_and_exact_reads() {
        let graph = default_session_graph();
        let defaults = graph
            .capture_session_settings(
                rcode_core::ConfigStore::new(ConfigDocument::new()).current(),
            )
            .unwrap();
        assert_eq!(defaults.len(), 1);
        assert_eq!(
            session_setting(&defaults, SESSION_PATH),
            Some(&ConfigValue::String("default".to_string()))
        );
        assert!(session_setting(&defaults, SESSION_SECRET_PATH).is_none());
        assert!(graph.session_settings_complete(&defaults));
        assert!(!graph.session_settings_complete(&ConfigDocument::new()));
        graph.validate_session_settings(&defaults).unwrap();

        let mut section = ConfigDocument::new();
        section.insert(
            "value".to_string(),
            ConfigValue::String("configured".to_string()),
        );
        let mut document = ConfigDocument::new();
        document.insert("session".to_string(), ConfigValue::Object(section));
        let captured = graph
            .capture_session_settings(rcode_core::ConfigStore::new(document).current())
            .unwrap();
        assert_eq!(
            session_setting(&captured, SESSION_PATH),
            Some(&ConfigValue::String("configured".to_string()))
        );
        graph.validate_session_settings(&captured).unwrap();
    }

    #[test]
    fn session_validation_distinguishes_missing_null_empty_and_preserves_unknown_paths() {
        let graph = default_session_graph();
        let mut document = ConfigDocument::new();
        document.insert(
            "unknown.path".to_string(),
            ConfigValue::String("unknown-canary".to_string()),
        );
        graph.validate_session_settings(&document).unwrap();
        assert!(session_setting(&document, SESSION_PATH).is_none());
        assert_eq!(
            document.get("unknown.path"),
            Some(&ConfigValue::String("unknown-canary".to_string()))
        );

        let key = encode_session_path(SESSION_PATH).unwrap();
        document.insert(key.clone(), ConfigValue::String(String::new()));
        graph.validate_session_settings(&document).unwrap();
        assert_eq!(
            session_setting(&document, SESSION_PATH),
            Some(&ConfigValue::String(String::new()))
        );

        let mut null_document = document.clone();
        null_document.insert(key.clone(), ConfigValue::Null);
        assert_eq!(
            session_setting(&null_document, SESSION_PATH),
            Some(&ConfigValue::Null)
        );
        let error = graph.validate_session_settings(&null_document).unwrap_err();
        assert!(error.to_string().contains("session.value"));

        let mut malformed = document.clone();
        malformed.insert(
            key,
            ConfigValue::Array(vec![ConfigValue::String(
                "malformed-secret-canary".to_string(),
            )]),
        );
        let error = graph.validate_session_settings(&malformed).unwrap_err();
        assert!(!error.to_string().contains("malformed-secret-canary"));
    }

    #[test]
    fn session_capture_failure_hides_owner_text_and_validates_encoded_values() {
        let build = |encode: SessionValueEncoder<String>,
                     validate: SessionValueValidator| {
            let registry = BindingRegistry::new();
            let registration = registry.register_owner(owner(
                "session",
                "session",
                vec![session_field_decl(
                    SESSION_FIELD,
                    SESSION_PATH,
                    SESSION_FINAL.id(),
                    None,
                    ApplyTiming::NewSession,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                )],
            ));
            registration
                .register_fact(FactDeclaration::new(
                    SESSION_FINAL,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    session_default_string_compute,
                ))
                .unwrap();
            registration
                .register_session_field(SESSION_FIELD, encode, validate)
                .unwrap();
            registry.verify().unwrap()
        };
        let empty = || {
            rcode_core::ConfigStore::new(ConfigDocument::new()).current()
        };

        let encoder_graph = build(encode_session_string_leaky, validate_session_string);
        let error = encoder_graph.capture_session_settings(empty()).unwrap_err();
        assert!(!error.to_string().contains("encoder-secret-canary"));

        let validator_graph = build(encode_session_string, validate_session_string_leaky);
        let error = validator_graph.capture_session_settings(empty()).unwrap_err();
        assert!(!error.to_string().contains("validator-secret-canary"));
    }

    #[test]
    fn session_missing_capture_skips_present_fields_with_failing_encoders() {
        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner(
            "session",
            "session",
            vec![session_field_decl(
                SESSION_FIELD,
                SESSION_PATH,
                SESSION_FINAL.id(),
                None,
                ApplyTiming::NewSession,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            )],
        ));
        registration
            .register_fact(FactDeclaration::new(
                SESSION_FINAL,
                ConfigResolutionContext::new(None),
                [],
                [],
                session_default_string_compute,
            ))
            .unwrap();
        registration
            .register_session_field(
                SESSION_FIELD,
                encode_session_string_leaky,
                validate_session_string_leaky,
            )
            .unwrap();
        let graph = registry.verify().unwrap();
        let snapshot = || {
            rcode_core::ConfigStore::new(ConfigDocument::new()).current()
        };

        let mut existing = ConfigDocument::new();
        existing.insert(
            encode_session_path(SESSION_PATH).unwrap(),
            ConfigValue::Null,
        );
        assert!(graph.session_settings_complete(&existing));
        let missing = graph
            .capture_missing_session_settings(snapshot(), &existing)
            .unwrap();
        assert!(missing.is_empty());

        assert!(!graph.session_settings_complete(&ConfigDocument::new()));
        let error = graph
            .capture_missing_session_settings(snapshot(), &ConfigDocument::new())
            .unwrap_err();
        assert!(!error.to_string().contains("encoder-secret-canary"));
        assert!(graph.capture_session_settings(snapshot()).is_err());
    }

    #[test]
    fn session_verification_requires_exact_safe_registration() {
        let verify = |field: FieldDeclaration,
                      fact: Option<FactDeclaration<String>>,
                      register: bool|
         -> Result<BindingGraph, BindingGraphError> {
            let registry = BindingRegistry::new();
            let registration = registry.register_owner(owner("session", "session", vec![field]));
            if let Some(fact) = fact {
                registration.register_fact(fact).unwrap();
            }
            if register {
                registration
                    .register_session_field(
                        SESSION_FIELD,
                        encode_session_string,
                        validate_session_string,
                    )
                    .unwrap();
            }
            registry.verify()
        };
        let ordinary_final = || {
            FactDeclaration::new(
                SESSION_FINAL,
                ConfigResolutionContext::new(None),
                [],
                [],
                session_default_string_compute,
            )
        };
        let field = |apply: ApplyTiming,
                     disclosure: DisclosurePolicy,
                     sensitivity: PersistenceSensitivity| {
            session_field_decl(
                SESSION_FIELD,
                SESSION_PATH,
                SESSION_FINAL.id(),
                None,
                apply,
                disclosure,
                sensitivity,
            )
        };

        let missing = verify(
            field(
                ApplyTiming::NewSession,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            Some(ordinary_final()),
            false,
        )
        .err()
        .expect("missing session projection must fail");
        assert_eq!(missing.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(missing.ids().contains(&"session.value".to_string()));

        let immediate = verify(
            field(
                ApplyTiming::Immediate,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            ),
            Some(ordinary_final()),
            true,
        )
        .err()
        .expect("immediate field session registration must fail");
        assert_eq!(immediate.kind(), BindingGraphErrorKind::InvalidDeclaration);

        for sensitivity in [
            PersistenceSensitivity::Sensitive,
            PersistenceSensitivity::Credential,
        ] {
            let error = verify(
                field(
                    ApplyTiming::NewSession,
                    DisclosurePolicy::OwnerSafeProjection,
                    sensitivity,
                ),
                Some(ordinary_final()),
                true,
            )
            .err()
            .expect("sensitive session field must fail");
            assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        }
        for field in [
            field(
                ApplyTiming::NewSession,
                DisclosurePolicy::Withhold,
                PersistenceSensitivity::Ordinary,
            ),
            field(
                ApplyTiming::NewSession,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            )
            .with_protected_name(),
        ] {
            assert!(verify(field, Some(ordinary_final()), true).is_ok());
        }

        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner(
            "session",
            "session",
            vec![field(
                ApplyTiming::NewSession,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            )],
        ));
        registration.register_fact(ordinary_final()).unwrap();
        registration
            .register_session_field(SESSION_FIELD, encode_session_string, validate_session_string)
            .unwrap();
        registration
            .register_session_field(SESSION_FIELD, encode_session_string, validate_session_string)
            .unwrap();
        assert_eq!(
            registry.verify().err().expect("duplicate session registration must fail").kind(),
            BindingGraphErrorKind::InvalidDeclaration
        );

        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner(
            "session",
            "session",
            vec![session_field_decl(
                SESSION_FIELD,
                SESSION_PATH,
                SESSION_NUMBER_FINAL.id(),
                None,
                ApplyTiming::NewSession,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            )],
        ));
        registration
            .register_fact(FactDeclaration::new(
                SESSION_NUMBER_FINAL,
                ConfigResolutionContext::new(None),
                [],
                [],
                pure_compute,
            ))
            .unwrap();
        registration
            .register_session_field(SESSION_FIELD, encode_session_string, validate_session_string)
            .unwrap();
        assert_eq!(
            registry.verify().err().expect("encoder type mismatch must fail").kind(),
            BindingGraphErrorKind::TypeMismatch
        );
    }

    #[test]
    fn session_verification_rejects_unsafe_dependency_closure_across_owners() {
        let direct = |dependency: FieldDeclaration| -> Result<BindingGraph, BindingGraphError> {
            let registry = BindingRegistry::new();
            let registration = registry.register_owner(owner(
                "session",
                "session",
                vec![
                    session_field_decl(
                        SESSION_FIELD,
                        SESSION_PATH,
                        SESSION_FINAL.id(),
                        None,
                        ApplyTiming::NewSession,
                        DisclosurePolicy::OwnerSafeProjection,
                        PersistenceSensitivity::Ordinary,
                    ),
                    dependency,
                ],
            ));
            registration
                .register_fact(FactDeclaration::new(
                    SESSION_SECRET_FACT,
                    ConfigResolutionContext::new(None),
                    [SESSION_SECRET_FIELD],
                    [],
                    session_secret_string_compute,
                ))
                .unwrap();
            registration
                .register_fact(FactDeclaration::new(
                    SESSION_FINAL,
                    ConfigResolutionContext::new(None),
                    [SESSION_SECRET_FIELD],
                    [],
                    session_secret_string_compute,
                ))
                .unwrap();
            registration
                .register_session_field(SESSION_FIELD, encode_session_string, validate_session_string)
                .unwrap();
            registry.verify()
        };
        let dependency = |disclosure: DisclosurePolicy,
                          sensitivity: PersistenceSensitivity| {
            session_field_decl(
                SESSION_SECRET_FIELD,
                SESSION_SECRET_PATH,
                SESSION_SECRET_FACT.id(),
                None,
                ApplyTiming::Immediate,
                disclosure,
                sensitivity,
            )
        };

        let sensitive = direct(dependency(
            DisclosurePolicy::OwnerSafeProjection,
            PersistenceSensitivity::Sensitive,
        ))
        .err()
        .expect("sensitive dependency must fail");
        assert_eq!(sensitive.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(sensitive.ids().contains(&"session.secret".to_string()));

        let withheld = direct(dependency(
            DisclosurePolicy::Withhold,
            PersistenceSensitivity::Ordinary,
        ));
        assert!(withheld.is_ok());

        let safe = direct(dependency(
            DisclosurePolicy::OwnerSafeProjection,
            PersistenceSensitivity::Ordinary,
        ));
        assert!(safe.is_ok());

        let transitive = |sensitivity: PersistenceSensitivity| -> Result<BindingGraph, BindingGraphError> {
            let registry = BindingRegistry::new();
            let session_owner = registry.register_owner(owner(
                "session",
                "session",
                vec![session_field_decl(
                    SESSION_FIELD,
                    SESSION_PATH,
                    SESSION_FINAL.id(),
                    None,
                    ApplyTiming::NewSession,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                )],
            ));
            let secret_owner = registry.register_owner(owner(
                "first",
                "other",
                vec![session_field_decl(
                    SESSION_SECRET_FIELD,
                    FieldPath::new(&["other", "secret"]),
                    SESSION_SECRET_FACT.id(),
                    None,
                    ApplyTiming::Immediate,
                    DisclosurePolicy::OwnerSafeProjection,
                    sensitivity,
                )],
            ));
            session_owner
                .register_fact(FactDeclaration::new(
                    SESSION_FINAL,
                    ConfigResolutionContext::new(None),
                    [],
                    [InputDeclaration::required(SESSION_SECRET_FACT)],
                    session_input_string_compute,
                ))
                .unwrap();
            secret_owner
                .register_fact(FactDeclaration::new(
                    SESSION_SECRET_FACT,
                    ConfigResolutionContext::new(None),
                    [SESSION_SECRET_FIELD],
                    [],
                    session_secret_string_compute,
                ))
                .unwrap();
            session_owner
                .register_session_field(SESSION_FIELD, encode_session_string, validate_session_string)
                .unwrap();
            registry.verify()
        };

        let rejected = transitive(PersistenceSensitivity::Credential)
            .err()
            .expect("credential dependency must fail");
        assert_eq!(rejected.kind(), BindingGraphErrorKind::InvalidDeclaration);
        assert!(rejected.ids().contains(&"other.secret".to_string()));
        assert!(transitive(PersistenceSensitivity::Ordinary).is_ok());
    }

    #[test]
    fn session_paths_encode_segments_without_collisions() {
        const LEFT_FIELD: FieldKey = FieldKey::new("left");
        const LEFT_PATH: FieldPath = FieldPath::new(&["session", "a.b"]);
        const LEFT_FACT: FactKey<String> = FactKey::new("test.session.left");
        const RIGHT_FIELD: FieldKey = FieldKey::new("right");
        const RIGHT_PATH: FieldPath = FieldPath::new(&["session", "a", "b"]);
        const RIGHT_FACT: FactKey<String> = FactKey::new("test.session.right");
        const PERCENT_FIELD: FieldKey = FieldKey::new("percent");
        const PERCENT_PATH: FieldPath = FieldPath::new(&["session", "a%2Eb"]);
        const PERCENT_FACT: FactKey<String> = FactKey::new("test.session.percent");

        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner(
            "session",
            "session",
            vec![
                session_field_decl(
                    LEFT_FIELD,
                    LEFT_PATH,
                    LEFT_FACT.id(),
                    None,
                    ApplyTiming::NewSession,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                ),
                session_field_decl(
                    RIGHT_FIELD,
                    RIGHT_PATH,
                    RIGHT_FACT.id(),
                    None,
                    ApplyTiming::NewSession,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                ),
                session_field_decl(
                    PERCENT_FIELD,
                    PERCENT_PATH,
                    PERCENT_FACT.id(),
                    None,
                    ApplyTiming::NewSession,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                ),
            ],
        ));
        let facts: [(FactKey<String>, Compute<String>); 3] = [
            (LEFT_FACT, session_left_compute),
            (RIGHT_FACT, session_right_compute),
            (PERCENT_FACT, session_percent_compute),
        ];
        for (fact, compute) in facts {
            registration
                .register_fact(FactDeclaration::new(
                    fact,
                    ConfigResolutionContext::new(None),
                    [],
                    [],
                    compute,
                ))
                .unwrap();
        }
        for field in [LEFT_FIELD, RIGHT_FIELD, PERCENT_FIELD] {
            registration
                .register_session_field(field, encode_session_string, validate_session_string)
                .unwrap();
        }
        let graph = registry.verify().unwrap();
        let document = graph
            .capture_session_settings(
                rcode_core::ConfigStore::new(ConfigDocument::new()).current(),
            )
            .unwrap();
        let keys: BTreeSet<&str> = document.keys().map(String::as_str).collect();
        let expected: BTreeSet<&str> =
            ["session.a%2Eb", "session.a.b", "session.a%252Eb"]
                .into_iter()
                .collect();
        assert_eq!(keys, expected);
        assert_eq!(
            session_setting(&document, LEFT_PATH),
            Some(&ConfigValue::String("left".to_string()))
        );
        assert_eq!(
            session_setting(&document, RIGHT_PATH),
            Some(&ConfigValue::String("right".to_string()))
        );
        assert_eq!(
            session_setting(&document, PERCENT_PATH),
            Some(&ConfigValue::String("percent".to_string()))
        );
        assert!(session_setting(
            &document,
            FieldPath::new(&["session", "a", "c"])
        )
        .is_none());
        graph.validate_session_settings(&document).unwrap();
    }

    #[test]
    fn session_selection_capture_passes_selection_only_to_selected_projection() {
        let graph = selection_session_graph();
        let snapshot = || rcode_core::ConfigStore::new(ConfigDocument::new()).current();

        let normal = graph.capture_session_settings(snapshot()).unwrap();
        assert_eq!(
            session_setting(&normal, SESSION_PATH),
            Some(&ConfigValue::String("default".to_string()))
        );
        assert_eq!(
            session_setting(&normal, SELECTION_PATH),
            Some(&ConfigValue::Null)
        );
        assert_eq!(
            session_setting(&normal, OTHER_SELECTION_PATH),
            Some(&ConfigValue::Null)
        );
        assert!(graph.session_settings_complete(&normal));
        graph.validate_session_settings(&normal).unwrap();

        let selected = graph
            .capture_session_settings_with_selection(
                snapshot(),
                SELECTION_PATH,
                "worker",
            )
            .unwrap();
        assert_eq!(
            session_setting(&selected, SESSION_PATH),
            Some(&ConfigValue::String("default".to_string()))
        );
        assert_eq!(
            session_setting(&selected, SELECTION_PATH),
            Some(&ConfigValue::String("roles:worker".to_string()))
        );
        assert_eq!(
            session_setting(&selected, OTHER_SELECTION_PATH),
            Some(&ConfigValue::Null)
        );
        assert!(graph.session_settings_complete(&selected));
        graph.validate_session_settings(&selected).unwrap();
    }

    #[test]
    fn session_selection_missing_capture_encodes_absence_and_skips_present() {
        let graph = selection_session_graph();
        let snapshot = || rcode_core::ConfigStore::new(ConfigDocument::new()).current();

        let mut existing = ConfigDocument::new();
        existing.insert(
            encode_session_path(SELECTION_PATH).unwrap(),
            ConfigValue::String("kept".to_string()),
        );
        existing.insert(
            encode_session_path(OTHER_SELECTION_PATH).unwrap(),
            ConfigValue::Null,
        );
        let missing = graph
            .capture_missing_session_settings(snapshot(), &existing)
            .unwrap();
        assert_eq!(missing.len(), 1);
        assert_eq!(
            session_setting(&missing, SESSION_PATH),
            Some(&ConfigValue::String("default".to_string()))
        );
        assert!(session_setting(&missing, SELECTION_PATH).is_none());
        assert!(session_setting(&missing, OTHER_SELECTION_PATH).is_none());
        graph.validate_session_settings(&existing).unwrap();

        let leaky = selection_session_graph_with(encode_session_selection_leaky);
        let mut complete = ConfigDocument::new();
        for path in [SESSION_PATH, SELECTION_PATH, OTHER_SELECTION_PATH] {
            complete.insert(encode_session_path(path).unwrap(), ConfigValue::Null);
        }
        assert!(leaky.session_settings_complete(&complete));
        assert!(leaky
            .capture_missing_session_settings(snapshot(), &complete)
            .unwrap()
            .is_empty());
        let error = leaky
            .capture_missing_session_settings(snapshot(), &ConfigDocument::new())
            .unwrap_err();
        assert!(!error.to_string().contains("selection-encoder-secret-canary"));
        assert!(leaky.capture_session_settings(snapshot()).is_err());
    }

    #[test]
    fn session_selection_capture_rejects_unknown_and_invalid_atomically() {
        let graph = selection_session_graph_with(encode_session_selection_rejecting);
        let snapshot = || rcode_core::ConfigStore::new(ConfigDocument::new()).current();

        let unknown = FieldPath::new(&["session", "unknown"]);
        assert!(graph
            .capture_session_settings_with_selection(snapshot(), unknown, "worker")
            .is_err());
        assert!(graph
            .capture_session_settings_with_selection(snapshot(), SESSION_PATH, "worker")
            .is_err());
        let invalid_path = FieldPath::new(&["session", ""]);
        assert!(graph
            .capture_session_settings_with_selection(snapshot(), invalid_path, "worker")
            .is_err());
        let error = graph
            .capture_session_settings_with_selection(snapshot(), SELECTION_PATH, "invalid")
            .unwrap_err();
        assert!(!error.to_string().contains("selection-encoder-secret-canary"));
        assert!(graph
            .capture_session_settings_with_selection(snapshot(), SELECTION_PATH, "worker")
            .is_ok());
    }

    #[test]
    fn session_selection_verification_requires_live_safe_distinct_registration() {
        fn always_equal(_: &ConfigDocument, _: &ConfigDocument, _: &ConfigPath) -> CoreResult<bool> {
            Ok(true)
        }
        let verify = |field: FieldDeclaration,
                      fact: Option<FactDeclaration<String>>,
                      register_field: bool,
                      register_selection: bool|
         -> Result<BindingGraph, BindingGraphError> {
            let registry = BindingRegistry::new();
            let registration = registry.register_owner(owner("session", "session", vec![field]));
            if let Some(fact) = fact {
                registration.register_fact(fact).unwrap();
            }
            if register_field {
                registration
                    .register_session_field(
                        SELECTION_FIELD,
                        encode_session_string,
                        validate_session_string,
                    )
                    .unwrap();
            }
            if register_selection {
                registration
                    .register_session_selection(
                        SELECTION_FIELD,
                        encode_session_selection,
                        validate_session_selection,
                    )
                    .unwrap();
            }
            registry.verify()
        };
        let fact = || {
            FactDeclaration::new(
                SELECTION_FINAL,
                ConfigResolutionContext::new(None),
                [],
                [],
                session_roles_compute,
            )
        };
        let field = |apply: ApplyTiming,
                     sensitivity: PersistenceSensitivity,
                     restart: Option<RestartDeclaration>| {
            FieldDeclaration::new(
                SELECTION_FIELD,
                SELECTION_PATH,
                SELECTION_FINAL.id(),
                None,
                FieldAbsent::Required,
                FieldNull::Reject,
                apply,
                restart,
                DisclosurePolicy::OwnerSafeProjection,
                sensitivity,
            )
        };

        assert!(verify(
            field(ApplyTiming::NextTurn, PersistenceSensitivity::Ordinary, None),
            Some(fact()),
            false,
            true,
        )
        .is_ok());
        let new_session = verify(
            field(
                ApplyTiming::NewSession,
                PersistenceSensitivity::Ordinary,
                None,
            ),
            Some(fact()),
            false,
            true,
        )
        .err()
        .expect("selection on NewSession field must fail");
        assert_eq!(new_session.kind(), BindingGraphErrorKind::InvalidDeclaration);
        for sensitivity in [
            PersistenceSensitivity::Sensitive,
            PersistenceSensitivity::Credential,
        ] {
            let error = verify(
                field(ApplyTiming::NextTurn, sensitivity, None),
                Some(fact()),
                false,
                true,
            )
            .err()
            .expect("sensitive selection field must fail");
            assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
        }
        assert!(verify(
            field(
                ApplyTiming::Restart,
                PersistenceSensitivity::Ordinary,
                Some(RestartDeclaration {
                    path: SELECTION_PATH,
                    comparator_id: "session.selection.restart",
                    comparator: always_equal,
                }),
            ),
            Some(fact()),
            false,
            true,
        )
        .is_ok());
        let conflict = verify(
            field(ApplyTiming::NextTurn, PersistenceSensitivity::Ordinary, None),
            Some(fact()),
            true,
            true,
        )
        .err()
        .expect("conflicting field and selection registration must fail");
        assert_eq!(conflict.kind(), BindingGraphErrorKind::InvalidDeclaration);

        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner(
            "session",
            "session",
            vec![field(
                ApplyTiming::NextTurn,
                PersistenceSensitivity::Ordinary,
                None,
            )],
        ));
        registration.register_fact(fact()).unwrap();
        registration
            .register_session_selection(
                SELECTION_FIELD,
                encode_session_selection,
                validate_session_selection,
            )
            .unwrap();
        registration
            .register_session_selection(
                SELECTION_FIELD,
                encode_session_selection,
                validate_session_selection,
            )
            .unwrap();
        assert_eq!(
            registry
                .verify()
                .err()
                .expect("duplicate selection registration must fail")
                .kind(),
            BindingGraphErrorKind::InvalidDeclaration
        );

        let registry = BindingRegistry::new();
        let registration = registry.register_owner(owner(
            "session",
            "session",
            vec![FieldDeclaration::new(
                SELECTION_FIELD,
                SELECTION_PATH,
                SESSION_NUMBER_FINAL.id(),
                None,
                FieldAbsent::Required,
                FieldNull::Reject,
                ApplyTiming::NextTurn,
                None,
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            )],
        ));
        registration
            .register_fact(FactDeclaration::new(
                SESSION_NUMBER_FINAL,
                ConfigResolutionContext::new(None),
                [],
                [],
                pure_compute,
            ))
            .unwrap();
        registration
            .register_session_selection(
                SELECTION_FIELD,
                encode_session_selection,
                validate_session_selection,
            )
            .unwrap();
        assert_eq!(
            registry
                .verify()
                .err()
                .expect("selection encoder type mismatch must fail")
                .kind(),
            BindingGraphErrorKind::TypeMismatch
        );
    }

    #[test]
    fn session_selection_verification_validates_full_dependency_closure() {
        let verify = |dependency_sensitivity: PersistenceSensitivity|
         -> Result<BindingGraph, BindingGraphError> {
            let registry = BindingRegistry::new();
            let registration = registry.register_owner(owner(
                "session",
                "session",
                vec![
                    live_selection_field(SELECTION_FIELD, SELECTION_PATH, SELECTION_FINAL.id()),
                    session_field_decl(
                        SESSION_SECRET_FIELD,
                        SESSION_SECRET_PATH,
                        SESSION_SECRET_FACT.id(),
                        None,
                        ApplyTiming::Immediate,
                        DisclosurePolicy::OwnerSafeProjection,
                        dependency_sensitivity,
                    ),
                ],
            ));
            registration
                .register_fact(FactDeclaration::new(
                    SESSION_SECRET_FACT,
                    ConfigResolutionContext::new(None),
                    [SESSION_SECRET_FIELD],
                    [],
                    session_secret_string_compute,
                ))
                .unwrap();
            registration
                .register_fact(FactDeclaration::new(
                    SELECTION_FINAL,
                    ConfigResolutionContext::new(None),
                    [],
                    [InputDeclaration::required(SESSION_SECRET_FACT)],
                    session_input_string_compute,
                ))
                .unwrap();
            registration
                .register_session_selection(
                    SELECTION_FIELD,
                    encode_session_selection,
                    validate_session_selection,
                )
                .unwrap();
            registry.verify()
        };

        for sensitivity in [
            PersistenceSensitivity::Sensitive,
            PersistenceSensitivity::Credential,
        ] {
            let error = verify(sensitivity)
                .err()
                .expect("unsafe selection dependency must fail");
            assert_eq!(error.kind(), BindingGraphErrorKind::InvalidDeclaration);
            assert!(error.ids().contains(&"session.secret".to_string()));
        }
        assert!(verify(PersistenceSensitivity::Ordinary).is_ok());
    }
}


fn section_absent_id_is_empty(policy: SectionAbsent) -> bool {
    matches!(policy, SectionAbsent::OwnerSpecific(id) if id.is_empty())
}

fn section_null_id_is_empty(policy: SectionNull) -> bool {
    matches!(policy, SectionNull::OwnerSpecific(id) if id.is_empty())
}

fn partial_section_id_is_empty(policy: PartialSection) -> bool {
    matches!(policy, PartialSection::OwnerSpecific(id) if id.is_empty())
}

fn unknown_fields_id_is_empty(policy: UnknownFields) -> bool {
    matches!(policy, UnknownFields::OwnerSpecific(id) if id.is_empty())
}

fn field_absent_id_is_empty(policy: FieldAbsent) -> bool {
    matches!(policy, FieldAbsent::OwnerSpecific(id) if id.is_empty())
}

fn field_null_id_is_empty(policy: FieldNull) -> bool {
    matches!(policy, FieldNull::OwnerSpecific(id) if id.is_empty())
}


fn namespace_is_valid(namespace: &str) -> bool {
    !namespace.is_empty() && namespace.split('.').all(|segment| !segment.is_empty())
}
fn presentation_description_is_valid(description: &str) -> bool {
    !description.trim().is_empty()
        && !description.chars().any(|character| {
            character.is_control() || matches!(character, '\u{2028}' | '\u{2029}')
        })
}

const PRESENTATION_GUIDE_MAX_SCALARS: usize = 8_000;

fn presentation_guide_is_valid(guide: &str) -> bool {
    !guide.trim().is_empty()
        && guide.chars().count() <= PRESENTATION_GUIDE_MAX_SCALARS
        && !guide
            .chars()
            .any(|character| character.is_control() && !matches!(character, '\n' | '\t'))
}

fn member_selection_is_valid(selection: MemberSelection) -> bool {
    match selection {
        MemberSelection::Scalar | MemberSelection::Hidden => true,
        MemberSelection::Fields(fields) => {
            !fields.is_empty()
                && fields.iter().enumerate().all(|(index, (name, child))| {
                    !name.is_empty()
                        && !fields[..index]
                            .iter()
                            .any(|(earlier, _)| earlier == name)
                        && member_selection_is_valid(*child)
                })
        }
        MemberSelection::Map(child) | MemberSelection::Array(child) => {
            member_selection_is_valid(*child)
        }
    }
}

fn member_selection_contains_hidden(selection: MemberSelection) -> bool {
    match selection {
        MemberSelection::Hidden => true,
        MemberSelection::Scalar => false,
        MemberSelection::Fields(fields) => fields
            .iter()
            .any(|(_, child)| member_selection_contains_hidden(*child)),
        MemberSelection::Map(child) | MemberSelection::Array(child) => {
            member_selection_contains_hidden(*child)
        }
    }
}

fn member_selection_reaches(selection: MemberSelection, segments: &[&str]) -> bool {
    match selection {
        MemberSelection::Scalar | MemberSelection::Hidden => true,
        MemberSelection::Fields(fields) => {
            if segments.is_empty() {
                return true;
            }
            fields.iter().any(|(name, child)| {
                *name == segments[0] && member_selection_reaches(*child, &segments[1..])
            })
        }
        MemberSelection::Map(child) | MemberSelection::Array(child) => {
            if segments.is_empty() {
                return true;
            }
            member_selection_reaches(*child, &segments[1..])
        }
    }
}

fn member_selection_hidden_reaches(selection: MemberSelection, segments: &[&str]) -> bool {
    match selection {
        MemberSelection::Hidden => true,
        MemberSelection::Scalar => false,
        MemberSelection::Fields(fields) => {
            if segments.is_empty() {
                return false;
            }
            fields.iter().any(|(name, child)| {
                *name == segments[0]
                    && member_selection_hidden_reaches(*child, &segments[1..])
            })
        }
        MemberSelection::Map(child) | MemberSelection::Array(child) => {
            if segments.is_empty() {
                return false;
            }
            member_selection_hidden_reaches(*child, &segments[1..])
        }
    }
}

fn field_is_independently_hidden(field: &FieldDeclaration) -> bool {
    field.disclosure == DisclosurePolicy::Withhold
        || field.protected_name
        || field.protected_subtree
}

fn field_path_is_independently_protected(owners: &[OwnerRecord], path: FieldPath) -> bool {
    let segments = path.segments();
    owners.iter().any(|owner| {
        owner.declaration.fields.iter().any(|field| {
            (field.protected_subtree && segments.starts_with(field.path.segments()))
                || (field.protected_name && field.path == path)
        })
    })
}

fn field_path_overlaps_independently_protected(
    owners: &[OwnerRecord],
    path: FieldPath,
) -> Option<FieldPath> {
    let segments = path.segments();
    for owner in owners {
        for field in &owner.declaration.fields {
            if !field_is_independently_hidden(field) {
                continue;
            }
            let protected_segments = field.path.segments();
            if segments.starts_with(protected_segments)
                || protected_segments.starts_with(segments)
            {
                return Some(field.path);
            }
        }
    }
    None
}

fn field_has_withheld_ancestor(owners: &[OwnerRecord], field: &FieldDeclaration) -> bool {
    let segments = field.path.segments();
    owners.iter().any(|owner| {
        owner.declaration.fields.iter().any(|candidate| {
            candidate.disclosure == DisclosurePolicy::Withhold
                && candidate.path.segments().len() < segments.len()
                && segments.starts_with(candidate.path.segments())
        })
    })
}

fn presentation_only_public_descendant(
    owners: &[OwnerRecord],
    field: &FieldDeclaration,
) -> bool {
    field.disclosure != DisclosurePolicy::Withhold && field_has_withheld_ancestor(owners, field)
}

fn member_only_presentation_target(
    presentation: &PresentationDeclaration,
    target: &FieldDeclaration,
) -> bool {
    presentation.member_selection.is_some()
        && !field_is_independently_hidden(target)
        && presentation.fact_roots.is_empty()
        && presentation.field_roots.iter().all(|root| *root == target.key)
}

fn input_syntax_is_valid(syntax: InputSyntax) -> bool {
    fn rule(rule: Option<&str>) -> bool {
        rule.is_none_or(presentation_description_is_valid)
    }
    fn decimal(text: &str) -> Option<f64> {
        let bytes = text.as_bytes();
        let mut i = usize::from(bytes.first() == Some(&b'-'));
        if bytes.get(i) == Some(&b'0') {
            i += 1;
            if bytes.get(i).is_some_and(u8::is_ascii_digit) { return None; }
        } else {
            let start = i;
            while bytes.get(i).is_some_and(u8::is_ascii_digit) { i += 1; }
            if i == start { return None; }
        }
        if bytes.get(i) == Some(&b'.') {
            i += 1;
            let start = i;
            while bytes.get(i).is_some_and(u8::is_ascii_digit) { i += 1; }
            if i == start { return None; }
        }
        if matches!(bytes.get(i), Some(b'e' | b'E')) {
            i += 1;
            if matches!(bytes.get(i), Some(b'+' | b'-')) { i += 1; }
            let start = i;
            while bytes.get(i).is_some_and(u8::is_ascii_digit) { i += 1; }
            if i == start { return None; }
        }
        if i != bytes.len() { return None; }
        text.parse::<f64>().ok().filter(|value| value.is_finite())
    }
    fn walk(syntax: InputSyntax, root: bool, path: &mut BTreeSet<usize>) -> bool {
        let address = match syntax {
            InputSyntax::Array(node) => Some(node as *const ArraySyntax as usize),
            InputSyntax::Map(node) => Some(node as *const MapSyntax as usize),
            InputSyntax::Object(node) => Some(node as *const ObjectSyntax as usize),
            InputSyntax::OneOf(node) => Some(node as *const OneOfSyntax as usize),
            _ => None,
        };
        if address.is_some_and(|address| !path.insert(address)) { return false; }
        let valid = match syntax {
            InputSyntax::Bool | InputSyntax::String | InputSyntax::BoolArray | InputSyntax::StringArray => true,
            InputSyntax::Enum(choices) | InputSyntax::EnumArray(choices) => {
                !choices.is_empty() && choices.iter().enumerate().all(|(i, choice)| {
                    presentation_description_is_valid(choice) && !choices[..i].contains(choice)
                })
            }
            InputSyntax::ConstrainedString(text)
            | InputSyntax::SuggestedString { rule: text, .. } => {
                presentation_description_is_valid(text)
            }
            InputSyntax::Integer(node) => rule(node.rule) && node.min.zip(node.max).is_none_or(|(a, b)| a <= b),
            InputSyntax::Float(node) => {
                let min = node.min.map(decimal);
                let max = node.max.map(decimal);
                rule(node.rule) && min.is_none_or(|v| v.is_some()) && max.is_none_or(|v| v.is_some())
                    && min.flatten().zip(max.flatten()).is_none_or(|(a, b)| a <= b)
            }
            InputSyntax::Array(node) => rule(node.rule)
                && node.min_items.zip(node.max_items).is_none_or(|(a, b)| a <= b)
                && walk(node.items, false, path),
            InputSyntax::Map(node) => rule(node.rule) && rule(node.key.rule)
                && (root || node.key_completion == MapKeyCompletion::None)
                && walk(node.value, false, path),
            InputSyntax::Object(node) => rule(node.rule)
                && !unknown_fields_id_is_empty(node.unknown_fields)
                && match node.unknown_fields {
                    UnknownFields::OwnerSpecific(text) => presentation_description_is_valid(text),
                    _ => true,
                }
                && node.fields.iter().enumerate().all(|(i, field)| {
                    presentation_description_is_valid(field.name)
                        && !node.fields[..i].iter().any(|earlier| earlier.name == field.name)
                        && walk(field.syntax, false, path)
                }),
            InputSyntax::OneOf(node) => rule(node.rule) && !node.alternatives.is_empty()
                && node.alternatives.iter().all(|child| walk(*child, false, path)),
        };
        if let Some(address) = address { path.remove(&address); }
        valid
    }
    walk(syntax, true, &mut BTreeSet::new())
}

fn syntax_matches_selection(syntax: InputSyntax, selection: Option<&MemberSelection>) -> bool {
    let Some(selection) = selection else { return true; };
    if let InputSyntax::OneOf(node) = syntax {
        return node.alternatives.iter().all(|child| syntax_matches_selection(*child, Some(selection)));
    }
    match (syntax, selection) {
        (_, MemberSelection::Hidden) => false,
        (InputSyntax::Object(node), MemberSelection::Fields(fields)) => node.fields.iter().all(|field| {
            fields.iter().find(|(name, _)| *name == field.name)
                .is_some_and(|(_, child)| syntax_matches_selection(field.syntax, Some(child)))
        }),
        (InputSyntax::Map(node), MemberSelection::Map(child)) => syntax_matches_selection(node.value, Some(child)),
        (InputSyntax::Array(node), MemberSelection::Array(child)) => syntax_matches_selection(node.items, Some(child)),
        (InputSyntax::BoolArray | InputSyntax::StringArray | InputSyntax::EnumArray(_), MemberSelection::Array(child)) => {
            matches!(**child, MemberSelection::Scalar)
        }
        (InputSyntax::Bool | InputSyntax::String | InputSyntax::Enum(_) | InputSyntax::ConstrainedString(_)
            | InputSyntax::SuggestedString { .. }
            | InputSyntax::Integer(_) | InputSyntax::Float(_), MemberSelection::Scalar) => true,
        _ => false,
    }
}

fn syntax_reaches(syntax: InputSyntax, segments: &[&str]) -> bool {
    if segments.is_empty() { return true; }
    match syntax {
        InputSyntax::Object(node) => node.fields.iter().any(|field| {
            field.name == segments[0] && syntax_reaches(field.syntax, &segments[1..])
        }),
        InputSyntax::Map(node) => syntax_reaches(node.value, &segments[1..]),
        InputSyntax::Array(node) => syntax_reaches(node.items, segments),
        InputSyntax::OneOf(node) => node.alternatives.iter().any(|child| syntax_reaches(*child, segments)),
        _ => true,
    }
}

fn path_is_in_namespace(path: FieldPath, namespace: &str) -> bool {
    if !namespace_is_valid(namespace) {
        return false;
    }
    let mut path_segments = path.segments().iter();
    namespace.split('.').all(|namespace_segment| {
        path_segments.next().is_some_and(|path_segment| *path_segment == namespace_segment)
    })
}

fn issue(issues: &mut BTreeSet<GraphIssue>, kind: BindingGraphErrorKind, ids: impl IntoIterator<Item = String>) {
    issues.insert(GraphIssue::new(kind, ids));
}

fn encode_session_path(path: FieldPath) -> Option<String> {
    if !path.is_valid() {
        return None;
    }
    const HEX: &[u8; 16] = b"0123456789ABCDEF";
    let mut key = String::new();
    for (index, segment) in path.segments().iter().enumerate() {
        if index > 0 {
            key.push('.');
        }
        for byte in segment.as_bytes() {
            if byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-') {
                key.push(*byte as char);
            } else {
                key.push('%');
                key.push(HEX[(byte >> 4) as usize] as char);
                key.push(HEX[(byte & 0x0f) as usize] as char);
            }
        }
    }
    Some(key)
}

fn invalid_session_setting(path: FieldPath) -> CoreError {
    CoreError::Config(format!("invalid session setting '{}'", path.display_id()))
}

fn invalid_session_selection(path: FieldPath) -> CoreError {
    CoreError::Config(format!("invalid session selection '{}'", path.display_id()))
}

fn lock_recover<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}
