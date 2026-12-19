use crate::{
    ApplyTiming, BindingGraph, DeclaredField, FactKey, FieldPath, OwnerEvaluation,
    OwnerRegistration, PresentationKey, PresentationMetadata,
};
use rcode_core::{
    ConfigPath, ConfigSnapshot, CoreError, CoreResult, HookErrorPolicy, HookKey, HookOutcome,
    Scope,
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

/// Owner-projected text. Rendering is intentionally limited to `as_str` (`CQC-API-02`).
#[derive(Clone, PartialEq, Eq)]
pub struct SafeDisplayValue(String);

impl SafeDisplayValue {
    /// Wraps only text already made safe by its owner (`CQC-API-02`).
    pub fn from_owner_projection(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    /// Returns the owner-projected display text (`CQC-API-02`).
    pub fn as_str(&self) -> &str {
        &self.0
    }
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
    pub session_override: bool,
    pub agent_override: bool,
}

/// A fail-closed value disclosure (`CQC-API-02`, `CQC-ACC-08`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disclosure<T> {
    Known(T),
    Withheld,
}

/// One complete, safe projection for an exact registered key (`CQC-API-02`).
pub struct PresentationRow {
    pub key: PresentationKey,
    pub default: Disclosure<Option<SafeDisplayValue>>,
    pub effective: Disclosure<SafeDisplayValue>,
    pub apply: Disclosure<ApplyTiming>,
    pub pending: Disclosure<bool>,
    pub source: Disclosure<SourceFlags>,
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

/// Source and pending evidence supplied for one view; unbound evidence is never disclosable (`CQC-API-02`, `CQC-ACC-08`).
pub struct EvidenceSet {
    field_sources: Vec<FieldSourceEvidence>,
    pending_observation: Option<PendingObservation>,
    required_fields: Vec<FieldPath>,
    source_complete: bool,
    pending_value: Disclosure<bool>,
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
        }
    }

    /// Returns flags only for a field in the complete verified closure (`CQC-ACC-08`).
    pub fn source(&self, field: &DeclaredField) -> Disclosure<SourceFlags> {
        self.source_path(field.path())
    }

    /// Returns pending only when all evidence is complete and exact-view-bound (`CQC-ACC-08`).
    pub fn pending(&self) -> Disclosure<bool> {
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
            combined.built_in_default |= source.built_in_default;
            combined.preset_default |= source.preset_default;
            combined.file |= source.file;
            combined.preset_override |= source.preset_override;
            combined.environment_override |= source.environment_override;
            combined.extension_override |= source.extension_override;
            combined.temporary_overlay |= source.temporary_overlay;
            combined.session_override |= source.session_override;
            combined.agent_override |= source.agent_override;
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
        let source_complete = required_fields.is_empty()
            || (exact_evidence && has_complete_source_evidence(&required_fields, &raw.field_sources));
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
        }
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

    /// Marks provenance explicitly unknown, not known absent (`CQC-ACC-08`).
    pub fn unknown() -> Self {
        Self { snapshot: None, evidence: EvidenceSet::new(Vec::new(), None) }
    }
}

/// One selected view and its evidence; the snapshot is never exposed to callbacks (`CQC-API-02`, `CQC-ACC-08`).
pub struct PresentationInput {
    view: PresentationView,
    snapshot: Arc<ConfigSnapshot>,
    evidence: PresentationEvidence,
}

impl PresentationInput {
    /// Binds evidence to one selected effective or pinned snapshot (`CQC-ACC-08`).
    pub fn from_selected_view(
        view: PresentationView,
        snapshot: Arc<ConfigSnapshot>,
        evidence: PresentationEvidence,
    ) -> Self {
        Self { view, snapshot, evidence }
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
        Ok(Self {
            request,
            graph,
            snapshot: input.snapshot,
            evaluation: None,
            evidence,
            rows: Vec::new(),
            failed: false,
        })
    }

    /// Returns the exact selected key and metadata (`CQC-API-02`).
    pub fn request(&self) -> &PresentationRequest {
        &self.request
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
        if !self.evidence.is_complete() {
            return Ok(None);
        }
        if self.evaluation.is_none() {
            match self.graph.evaluation_for_presentation(Arc::clone(&self.snapshot), key) {
                Ok(evaluation) => self.evaluation = Some(evaluation),
                Err(error) => {
                    self.discard();
                    return Err(error);
                }
            }
        }
        let result = self
            .evaluation
            .as_ref()
            .expect("presentation evaluation initialized")
            .get_presentation_fact(fact);
        match result {
            Ok(value) => Ok(Some(value)),
            Err(error) => {
                self.discard();
                Err(error)
            }
        }
    }

    /// Returns evidence scoped to the request's complete transitive closures (`CQC-ACC-08`).
    pub fn evidence(&self) -> &EvidenceSet {
        &self.evidence
    }

    /// Adds a row only for the proven owner and selected key; errors clear partial output (`CQC-ACC-09`).
    pub fn push(&mut self, owner: &OwnerRegistration, row: PresentationRow) -> CoreResult<()> {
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
        if !self.evidence.is_complete() {
            return Ok(());
        }
        if let Disclosure::Known(source) = row.source {
            if self.evidence.source_flags() != Disclosure::Known(source) {
                return self.reject("presentation source does not match evidence");
            }
        }
        if let Disclosure::Known(pending) = row.pending {
            if self.evidence.pending() != Disclosure::Known(pending) {
                return self.reject("presentation pending does not match evidence");
            }
        }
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
                let mut payload =
                    ConfigPresentationPayload::new(entry.request.clone(), input, graph.clone())?;
                project(&mut payload)?;
                if payload.failed {
                    return Err(CoreError::Config("presentation payload has failed".to_string()));
                }
                if let Some(row) = payload.rows.pop() {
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
        PresentationRow {
            key,
            default: Disclosure::Known(None),
            effective: Disclosure::Known(SafeDisplayValue::from_owner_projection("safe")),
            apply: Disclosure::Known(ApplyTiming::Immediate),
            pending: Disclosure::Known(false),
            source: Disclosure::Known(SourceFlags::default()),
        }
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
    fn callback_source_and_pending_must_match_exact_evidence() {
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

        let (mut pending_payload, key, _, owner) = presentation_payload(true, false);
        let mut row = presentation_row(key);
        row.pending = Disclosure::Known(true);
        assert!(pending_payload.push(&owner, row).is_err());
        assert!(pending_payload.rows.is_empty());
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
}
