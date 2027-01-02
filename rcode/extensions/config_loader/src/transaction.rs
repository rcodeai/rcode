use super::{
    lock, merge, CoreError, CoreResult, ConfigDocument,
    ConfigResolutionContext, LoaderCore, Scope, NAMESPACE,
};
use rcode_config_contract::{
    BindingRegistry, EditOutcome, EditorError, PersistenceSensitivity, SaveConfirmation,
    SaveConfirmationKey, SaveOutcome, SaveStatus, SaveWarning,
};
use rcode_core::ConfigPath;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub(super) struct CandidateSources {
    pub(super) document: ConfigDocument,
    pub(super) extension_conflicts: Vec<String>,
    pub(super) higher_sources: ConfigDocument,
    pub(super) preset_overrides: ConfigDocument,
    pub(super) environment: merge::EnvironmentSample,
    pub(super) provenance: super::provenance::CandidateProvenance,
    pub(super) lower_sources: Arc<super::LowerSources>,
}

pub(super) struct PendingSave {
    plan: SavePlan,
}

#[derive(Default)]
pub(super) struct PublishedSaveReceipts {
    entries: BTreeMap<Vec<String>, PublishedSaveReceipt>,
}

struct PublishedSaveReceipt {
    value: toml::Value,
    masked: bool,
}

struct SavePlan {
    confirmation_key: Option<SaveConfirmationKey>,
    path: PathBuf,
    accepted_regular: super::persistence::FileObservation,
    expected_observation: super::persistence::FileObservation,
    replacement: String,
    overlay: BTreeMap<Vec<String>, toml::Value>,
    replacement_lower_sources: Arc<super::LowerSources>,
    final_overlay: BTreeMap<Vec<String>, toml::Value>,
    overlay_generation: u64,
    next_overlay_generation: Option<u64>,
    accepted_source_generation: u64,
    accepted_extension_generation: u64,
    active_selected_path: Option<super::SelectedPath>,
    accepted_environment: merge::EnvironmentSample,
    planned_environment: merge::EnvironmentSample,
    accepted_desired_path: Option<super::SelectedPath>,
    accepted_path_source: super::provenance::SourceLayer,
    entry_proofs: BTreeMap<Vec<String>, EntrySaveProof>,
    warnings: Vec<SaveWarning>,
    formatting_loss: bool,
}

#[derive(Clone, PartialEq, Eq)]
struct EntrySaveProof {
    masked: bool,
    sensitivity: SensitivityProof,
}

#[derive(Clone, PartialEq, Eq)]
struct SensitivityProof {
    paths: BTreeMap<Vec<String>, Option<PersistenceSensitivity>>,
    unclassifiable_array: bool,
}

pub(super) enum SaveDisposition {
    Reply(SaveOutcome),
    Ready(PendingSave),
}

pub(super) enum SaveRequest {
    Ready(PendingSave),
    Confirm(SaveConfirmation),
}


pub(super) fn overlay_document(
    overlay: &BTreeMap<Vec<String>, toml::Value>,
) -> CoreResult<ConfigDocument> {
    let mut document = ConfigDocument::new();
    for (path, raw_value) in overlay {
        let value = merge::toml_to_json(raw_value.clone())
            .map_err(|_| config_error("invalid raw configuration overlay value"))?;
        insert_nested(&mut document, path, value);
    }
    Ok(document)
}

fn insert_nested(document: &mut ConfigDocument, path: &[String], value: Value) {
    let Some((segment, remainder)) = path.split_first() else {
        return;
    };
    if remainder.is_empty() {
        document.insert(segment.clone(), value);
        return;
    }
    let child = document
        .entry(segment.clone())
        .or_insert_with(|| Value::Object(serde_json::Map::new()));
    if !child.is_object() {
        *child = Value::Object(serde_json::Map::new());
    }
    if let Some(child) = child.as_object_mut() {
        insert_nested(child, remainder, value);
    }
}

pub(super) fn valid_overlay_path(path: &[String]) -> bool {
    if path.is_empty() || path.iter().any(String::is_empty) {
        return false;
    }
    if path.first().is_some_and(|section| section == NAMESPACE) {
        return path.len() > 1
            && !matches!(path.get(1).map(String::as_str), Some("path" | "env_prefix"));
    }
    true
}

/// One staged temporary-overlay mutation applied in a single transaction.
pub(super) enum OverlayEdit {
    Set(ConfigPath, toml::Value),
    Remove(ConfigPath),
}

impl OverlayEdit {
    pub(super) fn set(path: ConfigPath, value: toml::Value) -> Self {
        Self::Set(path, value)
    }

    pub(super) fn path(&self) -> &ConfigPath {
        match self {
            Self::Set(path, _) | Self::Remove(path) => path,
        }
    }
}



fn path_is_masked(
    document: &ConfigDocument,
    environment_assignments: &[Vec<String>],
    path: &[String],
    overlay_value: &Value,
) -> bool {
    if environment_assignments
        .iter()
        .any(|assignment| path.starts_with(assignment.as_slice()))
    {
        return true;
    }
    let Some((first, rest)) = path.split_first() else {
        return false;
    };
    let Some(mut source_value) = document.get(first) else {
        return false;
    };
    if rest.is_empty() {
        return value_is_masked(overlay_value, source_value);
    }
    for segment in rest {
        let Some(object) = source_value.as_object() else {
            return true;
        };
        let Some(next) = object.get(segment) else {
            return false;
        };
        source_value = next;
    }
    value_is_masked(overlay_value, source_value)
}

fn candidate_path_is_masked(
    sources: &CandidateSources,
    path: &[String],
    overlay_value: &Value,
) -> bool {
    fn visit(
        sources: &CandidateSources,
        path: &mut Vec<String>,
        overlay_value: &Value,
    ) -> bool {
        if path_is_masked(
            &sources.preset_overrides,
            &[],
            path,
            overlay_value,
        ) || path_is_masked(
            &sources.higher_sources,
            sources.environment.assignments(),
            path,
            overlay_value,
        ) {
            return true;
        }
        match overlay_value {
            Value::Object(object) => {
                for (key, value) in object {
                    path.push(key.clone());
                    let masked = visit(sources, path, value);
                    path.pop();
                    if masked {
                        return true;
                    }
                }
                false
            }
            Value::Array(values) => values.iter().any(|value| visit(sources, path, value)),
            _ => false,
        }
    }

    visit(sources, &mut path.to_vec(), overlay_value)
}
fn value_is_masked(overlay: &Value, higher: &Value) -> bool {
    match (overlay, higher) {
        (Value::Object(overlay), Value::Object(higher)) => overlay.iter().any(|(key, value)| {
            higher
                .get(key)
                .is_some_and(|higher| value_is_masked(value, higher))
        }),
        (Value::Object(_), _) => true,
        _ => true,
    }
}

pub(super) fn remove_overlay_entry(
    overlay: &mut BTreeMap<Vec<String>, toml::Value>,
    path: &[String],
) {
    overlay.remove(path);
}

pub(super) fn set_overlay_entry(
    overlay: &mut BTreeMap<Vec<String>, toml::Value>,
    path: &[String],
    value: toml::Value,
) {
    overlay.retain(|existing, _| existing.len() <= path.len() || !existing.starts_with(path));
    overlay.insert(path.to_vec(), value);
}

fn documents_equal_except_paths(
    left: &ConfigDocument,
    right: &ConfigDocument,
    edited_paths: &[Vec<String>],
) -> bool {
    let mut path = Vec::new();
    for (key, value) in left {
        path.push(key.clone());
        let equal = values_equal_outside_paths(
            Some(value),
            right.get(key),
            &path,
            edited_paths,
        );
        path.pop();
        if !equal {
            return false;
        }
    }
    for (key, value) in right {
        if left.contains_key(key) {
            continue;
        }
        path.push(key.clone());
        let equal = values_equal_outside_paths(None, Some(value), &path, edited_paths);
        path.pop();
        if !equal {
            return false;
        }
    }
    true
}

fn values_equal_outside_paths(
    left: Option<&Value>,
    right: Option<&Value>,
    path: &[String],
    edited_paths: &[Vec<String>],
) -> bool {
    if edited_paths
        .iter()
        .any(|edited| path.starts_with(edited.as_slice()))
    {
        return true;
    }
    if !edited_paths
        .iter()
        .any(|edited| edited.starts_with(path))
    {
        return left == right;
    }

    let (left_map, right_map) = match (left, right) {
        (None, None) => (None, None),
        (None, Some(Value::Object(right))) => (None, Some(right)),
        (Some(Value::Object(left)), None) => (Some(left), None),
        (Some(Value::Object(left)), Some(Value::Object(right))) => {
            (Some(left), Some(right))
        }
        _ => return left == right,
    };

    let mut child_path = path.to_vec();
    if let Some(left_map) = left_map {
        for (key, value) in left_map {
            child_path.push(key.clone());
            let equal = values_equal_outside_paths(
                Some(value),
                right_map.and_then(|right| right.get(key)),
                &child_path,
                edited_paths,
            );
            child_path.pop();
            if !equal {
                return false;
            }
        }
    }
    if let Some(right_map) = right_map {
        for (key, value) in right_map {
            if left_map.is_some_and(|left| left.contains_key(key)) {
                continue;
            }
            child_path.push(key.clone());
            let equal = values_equal_outside_paths(
                None,
                Some(value),
                &child_path,
                edited_paths,
            );
            child_path.pop();
            if !equal {
                return false;
            }
        }
    }
    true
}

fn config_error(reason: &str) -> CoreError {
    CoreError::Config(reason.to_string())
}

fn update_error(error: &CoreError) -> EditorError {
    match error {
        CoreError::ConfigObserverPanicked {
            observer_id,
            version,
        } => EditorError::TerminalObserverPanic {
            observer_id: *observer_id,
            effective_version: *version,
        },
        CoreError::Cancelled => EditorError::Cancelled,
        CoreError::ConfigReloadRejected { reason } => {
            EditorError::ValidationRejected((*reason).clone())
        }
        CoreError::Config(_) => EditorError::SourceUnavailable,
        CoreError::ConfigStoreNotReady => EditorError::SourceUnavailable,
        _ => EditorError::SourceUnavailable,
    }
}

fn reject_changed_regular_bytes(
    accepted_regular: &super::persistence::FileObservation,
    observed: &super::persistence::FileObservation,
) -> Result<(), EditorError> {
    if observed
        .regular_bytes()
        .is_some_and(|bytes| accepted_regular.regular_bytes() != Some(bytes))
    {
        return Err(EditorError::Conflict);
    }
    Ok(())
}


fn save_error() -> EditorError {
    EditorError::SaveFailed
}

fn persistence_error(error: super::persistence::PersistenceError) -> EditorError {
    match error {
        super::persistence::PersistenceError::Conflict => EditorError::Conflict,
        super::persistence::PersistenceError::MetadataConflict => {
            EditorError::InvalidConfirmation
        }
        _ => EditorError::SaveFailed,
    }
}

fn preflight_save_worker(scope: &Scope) -> Result<(), EditorError> {
    match scope.config_store().terminal_error() {
        Some(CoreError::ConfigObserverPanicked {
            observer_id,
            version,
        }) => {
            return Err(EditorError::TerminalObserverPanic {
                observer_id,
                effective_version: version,
            });
        }
        _ => {}
    }
    if scope.cancellation().is_cancelled() {
        return Err(EditorError::Cancelled);
    }
    Ok(())
}

async fn observe_save_target(
    path: PathBuf,
    active_selected_path: Option<&super::SelectedPath>,
    accepted_source_generation: u64,
    state: Arc<std::sync::Mutex<super::LoaderState>>,
    scope: &Scope,
) -> Result<super::persistence::FileObservation, EditorError> {
    let scope = scope.clone();
    let active_selected_path = active_selected_path.cloned();
    tokio::task::spawn_blocking(move || {
        preflight_save_worker(&scope)?;
        if !active_target_matches(
            &scope,
            &state,
            active_selected_path.as_ref(),
            &path,
            accepted_source_generation,
        ) {
            return Err(EditorError::InvalidConfirmation);
        }
        super::persistence::observe_document(&path).map_err(persistence_error)
    })
    .await
    .map_err(|_| save_error())?
}

fn selected_path_binding_matches(
    current: Option<&super::SelectedPath>,
    expected: Option<&super::SelectedPath>,
) -> bool {
    match (current, expected) {
        (None, None) => true,
        (Some(current), Some(expected)) => {
            current.raw.as_os_str() == expected.raw.as_os_str()
                && current.resolved.as_path() == expected.resolved.as_path()
        }
        _ => false,
    }
}

fn selected_path_snapshot_matches(expected: &super::SelectedPath, active_path: &str) -> bool {
    Path::new(active_path) == expected.raw.as_path()
}

fn active_selected_path_matches(
    scope: &Scope,
    expected: Option<&super::SelectedPath>,
    path: &Path,
) -> bool {
    let Some(expected) = expected else {
        return false;
    };
    let active = scope.config_store().current();
    let active_path = active
        .document()
        .get(NAMESPACE)
        .and_then(Value::as_object)
        .and_then(|section| section.get("path"))
        .and_then(Value::as_str);
    active_path.is_some_and(|active_path| selected_path_snapshot_matches(expected, active_path))
        && expected.resolved.as_path() == path
}

fn active_target_matches(
    scope: &Scope,
    state: &std::sync::Mutex<super::LoaderState>,
    expected: Option<&super::SelectedPath>,
    path: &Path,
    accepted_source_generation: u64,
) -> bool {
    let state_matches = {
        let state = lock(state);
        state.path.as_deref() == Some(path)
            && selected_path_binding_matches(state.active_selected_path.as_ref(), expected)
            && state.accepted_source_generation == accepted_source_generation
    };
    state_matches && active_selected_path_matches(scope, expected, path)
}

fn save_plan_state_is_current(state: &super::LoaderState, plan: &SavePlan) -> bool {
    state.path.as_ref() == Some(&plan.path)
        && selected_path_binding_matches(
            state.active_selected_path.as_ref(),
            plan.active_selected_path.as_ref(),
        )
        && state.accepted_source_observation.as_ref() == Some(&plan.accepted_regular)
        && state.accepted_source_generation == plan.accepted_source_generation
        && state.accepted_extension_generation == plan.accepted_extension_generation
        && state.overlay_generation == plan.overlay_generation
        && state.overlay == plan.overlay
        && state.accepted_lower_sources.as_ref().is_some_and(|sources| {
            sources.environment == plan.accepted_environment
        })
        && selected_path_binding_matches(
            state.accepted_desired_path.as_ref(),
            plan.accepted_desired_path.as_ref(),
        )
        && state.accepted_path_source == plan.accepted_path_source
}

fn document_with_overlay(
    mut document: ConfigDocument,
    overlay: &BTreeMap<Vec<String>, toml::Value>,
) -> Result<ConfigDocument, EditorError> {
    let overlay = overlay_document(overlay).map_err(|_| save_error())?;
    merge::merge_document(&mut document, overlay);
    Ok(document)
}
fn document_after_edits(
    original: &ConfigDocument,
    overlay: &BTreeMap<Vec<String>, toml::Value>,
) -> Result<ConfigDocument, EditorError> {
    document_with_overlay(original.clone(), overlay)
}

fn verify_replacement_semantics(
    original: &str,
    replacement: &str,
    overlay: &BTreeMap<Vec<String>, toml::Value>,
) -> Result<(), EditorError> {
    let original_document =
        merge::parse_toml_document(original).map_err(|_| save_error())?;
    let replacement_document =
        merge::parse_toml_document(replacement).map_err(|_| save_error())?;
    let expected_document = document_after_edits(&original_document, overlay)?;
    let edited_paths: Vec<_> = overlay.keys().cloned().collect();
    if replacement_document != expected_document
        || !documents_equal_except_paths(
            &original_document,
            &replacement_document,
            &edited_paths,
        )
    {
        return Err(save_error());
    }
    Ok(())
}

fn insert_nested_toml(
    document: &mut toml::Value,
    path: &[String],
    value: toml::Value,
) {
    let Some((segment, remainder)) = path.split_first() else {
        return;
    };
    let toml::Value::Table(document) = document else {
        return;
    };
    if remainder.is_empty() {
        document.insert(segment.clone(), value);
        return;
    }
    let child = document
        .entry(segment.clone())
        .or_insert_with(|| toml::Value::Table(Default::default()));
    if child.as_table().is_none() {
        *child = toml::Value::Table(Default::default());
    }
    insert_nested_toml(child, remainder, value);
}

fn toml_overlay_document(
    overlay: &BTreeMap<Vec<String>, toml::Value>,
) -> toml::Value {
    let mut document = toml::Value::Table(Default::default());
    for (path, value) in overlay {
        insert_nested_toml(&mut document, path, value.clone());
    }
    document
}

fn toml_values_equal_for_config(
    left: &toml::Value,
    right: &toml::Value,
) -> Result<bool, EditorError> {
    if left == right {
        return Ok(true);
    }
    let left = merge::toml_to_json(left.clone()).map_err(|_| save_error())?;
    let right = merge::toml_to_json(right.clone()).map_err(|_| save_error())?;
    Ok(left == right)
}

fn collect_toml_overlay_edits(
    original: Option<&toml::Value>,
    overlay: &toml::Value,
    path: &mut Vec<String>,
    edits: &mut BTreeMap<Vec<String>, toml::Value>,
) -> Result<(), EditorError> {
    if original.is_some_and(|original| original == overlay) {
        return Ok(());
    }
    match (original, overlay) {
        (Some(toml::Value::Table(original)), toml::Value::Table(overlay)) => {
            for (key, value) in overlay {
                path.push(key.clone());
                collect_toml_overlay_edits(original.get(key), value, path, edits)?;
                path.pop();
            }
        }
        (Some(original), overlay) => {
            if toml_values_equal_for_config(original, overlay)? {
                return Ok(());
            }
            edits.insert(path.clone(), overlay.clone());
        }
        (None, overlay) => {
            edits.insert(path.clone(), overlay.clone());
        }
    }
    Ok(())
}

fn plan_replacement(
    original: &str,
    overlay: &BTreeMap<Vec<String>, toml::Value>,
) -> Result<(String, bool), EditorError> {
    let original_document =
        toml::from_str::<toml::Value>(original).map_err(|_| save_error())?;
    let overlay_document = toml_overlay_document(overlay);
    let mut raw_edits = BTreeMap::new();
    let mut path = Vec::new();
    collect_toml_overlay_edits(
        Some(&original_document),
        &overlay_document,
        &mut path,
        &mut raw_edits,
    )?;
    let raw_edits: Vec<_> = raw_edits
        .iter()
        .map(|(path, value)| (path.as_slice(), value.to_string()))
        .collect();
    let edited = super::persistence::edit_document(
        original,
        raw_edits
            .iter()
            .map(|(path, raw_value)| (*path, raw_value.as_str())),
    )
    .map_err(|_| save_error())?;
    verify_replacement_semantics(original, &edited.replacement, overlay)?;
    Ok((edited.replacement, edited.formatting_loss))
}

fn query_sensitivity(
    registry: Option<&BindingRegistry>,
    path: &[String],
    cache: &mut BTreeMap<Vec<String>, Option<PersistenceSensitivity>>,
) -> Option<PersistenceSensitivity> {
    if let Some(cached) = cache.get(path) {
        return *cached;
    }
    let sensitivity = registry.and_then(|registry| {
        let path = ConfigPath::new(path.iter().map(String::as_str)).ok()?;
        registry.persistence_sensitivity(&path).ok().flatten()
    });
    cache.insert(path.to_vec(), sensitivity);
    sensitivity
}

fn collect_sensitivity_paths(
    value: &toml::Value,
    path: &mut Vec<String>,
    registry: Option<&BindingRegistry>,
    cache: &mut BTreeMap<Vec<String>, Option<PersistenceSensitivity>>,
    proof: &mut SensitivityProof,
) {
    let sensitivity = query_sensitivity(registry, path, cache);
    proof.paths.insert(path.clone(), sensitivity);
    match value {
        toml::Value::Table(table) => {
            for (key, child) in table {
                path.push(key.clone());
                collect_sensitivity_paths(child, path, registry, cache, proof);
                path.pop();
            }
        }
        toml::Value::Array(values) => {
            for child in values {
                if matches!(child, toml::Value::Array(_) | toml::Value::Table(_)) {
                    proof.unclassifiable_array = true;
                }
                collect_sensitivity_paths(child, path, registry, cache, proof);
            }
        }
        _ => {}
    }
}

fn sensitivity_warnings(proof: &SensitivityProof) -> HashSet<SaveWarning> {
    let mut warnings = HashSet::new();
    if proof.unclassifiable_array || proof.paths.values().any(Option::is_none) {
        warnings.insert(SaveWarning::UnknownSetting);
    }
    if proof
        .paths
        .values()
        .any(|sensitivity| *sensitivity == Some(PersistenceSensitivity::Sensitive))
    {
        warnings.insert(SaveWarning::PlaintextSensitiveValue);
    }
    if proof
        .paths
        .values()
        .any(|sensitivity| *sensitivity == Some(PersistenceSensitivity::Credential))
    {
        warnings.insert(SaveWarning::PlaintextCredential);
    }
    warnings
}

fn build_entry_proofs(
    scope: &Scope,
    overlay: &BTreeMap<Vec<String>, toml::Value>,
    accepted_sources: &CandidateSources,
    fresh_sources: &CandidateSources,
) -> Result<BTreeMap<Vec<String>, EntrySaveProof>, EditorError> {
    let registry = scope.service::<BindingRegistry>();
    let mut sensitivity_cache = BTreeMap::new();
    let mut proofs = BTreeMap::new();
    for (path, raw_value) in overlay {
        let raw_json = merge::toml_to_json(raw_value.clone()).map_err(|_| save_error())?;
        let masked = candidate_path_is_masked(accepted_sources, path, &raw_json)
            || candidate_path_is_masked(fresh_sources, path, &raw_json);
        let mut sensitivity = SensitivityProof {
            paths: BTreeMap::new(),
            unclassifiable_array: false,
        };
        collect_sensitivity_paths(
            raw_value,
            &mut path.clone(),
            registry.as_deref(),
            &mut sensitivity_cache,
            &mut sensitivity,
        );
        proofs.insert(
            path.clone(),
            EntrySaveProof { masked, sensitivity },
        );
    }
    Ok(proofs)
}

fn sorted_warnings(warnings: HashSet<SaveWarning>) -> Vec<SaveWarning> {
    let mut warnings: Vec<_> = warnings.into_iter().collect();
    warnings.sort_by_key(|warning| match warning {
        SaveWarning::PlaintextCredential => 0,
        SaveWarning::PlaintextSensitiveValue => 1,
        SaveWarning::UnknownSetting => 2,
        SaveWarning::MaskedEntry => 3,
        SaveWarning::TargetMetadataChanged => 4,
        SaveWarning::ReplacedValueFormattingLoss => 5,
    });
    warnings
}

fn warnings_for_plan(
    entry_proofs: &BTreeMap<Vec<String>, EntrySaveProof>,
    file_metadata_changed: bool,
    formatting_loss: bool,
) -> Vec<SaveWarning> {
    let mut warnings = HashSet::new();
    for proof in entry_proofs.values() {
        warnings.extend(sensitivity_warnings(&proof.sensitivity));
        if proof.masked {
            warnings.insert(SaveWarning::MaskedEntry);
        }
    }
    if file_metadata_changed {
        warnings.insert(SaveWarning::TargetMetadataChanged);
    }
    if formatting_loss {
        warnings.insert(SaveWarning::ReplacedValueFormattingLoss);
    }
    sorted_warnings(warnings)
}

fn final_overlay_after_save(
    overlay: &BTreeMap<Vec<String>, toml::Value>,
    entry_proofs: &BTreeMap<Vec<String>, EntrySaveProof>,
    fresh_file_base: &ConfigDocument,
    accepted_file_base: &ConfigDocument,
    fresh_before: &ConfigDocument,
    accepted_before: &ConfigDocument,
) -> Result<BTreeMap<Vec<String>, toml::Value>, EditorError> {
    let mut final_overlay = overlay.clone();
    for (path, proof) in entry_proofs {
        if proof.masked {
            continue;
        }
        let Some(value) = final_overlay.remove(path) else {
            continue;
        };
        let fresh_after = document_with_overlay(fresh_file_base.clone(), &final_overlay)?;
        let accepted_after =
            document_with_overlay(accepted_file_base.clone(), &final_overlay)?;
        if fresh_after != *fresh_before || accepted_after != *accepted_before {
            final_overlay.insert(path.clone(), value);
        }
    }
    Ok(final_overlay)
}

fn document_value_at_path<'a>(
    document: &'a ConfigDocument,
    path: &[String],
) -> Option<&'a Value> {
    let (first, rest) = path.split_first()?;
    let mut value = document.get(first)?;
    for segment in rest {
        value = value.as_object()?.get(segment)?;
    }
    Some(value)
}
fn overlay_config_path(path: &[String]) -> ConfigPath {
    ConfigPath::new(path).expect("overlay paths are validated before they are stored")
}

fn save_plan_paths(
    overlay: &BTreeMap<Vec<String>, toml::Value>,
    entry_proofs: &BTreeMap<Vec<String>, EntrySaveProof>,
) -> (Vec<ConfigPath>, Vec<ConfigPath>) {
    let paths = overlay.keys().map(|path| overlay_config_path(path)).collect();
    let masked_paths = overlay
        .keys()
        .filter(|path| entry_proofs.get(*path).is_some_and(|proof| proof.masked))
        .map(|path| overlay_config_path(path))
        .collect();
    (paths, masked_paths)
}

impl PublishedSaveReceipts {
    pub(super) fn retain_overlay(&mut self, overlay: &BTreeMap<Vec<String>, toml::Value>) {
        self.entries
            .retain(|path, receipt| overlay.get(path) == Some(&receipt.value));
    }

    pub(super) fn reconcile_source(
        &mut self,
        observation: Option<&super::persistence::FileObservation>,
    ) {
        let Some(contents) = observation.and_then(
            super::persistence::FileObservation::contents,
        ) else {
            self.entries.clear();
            return;
        };
        let Ok(document) = merge::parse_toml_document(contents) else {
            self.entries.clear();
            return;
        };
        self.entries.retain(|path, receipt| {
            let Some(observed) = document_value_at_path(&document, path) else {
                return false;
            };
            merge::toml_to_json(receipt.value.clone())
                .map(|expected| expected == *observed)
                .unwrap_or(false)
        });
    }

    pub(super) fn record_publication(
        &mut self,
        saved_overlay: &BTreeMap<Vec<String>, toml::Value>,
        final_overlay: &BTreeMap<Vec<String>, toml::Value>,
        masked_paths: &BTreeSet<Vec<String>>,
    ) {
        self.retain_overlay(final_overlay);
        for (path, value) in saved_overlay {
            if final_overlay.get(path) == Some(value) {
                self.entries.insert(
                    path.clone(),
                    PublishedSaveReceipt {
                        value: value.clone(),
                        masked: masked_paths.contains(path),
                    },
                );
            }
        }
    }

    pub(super) fn status(
        &self,
        overlay: &BTreeMap<Vec<String>, toml::Value>,
    ) -> SaveStatus {
        let mut unsaved_paths = Vec::new();
        let mut saved_but_masked_paths = Vec::new();
        for (path, value) in overlay {
            if let Some(receipt) = self
                .entries
                .get(path)
                .filter(|receipt| &receipt.value == value)
            {
                if receipt.masked {
                    saved_but_masked_paths.push(overlay_config_path(path));
                }
            } else {
                unsaved_paths.push(overlay_config_path(path));
            }
        }
        SaveStatus {
            unsaved_entries: unsaved_paths.len(),
            saved_but_masked_entries: saved_but_masked_paths.len(),
            unsaved_paths,
            saved_but_masked_paths,
        }
    }
}


impl LoaderCore {
    pub(super) async fn update_editor(
        &self,
        scope: &Scope,
        path: ConfigPath,
        value: Option<toml::Value>,
        conflicts: Arc<std::sync::Mutex<Vec<String>>>,
    ) -> Result<EditOutcome, EditorError> {
        let edit = match value {
            Some(value) => OverlayEdit::Set(path, value),
            None => OverlayEdit::Remove(path),
        };
        self.apply_overlay_edits(scope, vec![edit], conflicts).await
    }

    /// Stages all overlay edits on one copy of the accepted overlay, builds one candidate, and
    /// submits one proposal; nothing is accepted unless that proposal succeeds.
    pub(super) async fn apply_overlay_edits(
        &self,
        scope: &Scope,
        edits: Vec<OverlayEdit>,
        conflicts: Arc<std::sync::Mutex<Vec<String>>>,
    ) -> Result<EditOutcome, EditorError> {
        if edits
            .iter()
            .any(|edit| !valid_overlay_path(edit.path().segments()))
        {
            return Err(EditorError::InvalidPath);
        }

        let context = self.resolution_context().map_err(|error| update_error(&error))?;
        let (
            active_path,
            accepted_source_observation,
            accepted_desired_path,
            accepted_path_source,
            active_command_cache,
            accepted_lower_sources,
            extension_overrides,
            next_overlay,
            overlay_changed,
            next_generation,
        ) = {
            let state = lock(&self.state);
            let mut next = state.overlay.clone();
            for edit in edits {
                match edit {
                    OverlayEdit::Set(path, value) => {
                        set_overlay_entry(&mut next, path.segments(), value)
                    }
                    OverlayEdit::Remove(path) => {
                        remove_overlay_entry(&mut next, path.segments())
                    }
                }
            }
            let changed = next != state.overlay;
            let generation = if changed {
                Some(
                    state
                        .overlay_generation
                        .checked_add(1)
                        .ok_or(EditorError::SaveFailed)?,
                )
            } else {
                None
            };
            (
                state.path.clone(),
                state.accepted_source_observation.clone(),
                state.accepted_desired_path.clone(),
                state.accepted_path_source.clone(),
                Arc::clone(&state.command_resolution_cache),
                state.accepted_lower_sources.clone(),
                state.extension_overrides.clone(),
                next,
                changed,
                generation,
            )
        };

        if active_path.is_some()
            && accepted_source_observation
                .as_ref()
                .and_then(super::persistence::FileObservation::contents)
                .is_none()
        {
            return Err(EditorError::SourceUnavailable);
        }
        let lower_sources = accepted_lower_sources.ok_or(EditorError::SourceUnavailable)?;
        let mut sources = self
            .build_candidate_from_lower_sources(
                &lower_sources,
                accepted_desired_path.as_ref(),
                accepted_path_source,
                &next_overlay,
                &extension_overrides,
            )
            .map_err(EditorError::ValidationRejected)?;
        *lock(&conflicts) = std::mem::take(&mut sources.extension_conflicts);
        let (outcome, reverted_paths, candidate_cache) = self
            .propose_resolved_candidate(
                scope,
                sources.document,
                sources.provenance,
                None,
            )
            .await
            .map_err(|error| match error {
                super::CandidateProposalError::CommandResolution(failure) => {
                    EditorError::ValidationRejected(failure.diagnostic())
                }
                super::CandidateProposalError::Proposal(error) => update_error(&error),
            })?;
        let command_cache =
            super::command_cache::CommandResolutionCache::preserve_reverted(
                &active_command_cache,
                candidate_cache,
                &reverted_paths,
            );
        self.accept_overlay_transaction(
            scope,
            &context,
            next_overlay,
            overlay_changed,
            next_generation,
            command_cache,
        );
        Ok(EditOutcome { reload: outcome })
    }

    fn accept_overlay_transaction(
        &self,
        scope: &Scope,
        context: &ConfigResolutionContext,
        overlay: BTreeMap<Vec<String>, toml::Value>,
        overlay_changed: bool,
        next_generation: Option<u64>,
        command_cache: super::command_cache::CommandResolutionCache,
    ) {
        let settings = super::merge::loader_config_from(scope.config().document(), context).ok();
        let mut state_guard = lock(&self.state);
        {
            let state = &mut *state_guard;
            if overlay_changed {
                state.overlay = overlay;
                state.overlay_generation =
                    next_generation.expect("changed overlay has a generation");
                state.pending_save = None;
                let (receipts, accepted_overlay) =
                    (&mut state.save_receipts, &state.overlay);
                receipts.retain_overlay(accepted_overlay);
            }
            if let Some(settings) = settings {
                state.settings = settings;
            }
            state.command_resolution_cache = Arc::new(command_cache);
        }
    }

    pub(super) fn save_status(&self) -> SaveStatus {
        let state = lock(&self.state);
        state.save_receipts.status(&state.overlay)
    }

    async fn build_save_sources(
        &self,
        path: &PathBuf,
        selected_path: Option<&super::SelectedPath>,
        overlay: &BTreeMap<Vec<String>, toml::Value>,
        source: &str,
        accepted_path_source: &super::provenance::SourceLayer,
    ) -> Result<(CandidateSources, CandidateSources), EditorError> {
        let fresh = self
            .build_sources(
                Some(path),
                selected_path,
                overlay,
                Some(source),
                None,
                accepted_path_source.clone(),
            )
            .await
            .map_err(|_| save_error())?;
        let (accepted_lower_sources, extension_overrides) = {
            let state = lock(&self.state);
            (
                state.accepted_lower_sources.clone(),
                state.extension_overrides.clone(),
            )
        };
        let accepted_lower_sources = accepted_lower_sources.ok_or_else(save_error)?;
        let accepted = self
            .build_candidate_from_lower_sources(
                &accepted_lower_sources,
                selected_path,
                accepted_path_source.clone(),
                overlay,
                &extension_overrides,
            )
            .map_err(|_| save_error())?;
        Ok((fresh, accepted))
    }

    async fn build_save_bases(
        &self,
        path: &PathBuf,
        selected_path: Option<&super::SelectedPath>,
        replacement: &str,
        fresh_environment: &merge::EnvironmentSample,
        accepted_environment: &merge::EnvironmentSample,
        accepted_path_source: &super::provenance::SourceLayer,
    ) -> Result<(ConfigDocument, ConfigDocument, Arc<super::LowerSources>), EditorError> {
        let empty_overlay = BTreeMap::new();
        let fresh = self
            .build_sources(
                Some(path),
                selected_path,
                &empty_overlay,
                Some(replacement),
                Some(fresh_environment),
                accepted_path_source.clone(),
            )
            .await
            .map_err(|_| save_error())?;
        let accepted = self
            .build_sources(
                Some(path),
                selected_path,
                &empty_overlay,
                Some(replacement),
                Some(accepted_environment),
                accepted_path_source.clone(),
            )
            .await
            .map_err(|_| save_error())?;
        let replacement_lower_sources = Arc::clone(&accepted.lower_sources);
        Ok((fresh.document, accepted.document, replacement_lower_sources))
    }

    fn save_plan_is_current(&self, plan: &SavePlan) -> bool {
        let state = lock(&self.state);
        save_plan_state_is_current(&state, plan)
    }

    pub(super) async fn plan_editor_save(
        &self,
        scope: &Scope,
    ) -> Result<SaveDisposition, EditorError> {
        preflight_save_worker(scope)?;
        lock(&self.state).pending_save = None;

        let (
            active_path,
            accepted_regular,
            overlay,
            overlay_generation,
            accepted_source_generation,
            accepted_extension_generation,
            active_selected_path,
            accepted_lower_sources,
            accepted_desired_path,
            accepted_path_source,
        ) = {
            let state = lock(&self.state);
            (
                state.path.clone(),
                state.accepted_source_observation.clone(),
                state.overlay.clone(),
                state.overlay_generation,
                state.accepted_source_generation,
                state.accepted_extension_generation,
                state.active_selected_path.clone(),
                state.accepted_lower_sources.clone(),
                state.accepted_desired_path.clone(),
                state.accepted_path_source.clone(),
            )
        };
        if overlay.is_empty() {
            preflight_save_worker(scope)?;
            return Ok(SaveDisposition::Reply(SaveOutcome::NoEntries));
        }
        let accepted_lower_sources =
            accepted_lower_sources.ok_or(EditorError::SourceUnavailable)?;
        let accepted_environment = accepted_lower_sources.environment.clone();
        let path = active_path.ok_or(EditorError::SourceUnavailable)?;
        let accepted_regular = accepted_regular.ok_or(EditorError::SourceUnavailable)?;
        let source = accepted_regular
            .contents()
            .ok_or(EditorError::SourceUnavailable)?;
        if !active_target_matches(
            scope,
            &self.state,
            active_selected_path.as_ref(),
            &path,
            accepted_source_generation,
        ) {
            return Err(EditorError::InvalidConfirmation);
        }

        let expected_observation = observe_save_target(
            path.clone(),
            active_selected_path.as_ref(),
            accepted_source_generation,
            Arc::clone(&self.state),
            scope,
        )
        .await?;
        preflight_save_worker(scope)?;
        reject_changed_regular_bytes(&accepted_regular, &expected_observation)?;
        let file_metadata_changed = !expected_observation.same_metadata(&accepted_regular);

        let (fresh_sources, accepted_sources) = self
            .build_save_sources(
                &path,
                accepted_desired_path.as_ref(),
                &overlay,
                source,
                &accepted_path_source,
            )
            .await?;
        let (replacement, formatting_loss) = plan_replacement(source, &overlay)?;
        let (fresh_file_base, accepted_file_base, replacement_lower_sources) = self
            .build_save_bases(
                &path,
                accepted_desired_path.as_ref(),
                &replacement,
                &fresh_sources.environment,
                &accepted_environment,
                &accepted_path_source,
            )
            .await?;
        if document_with_overlay(fresh_file_base.clone(), &overlay)?
            != fresh_sources.document
            || document_with_overlay(accepted_file_base.clone(), &overlay)?
                != accepted_sources.document
        {
            return Err(save_error());
        }
        let entry_proofs =
            build_entry_proofs(scope, &overlay, &accepted_sources, &fresh_sources)?;
        let final_overlay = final_overlay_after_save(
            &overlay,
            &entry_proofs,
            &fresh_file_base,
            &accepted_file_base,
            &fresh_sources.document,
            &accepted_sources.document,
        )?;
        let next_overlay_generation = if final_overlay != overlay {
            Some(
                overlay_generation
                    .checked_add(1)
                    .ok_or(EditorError::SaveFailed)?,
            )
        } else {
            None
        };
        let warnings = warnings_for_plan(
            &entry_proofs,
            file_metadata_changed,
            formatting_loss,
        );
        let mut plan = SavePlan {
            confirmation_key: None,
            path,
            accepted_regular,
            expected_observation,
            replacement,
            replacement_lower_sources,
            overlay,
            final_overlay,
            overlay_generation,
            next_overlay_generation,
            accepted_source_generation,
            accepted_extension_generation,
            active_selected_path,
            accepted_environment,
            planned_environment: fresh_sources.environment,
            accepted_desired_path,
            accepted_path_source,
            entry_proofs,
            warnings: warnings.clone(),
            formatting_loss,
        };
        if !self.save_plan_is_current(&plan) {
            return Err(EditorError::InvalidConfirmation);
        }
        preflight_save_worker(scope)?;
        if !active_target_matches(
            scope,
            &self.state,
            plan.active_selected_path.as_ref(),
            &plan.path,
            plan.accepted_source_generation,
        ) {
            return Err(EditorError::InvalidConfirmation);
        }
        if warnings.is_empty() {
            return Ok(SaveDisposition::Ready(PendingSave { plan }));
        }

        let (token, key) = SaveConfirmation::issue();
        plan.confirmation_key = Some(key);
        let (paths, masked_paths) = save_plan_paths(&plan.overlay, &plan.entry_proofs);
        let mut state = lock(&self.state);
        preflight_save_worker(scope)?;
        if !save_plan_state_is_current(&state, &plan)
            || !active_selected_path_matches(
                scope,
                plan.active_selected_path.as_ref(),
                &plan.path,
            )
        {
            return Err(EditorError::InvalidConfirmation);
        }
        state.pending_save = Some(PendingSave { plan });
        Ok(SaveDisposition::Reply(
            SaveOutcome::ConfirmationRequired {
                token,
                warnings,
                paths,
                masked_paths,
            },
        ))
    }

    pub(super) async fn publish_editor_save(
        &self,
        scope: &Scope,
        request: SaveRequest,
    ) -> Result<SaveOutcome, EditorError> {
        preflight_save_worker(scope)?;
        let selected = scope.config_store().current();
        let plan = match request {
            SaveRequest::Ready(PendingSave { plan })
                if plan.confirmation_key.is_none() && plan.warnings.is_empty() =>
            {
                plan
            }
            SaveRequest::Ready(_) => return Err(EditorError::InvalidConfirmation),
            SaveRequest::Confirm(confirmation) => {
                let key = confirmation.into_key();
                let mut state = lock(&self.state);
                match state.pending_save.take() {
                    Some(pending) if pending.plan.confirmation_key.as_ref() == Some(&key) => {
                        pending.plan
                    }
                    Some(pending) => {
                        state.pending_save = Some(pending);
                        return Err(EditorError::InvalidConfirmation);
                    }
                    None => return Err(EditorError::InvalidConfirmation),
                }
            }
        };
        if !self.save_plan_is_current(&plan)
            || !active_target_matches(
                scope,
                &self.state,
                plan.active_selected_path.as_ref(),
                &plan.path,
                plan.accepted_source_generation,
            )
        {
            return Err(EditorError::InvalidConfirmation);
        }

        let source = plan
            .accepted_regular
            .contents()
            .ok_or(EditorError::SourceUnavailable)?;
        let (fresh_sources, accepted_sources) = match self
            .build_save_sources(
                &plan.path,
                plan.accepted_desired_path.as_ref(),
                &plan.overlay,
                source,
                &plan.accepted_path_source,
            )
            .await
        {
            Ok(sources) => sources,
            Err(_) => return Err(EditorError::InvalidConfirmation),
        };
        if fresh_sources.environment != plan.planned_environment {
            return Err(EditorError::InvalidConfirmation);
        }
        let entry_proofs = build_entry_proofs(
            scope,
            &plan.overlay,
            &accepted_sources,
            &fresh_sources,
        )
        .map_err(|_| EditorError::InvalidConfirmation)?;
        if entry_proofs != plan.entry_proofs {
            return Err(EditorError::InvalidConfirmation);
        }
        let warnings = warnings_for_plan(
            &entry_proofs,
            !plan
                .expected_observation
                .same_metadata(&plan.accepted_regular),
            plan.formatting_loss,
        );
        if warnings != plan.warnings {
            return Err(EditorError::InvalidConfirmation);
        }
        verify_replacement_semantics(source, &plan.replacement, &plan.overlay)
            .map_err(|_| EditorError::InvalidConfirmation)?;
        let (fresh_file_base, accepted_file_base, _) = match self
            .build_save_bases(
                &plan.path,
                plan.accepted_desired_path.as_ref(),
                &plan.replacement,
                &fresh_sources.environment,
                &plan.accepted_environment,
                &plan.accepted_path_source,
            )
            .await
        {
            Ok(bases) => bases,
            Err(_) => return Err(EditorError::InvalidConfirmation),
        };
        if document_with_overlay(fresh_file_base.clone(), &plan.overlay)?
            != fresh_sources.document
            || document_with_overlay(accepted_file_base.clone(), &plan.overlay)?
                != accepted_sources.document
        {
            return Err(EditorError::InvalidConfirmation);
        }
        let final_overlay = final_overlay_after_save(
            &plan.overlay,
            &entry_proofs,
            &fresh_file_base,
            &accepted_file_base,
            &fresh_sources.document,
            &accepted_sources.document,
        )?;
        if final_overlay != plan.final_overlay {
            return Err(EditorError::InvalidConfirmation);
        }
        let extension_overrides = lock(&self.state).extension_overrides.clone();
        let final_sources = self
            .build_candidate_from_lower_sources(
                &plan.replacement_lower_sources,
                plan.accepted_desired_path.as_ref(),
                plan.accepted_path_source.clone(),
                &plan.final_overlay,
                &extension_overrides,
            )
            .map_err(|_| EditorError::InvalidConfirmation)?;
        preflight_save_worker(scope)?;
        if !active_target_matches(
            scope,
            &self.state,
            plan.active_selected_path.as_ref(),
            &plan.path,
            plan.accepted_source_generation,
        ) {
            return Err(EditorError::InvalidConfirmation);
        }

        let entry_count = plan.overlay.len();
        let masked_paths: BTreeSet<_> = plan
            .entry_proofs
            .iter()
            .filter(|(_, proof)| proof.masked)
            .map(|(path, _)| path.clone())
            .collect();
        let own_published_bytes = plan.replacement.as_bytes().to_vec();
        let published_lower_sources = Arc::clone(&plan.replacement_lower_sources);
        let state = Arc::clone(&self.state);
        let worker_state = Arc::clone(&state);
        let worker_scope = scope.clone();
        let worker_active_path = plan.active_selected_path.clone();
        let worker_source_generation = plan.accepted_source_generation;
        let worker_path = plan.path.clone();
        #[cfg(test)]
        let publish_gate = lock(&self.blocking_publish_gate).clone();
        let published = tokio::task::spawn_blocking(move || {
            preflight_save_worker(&worker_scope)?;
            if !active_target_matches(
                &worker_scope,
                &worker_state,
                worker_active_path.as_ref(),
                &worker_path,
                worker_source_generation,
            ) {
                return Err(EditorError::InvalidConfirmation);
            }
            #[cfg(test)]
            if let Some(gate) = publish_gate {
                gate.wait();
            }
            if !active_target_matches(
                &worker_scope,
                &worker_state,
                worker_active_path.as_ref(),
                &worker_path,
                worker_source_generation,
            ) {
                return Err(EditorError::InvalidConfirmation);
            }
            preflight_save_worker(&worker_scope)?;
            super::persistence::publish_document_checked(
                &worker_path,
                &plan.accepted_regular,
                &plan.expected_observation,
                plan.replacement,
                || {
                    preflight_save_worker(&worker_scope)?;
                    if !active_target_matches(
                        &worker_scope,
                        &worker_state,
                        worker_active_path.as_ref(),
                        &worker_path,
                        worker_source_generation,
                    ) {
                        return Err(EditorError::InvalidConfirmation);
                    }
                    Ok(())
                },
            )
            .map_err(|error| match error {
                super::persistence::PublishDocumentError::Persistence(error) => {
                    persistence_error(error)
                }
                super::persistence::PublishDocumentError::Check(error) => error,
            })
        })
        .await
        .map_err(|_| save_error())??;

        let mut state_guard = lock(&state);
        {
            let state = &mut *state_guard;
            state.virtual_files.advance_epoch();
            if state.accepted_source_observation.as_ref() != Some(&published) {
                state.accepted_source_generation =
                    state.accepted_source_generation.wrapping_add(1);
            }
            state.accepted_source_observation = Some(published);
            state.accepted_lower_sources = Some(published_lower_sources);
            state.own_published_source = Some(super::OwnPublishedSource {
                bytes: own_published_bytes,
                accepted_source_generation: state.accepted_source_generation,
            });
            if plan.final_overlay != plan.overlay {
                state.overlay = plan.final_overlay;
                state.overlay_generation = plan
                    .next_overlay_generation
                    .expect("overlay removal reserves its generation before publication");
            }
            let (receipts, accepted_overlay) =
                (&mut state.save_receipts, &state.overlay);
            receipts.record_publication(&plan.overlay, accepted_overlay, &masked_paths);
            state.pending_save = None;
        }
        drop(state_guard);
        let CandidateSources {
            document: final_document,
            provenance: final_provenance,
            ..
        } = final_sources;
        self.update_proof_after_save(&selected, &final_document, final_provenance);
        Ok(SaveOutcome::Saved {
            entry_count,
            saved_but_masked: masked_paths.len(),
        })
    }
}
/// Immutable retained one-shot project save plan (`CFG-API-09`, `CQC-API-03`).
pub(super) struct ProjectSavePlan {
    pub(super) confirmation_key: Option<SaveConfirmationKey>,
    pub(super) canonical_cwd: PathBuf,
    pub(super) file: rcode_config_contract::ProjectFile,
    pub(super) source: rcode_protocol::OperationSource,
    pub(super) target_path: PathBuf,
    pub(super) expected_observation: crate::workspace::files::ProjectFileObservation,
    pub(super) replacement: String,
    pub(super) overlay: BTreeMap<Vec<String>, toml::Value>,
    pub(super) entry_masked: BTreeMap<Vec<String>, bool>,
    pub(super) overlay_generation: u64,
    pub(super) masking_source_generation: u64,
    pub(super) wtc_generation: u64,
    pub(super) required_grants: Vec<String>,
    pub(super) warnings: Vec<SaveWarning>,
    pub(super) has_confirmation_token: bool,
}

impl ProjectSavePlan {
    pub(super) fn masked_count(&self) -> usize {
        self.entry_masked.values().filter(|masked| **masked).count()
    }

    pub(super) fn masked_paths(&self) -> Vec<ConfigPath> {
        self.overlay
            .keys()
            .filter(|path| self.entry_masked.get(*path).copied().unwrap_or(false))
            .map(|path| overlay_config_path(path))
            .collect()
    }

    pub(super) fn paths(&self) -> Vec<ConfigPath> {
        self.overlay.keys().map(|path| overlay_config_path(path)).collect()
    }
}

/// Builds the immutable all-bucket project replacement document, sensitivity warnings, and
/// provenance-based masked flags without invoking validators, commands, or root reload.
#[allow(clippy::too_many_arguments)]
pub(super) fn build_project_save_plan(
    scope: &Scope,
    canonical_cwd: PathBuf,
    file: rcode_config_contract::ProjectFile,
    source: rcode_protocol::OperationSource,
    expected_observation: crate::workspace::files::ProjectFileObservation,
    overlay: BTreeMap<Vec<String>, toml::Value>,
    entry_masked: BTreeMap<Vec<String>, bool>,
    overlay_generation: u64,
    masking_source_generation: u64,
    wtc_generation: u64,
    required_grants: Vec<String>,
) -> Result<ProjectSavePlan, EditorError> {
    let target_path = crate::workspace::files::project_file_path(&canonical_cwd, file);
    let original = if expected_observation.is_missing() {
        ""
    } else {
        expected_observation
            .contents()
            .ok_or(EditorError::SourceUnavailable)?
    };
    let (replacement, formatting_loss) = plan_replacement(original, &overlay)?;
    let registry = scope.service::<BindingRegistry>();
    let mut sensitivity_cache = BTreeMap::new();
    let mut warnings_set = HashSet::new();
    for (path, raw_value) in &overlay {
        let mut sensitivity = SensitivityProof {
            paths: BTreeMap::new(),
            unclassifiable_array: false,
        };
        collect_sensitivity_paths(
            raw_value,
            &mut path.clone(),
            registry.as_deref(),
            &mut sensitivity_cache,
            &mut sensitivity,
        );
        warnings_set.extend(sensitivity_warnings(&sensitivity));
    }
    if entry_masked.values().any(|masked| *masked) {
        warnings_set.insert(SaveWarning::MaskedEntry);
    }
    if formatting_loss {
        warnings_set.insert(SaveWarning::ReplacedValueFormattingLoss);
    }
    let warnings = sorted_warnings(warnings_set);
    Ok(ProjectSavePlan {
        confirmation_key: None,
        canonical_cwd,
        file,
        source,
        target_path,
        expected_observation,
        replacement,
        overlay,
        entry_masked,
        overlay_generation,
        masking_source_generation,
        wtc_generation,
        required_grants,
        warnings,
        has_confirmation_token: false,
    })
}

/// Executes an already-admitted project save plan with atomic create-or-replace publication and
/// twice-invoked zero-I/O authorization cutoffs: once before any staging directory/file write and
/// once after the final file observation immediately before rename (`CFG-API-09`, `CFG-ACC-46`).
pub(super) async fn execute_project_save_plan(
    scope: &Scope,
    gate: Arc<dyn rcode_workspace_trust_contract::WorkspaceTrustGate>,
    plan: &ProjectSavePlan,
    masking_guard: Arc<dyn Fn() -> bool + Send + Sync>,
) -> Result<crate::workspace::files::ProjectFileObservation, EditorError> {
    preflight_save_worker(scope)?;
    if !masking_guard() {
        return Err(if plan.has_confirmation_token {
            EditorError::InvalidConfirmation
        } else {
            EditorError::InvalidInput
        });
    }
    let worker_scope = scope.clone();
    let worker_gate = Arc::clone(&gate);
    let cwd = plan.canonical_cwd.clone();
    let target_path = plan.target_path.clone();
    let expected = plan.expected_observation.clone();
    let replacement = plan.replacement.clone();
    let required_grants = plan.required_grants.clone();
    let wtc_generation = plan.wtc_generation;
    let failure_kind = if plan.has_confirmation_token {
        EditorError::InvalidConfirmation
    } else {
        EditorError::InvalidInput
    };
    tokio::task::spawn_blocking(move || {
        preflight_save_worker(&worker_scope)?;
        super::workspace::files::atomic_save_project(
            &target_path,
            &expected,
            &replacement,
            move || {
                preflight_save_worker(&worker_scope)?;
                if !masking_guard() {
                    return Err(failure_kind.clone());
                }
                let snapshot = worker_gate.snapshot(&cwd);
                if snapshot.generation != wtc_generation
                    || !required_grants
                        .iter()
                        .all(|grant| snapshot.is_granted(grant.as_str()))
                {
                    return Err(failure_kind.clone());
                }
                Ok(())
            },
        )
    })
    .await
    .map_err(|_| save_error())?
}

#[cfg(test)]
mod tests {
    use super::{
        candidate_path_is_masked, merge, CandidateSources, ConfigDocument, EditorError,
        PublishedSaveReceipts, Scope,
    };
    use serde_json::Value;
    use std::collections::{BTreeMap, BTreeSet};
    use std::path::Path;

    fn sources_with_assignments(assignments: Vec<Vec<String>>) -> CandidateSources {
        let environment = merge::EnvironmentSample::new(Vec::new(), assignments);
        let lower_config = std::sync::Arc::new(rcode_config_contract::LowerConfig::new(
            None,
            None,
            None,
            None,
            std::sync::Arc::new(super::ConfigDocument::new()),
            std::sync::Arc::new(BTreeMap::new()),
        ));
        let lower_sources = std::sync::Arc::new(super::super::LowerSources {
            preset_defaults: None,
            toml: None,
            preset_initial: std::sync::Arc::new(super::ConfigDocument::new()),
            environment: environment.clone(),
            environment_layer: super::super::lower::EnvironmentLayer::from_sample(
                &environment,
                "RCODE__",
            ),
            env_prefix: "RCODE__".to_string(),
            lower_config,
        });
        CandidateSources {
            document: super::ConfigDocument::new(),
            extension_conflicts: Vec::new(),
            higher_sources: super::ConfigDocument::new(),
            preset_overrides: super::ConfigDocument::new(),
            environment,
            provenance: super::super::provenance::CandidateProvenance::default(),
            lower_sources,
        }
    }

    #[test]
    fn nested_environment_assignment_masks_overlay_descendant() {
        let sources = sources_with_assignments(vec![vec![
            "service".to_string(),
            "settings".to_string(),
        ]]);
        let overlay = serde_json::json!({"settings": {"enabled": true}});
        assert!(candidate_path_is_masked(
            &sources,
            &["service".to_string()],
            &overlay,
        ));
    }
    #[test]
    fn save_plan_confirmation_paths_preserve_exact_overlay_and_masked_subset() {
        let plain = vec!["demo".to_string(), "plain".to_string()];
        let masked = vec!["demo".to_string(), "secret".to_string()];
        let overlay = BTreeMap::from([
            (masked.clone(), toml::Value::String("private".to_string())),
            (plain.clone(), toml::Value::Boolean(true)),
        ]);
        let proof = |masked| super::EntrySaveProof {
            masked,
            sensitivity: super::SensitivityProof {
                paths: BTreeMap::new(),
                unclassifiable_array: false,
            },
        };
        let entry_proofs =
            BTreeMap::from([(masked.clone(), proof(true)), (plain, proof(false))]);

        let (paths, masked_paths) = super::save_plan_paths(&overlay, &entry_proofs);

        assert_eq!(
            paths,
            vec![
                super::ConfigPath::new(["demo", "plain"]).unwrap(),
                super::ConfigPath::new(["demo", "secret"]).unwrap(),
            ]
        );
        assert_eq!(
            masked_paths,
            vec![super::ConfigPath::new(["demo", "secret"]).unwrap()]
        );
    }

    #[test]
    fn save_receipts_survive_unrelated_overlay_and_source_changes() {
        let masked_path = vec!["credential".to_string()];
        let retained_path = vec!["theme".to_string()];
        let mut saved_overlay = BTreeMap::new();
        saved_overlay.insert(
            masked_path.clone(),
            toml::Value::String("saved".to_string()),
        );
        saved_overlay.insert(
            retained_path.clone(),
            toml::Value::String("dark".to_string()),
        );
        let mut receipts = PublishedSaveReceipts::default();
        receipts.record_publication(
            &saved_overlay,
            &saved_overlay,
            &BTreeSet::from([masked_path.clone()]),
        );
        let saved_status = receipts.status(&saved_overlay);
        assert_eq!(saved_status.unsaved_entries, 0);
        assert_eq!(saved_status.saved_but_masked_entries, 1);
        assert!(saved_status.unsaved_paths.is_empty());
        assert_eq!(
            saved_status.saved_but_masked_paths,
            vec![super::ConfigPath::new(masked_path.iter()).unwrap()]
        );

        let mut after_unset = saved_overlay.clone();
        after_unset.remove(&masked_path);
        receipts.retain_overlay(&after_unset);
        let unset_status = receipts.status(&after_unset);
        assert_eq!(unset_status.unsaved_entries, 0);
        assert_eq!(unset_status.saved_but_masked_entries, 0);
        assert!(unset_status.unsaved_paths.is_empty());
        assert!(unset_status.saved_but_masked_paths.is_empty());

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("config.toml");
        std::fs::write(&path, "theme = \"dark\"\nother = 1\n").unwrap();
        let observation = super::super::persistence::observe_document(&path).unwrap();
        receipts.reconcile_source(Some(&observation));
        assert_eq!(receipts.status(&after_unset).unsaved_entries, 0);

        std::fs::write(&path, "theme = \"dark\"\nother = 2\n").unwrap();
        let observation = super::super::persistence::observe_document(&path).unwrap();
        receipts.reconcile_source(Some(&observation));
        assert_eq!(receipts.status(&after_unset).unsaved_entries, 0);

        std::fs::write(&path, "theme = \"light\"\nother = 2\n").unwrap();
        let observation = super::super::persistence::observe_document(&path).unwrap();
        receipts.reconcile_source(Some(&observation));
        let changed_status = receipts.status(&after_unset);
        assert_eq!(changed_status.unsaved_entries, 1);
        assert_eq!(
            changed_status.unsaved_paths,
            vec![super::ConfigPath::new(retained_path.iter()).unwrap()]
        );
    }

    #[test]
    fn table_overlay_preserves_file_siblings_and_replaces_arrays_atomically() {
        let original = "[demo.settings]\nkeep = 'file value'\nitems = [{ original = 1 }]\n";
        let path = vec!["demo".to_string(), "settings".to_string()];
        let value = toml::from_str::<toml::Value>(
            "value = { sub = { flag = 1 }, added = 'overlay value', items = [{ replacement = 2 }] }",
        )
        .expect("TOML value document parses")
        .get("value")
        .cloned()
        .expect("inline table overlay is present");
        let overlay = BTreeMap::from([(path, value)]);

        let (replacement, _) =
            super::plan_replacement(original, &overlay).expect("table overlay saves");
        let saved = merge::parse_toml_document(&replacement).expect("saved TOML parses");
        let settings = saved
            .get("demo")
            .and_then(|demo| demo.get("settings"))
            .expect("settings table remains present");
        assert_eq!(
            settings.get("keep").and_then(Value::as_str),
            Some("file value")
        );
        assert_eq!(
            settings.get("added").and_then(Value::as_str),
            Some("overlay value")
        );
        let items = settings
            .get("items")
            .and_then(Value::as_array)
            .expect("array value remains present");
        assert_eq!(items.len(), 1);
        assert_eq!(
            items[0].get("replacement").and_then(Value::as_i64),
            Some(2)
        );
        assert!(items[0].get("original").is_none());
    }

    #[test]
    fn empty_table_overlay_merges_tables_and_replaces_non_tables() {
        let original =
            "[demo]\nsettings = 'replace me'\n[demo.existing]\nkeep = 'file value'\n";
        let mut overlay = BTreeMap::new();
        overlay.insert(
            vec!["demo".to_string(), "settings".to_string()],
            toml::Value::Table(Default::default()),
        );
        overlay.insert(
            vec!["demo".to_string(), "existing".to_string()],
            toml::Value::Table(Default::default()),
        );

        let (replacement, _) =
            super::plan_replacement(original, &overlay).expect("empty tables save");
        let saved = merge::parse_toml_document(&replacement).expect("saved TOML parses");
        let demo = saved.get("demo").expect("demo table remains present");
        assert!(
            demo.get("settings")
                .and_then(Value::as_object)
                .is_some_and(serde_json::Map::is_empty)
        );
        assert_eq!(
            demo.get("existing")
                .and_then(|existing| existing.get("keep"))
                .and_then(Value::as_str),
            Some("file value")
        );
    }

    #[test]
    fn overlapping_table_overlay_edits_are_deterministic() {
        let original =
            "[demo.settings]\nkeep = 'file value'\n[demo.settings.child]\nkeep = 'child value'\n";
        let parent_path = vec!["demo".to_string(), "settings".to_string()];
        let child_path = vec![
            "demo".to_string(),
            "settings".to_string(),
            "child".to_string(),
            "flag".to_string(),
        ];
        let parent_value = toml::from_str::<toml::Value>(
            "value = { child = { flag = 1 }, added = 'overlay value' }",
        )
        .expect("TOML value document parses")
        .get("value")
        .cloned()
        .expect("parent table overlay is present");
        let child_value = toml::Value::Integer(2);
        let mut first = BTreeMap::new();
        first.insert(child_path.clone(), child_value.clone());
        first.insert(parent_path.clone(), parent_value.clone());
        let mut second = BTreeMap::new();
        second.insert(parent_path, parent_value);
        second.insert(child_path, child_value);

        let (first_replacement, _) =
            super::plan_replacement(original, &first).expect("overlapping overlay saves");
        let (second_replacement, _) =
            super::plan_replacement(original, &second).expect("overlapping overlay saves");
        assert_eq!(first_replacement, second_replacement);
        let saved =
            merge::parse_toml_document(&first_replacement).expect("saved TOML parses");
        let settings = saved
            .get("demo")
            .and_then(|demo| demo.get("settings"))
            .expect("settings table remains present");
        assert_eq!(
            settings.get("keep").and_then(Value::as_str),
            Some("file value")
        );
        assert_eq!(
            settings
                .get("child")
                .and_then(|child| child.get("keep"))
                .and_then(Value::as_str),
            Some("child value")
        );
        assert_eq!(
            settings
                .get("child")
                .and_then(|child| child.get("flag"))
                .and_then(Value::as_i64),
            Some(2)
        );
    }

    #[test]
    fn save_plan_selector_binding_requires_exact_raw_spelling() {
        let original = super::super::SelectedPath {
            raw: std::path::PathBuf::from("/x//next.toml"),
            resolved: std::path::PathBuf::from("/x/next.toml"),
        };
        let equivalent = super::super::SelectedPath {
            raw: std::path::PathBuf::from("/x/next.toml"),
            resolved: std::path::PathBuf::from("/x/next.toml"),
        };

        assert_ne!(original.raw.as_os_str(), equivalent.raw.as_os_str());
        assert_eq!(original.resolved, equivalent.resolved);
        assert!(!super::selected_path_binding_matches(
            Some(&original),
            Some(&equivalent),
        ));
    }

    #[cfg(unix)]
    #[test]
    fn active_snapshot_accepts_lexically_equivalent_path_spelling() {
        let selected = super::super::SelectedPath {
            raw: std::path::PathBuf::from("/x/next.toml"),
            resolved: std::path::PathBuf::from("/x/next.toml"),
        };

        assert!(super::selected_path_snapshot_matches(
            &selected,
            "/x//next.toml",
        ));
    }

    #[test]
    fn gate3_project_save_plan_binds_masking_generation_and_grants() {
        use rcode_config_contract::ProjectFile;
        use rcode_protocol::OperationSource;

        let dir = tempfile::tempdir().expect("tempdir");
        let cwd = dir.path().to_path_buf();
        let path = crate::workspace::files::project_file_path(&cwd, ProjectFile::Shared);
        let observation =
            crate::workspace::files::observe_project_file(&path).expect("missing observation");
        let scope = Scope::new_root(ConfigDocument::new());
        let overlay = BTreeMap::from([
            (vec!["ui".to_string(), "theme".to_string()], toml::Value::Integer(1)),
            (vec!["ui".to_string(), "font".to_string()], toml::Value::Integer(2)),
        ]);
        let masked = BTreeMap::from([
            (vec!["ui".to_string(), "theme".to_string()], false),
            (vec!["ui".to_string(), "font".to_string()], true),
        ]);
        let grants = vec!["config.shared".to_string()];
        let plan = super::build_project_save_plan(
            &scope,
            cwd,
            ProjectFile::Shared,
            OperationSource::Internal,
            observation,
            overlay,
            masked,
            7,
            99,
            41,
            grants.clone(),
        )
        .expect("plan builds");

        assert_eq!(plan.overlay_generation, 7);
        assert_eq!(plan.masking_source_generation, 99);
        assert_eq!(plan.wtc_generation, 41);
        assert_eq!(plan.required_grants, grants);
        assert_eq!(plan.masked_count(), 1);
        assert_eq!(plan.masked_paths(), vec![super::overlay_config_path(&["ui".into(), "font".into()])]);
        assert_eq!(plan.paths().len(), 2);
    }

    struct Gate3SaveGate {
        granted: bool,
    }

    impl rcode_workspace_trust_contract::WorkspaceTrustGate for Gate3SaveGate {
        fn snapshot(&self, _canonical_cwd: &Path) -> rcode_workspace_trust_contract::WorkspaceTrustSnapshot {
            rcode_workspace_trust_contract::WorkspaceTrustSnapshot {
                generation: 41,
                permission_version: 1,
                permissions: if self.granted {
                    BTreeSet::from(["config.shared".to_string()])
                } else {
                    BTreeSet::new()
                },
                revocation_generations: BTreeMap::new(),
                revocations_known: true,
            }
        }

        fn load<'a>(
            &'a self,
            _canonical_cwd: &'a Path,
        ) -> rcode_workspace_trust_contract::WorkspaceTrustFuture<'a, rcode_workspace_trust_contract::WorkspaceTrustSnapshot>
        {
            Box::pin(async move { Ok(self.snapshot(Path::new(""))) })
        }
    }

    #[tokio::test]
    async fn gate3_execute_project_save_checks_masking_and_grants_at_cutoffs() {
        use rcode_config_contract::ProjectFile;
        use rcode_protocol::OperationSource;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let dir = tempfile::tempdir().expect("tempdir");
        let cwd = std::fs::canonicalize(dir.path()).expect("canonical cwd");
        let target_path =
            crate::workspace::files::project_file_path(&cwd, ProjectFile::Shared);
        let observation = crate::workspace::files::observe_project_file(&target_path)
            .expect("missing observation");
        let scope = Scope::new_root(ConfigDocument::new());
        let plan = super::build_project_save_plan(
            &scope,
            cwd.clone(),
            ProjectFile::Shared,
            OperationSource::Internal,
            observation,
            BTreeMap::from([(vec!["ordinary".to_string()], toml::Value::Integer(3))]),
            BTreeMap::from([(vec!["ordinary".to_string()], false)]),
            1,
            99,
            41,
            vec!["config.shared".to_string()],
        )
        .expect("plan builds");

        // Pre-spawn and pre-staging pass; final pre-rename masking fence fails and removes temp.
        let calls = AtomicUsize::new(0);
        let guard = std::sync::Arc::new(move || calls.fetch_add(1, Ordering::SeqCst) < 2);
        let denied = super::execute_project_save_plan(
            &scope,
            std::sync::Arc::new(Gate3SaveGate { granted: true }),
            &plan,
            guard,
        )
        .await
        .expect_err("final masking fence must reject before rename");
        assert_eq!(denied, EditorError::InvalidInput);
        let target_dir = target_path.parent().expect("target parent");
        let leftover = std::fs::read_dir(target_dir)
            .map(|entries| entries.count())
            .unwrap_or(0);
        assert_eq!(leftover, 0, "unpublished staging temp must be removed");
        assert!(crate::workspace::files::observe_project_file(&target_path)
            .expect("observe")
            .is_missing());

        // Permission data check inside authorize rejects before creating `.rcode` or files.
        let err = super::execute_project_save_plan(
            &scope,
            std::sync::Arc::new(Gate3SaveGate { granted: false }),
            &plan,
            std::sync::Arc::new(|| true),
        )
        .await
        .expect_err("missing grant must reject");
        assert_eq!(err, EditorError::InvalidInput);
        assert!(crate::workspace::files::observe_project_file(&target_path)
            .expect("observe")
            .is_missing());
        let remaining = std::fs::read_dir(target_dir)
            .map(|entries| entries.count())
            .unwrap_or(0);
        assert_eq!(remaining, 0, "denied pre-staging check writes no staging file");
    }
}
