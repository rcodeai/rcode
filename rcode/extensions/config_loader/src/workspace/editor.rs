//! Project temporary-overlay drafts, scoped status/save, and project VFS bridges
//! (`CFG-API-09`, `CFG-API-11`, `CFG-API-13`, `CQC-API-03`).

use crate::transaction::{
    build_project_save_plan, execute_project_save_plan, remove_overlay_entry, set_overlay_entry,
    OverlayEdit, ProjectSavePlan, PublishedSaveReceipts,
};
use crate::workspace::build::{filter_workspace_layer_document, WorkspaceRawLayers};
use crate::{lock, LoaderCore, LowerSources, Scope};
use rcode_config_contract::{
    BindingGraph, EditorError, FieldSourceEvidence, ProjectEditOutcome, ProjectFile,
    ProjectSaveOutcome, ProjectTarget, PresentationMetadata, SaveConfirmation, SaveConfirmationKey,
    SaveStatus, SaveWarning, SourceFlags, SourcedConfigRead,
};
use rcode_core::{ConfigDocument, ConfigPath, ConfigSnapshot, CoreError};
use rcode_protocol::OperationSource;
use rcode_workspace_trust_contract::{
    WorkspaceTrustGate, WorkspaceTrustSnapshot, PERMISSION_CONFIG_LOCAL,
    PERMISSION_CONFIG_LOCAL_MCP, PERMISSION_CONFIG_LOCAL_SKILLS, PERMISSION_CONFIG_SHARED,
    PERMISSION_CONFIG_SHARED_MCP, PERMISSION_CONFIG_SHARED_SKILLS,
};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use super::super::provenance::{CandidateProvenance, SourceLayer};

/// One target bucket's save-receipt and one-shot confirmation bookkeeping.
#[derive(Default)]
pub(crate) struct ProjectSaveBookkeeping {
    inner: Mutex<ProjectBookkeepingInner>,
}

#[derive(Default)]
struct ProjectBookkeepingInner {
    shared_receipts: PublishedSaveReceipts,
    local_receipts: PublishedSaveReceipts,
    shared_pending: Option<ProjectSavePlan>,
    local_pending: Option<ProjectSavePlan>,
}

impl ProjectBookkeepingInner {
    fn receipts_mut(&mut self, file: ProjectFile) -> &mut PublishedSaveReceipts {
        match file {
            ProjectFile::Shared => &mut self.shared_receipts,
            ProjectFile::Local => &mut self.local_receipts,
        }
    }

    fn pending_mut(&mut self, file: ProjectFile) -> &mut Option<ProjectSavePlan> {
        match file {
            ProjectFile::Shared => &mut self.shared_pending,
            ProjectFile::Local => &mut self.local_pending,
        }
    }
}

impl ProjectSaveBookkeeping {
    pub(crate) fn combined_status(
        &self,
        shared_overlay: &BTreeMap<Vec<String>, toml::Value>,
        local_overlay: &BTreeMap<Vec<String>, toml::Value>,
    ) -> SaveStatus {
        let inner = super::super::lock(&self.inner);
        let shared = inner.shared_receipts.status(shared_overlay);
        let local = inner.local_receipts.status(local_overlay);
        let mut unsaved_paths = shared.unsaved_paths;
        unsaved_paths.extend(local.unsaved_paths);
        let mut saved_but_masked_paths = shared.saved_but_masked_paths;
        saved_but_masked_paths.extend(local.saved_but_masked_paths);
        SaveStatus {
            unsaved_entries: unsaved_paths.len(),
            saved_but_masked_entries: saved_but_masked_paths.len(),
            unsaved_paths,
            saved_but_masked_paths,
        }
    }

    fn retain_receipts(&self, file: ProjectFile, overlay: &BTreeMap<Vec<String>, toml::Value>) {
        super::super::lock(&self.inner)
            .receipts_mut(file)
            .retain_overlay(overlay);
    }

    fn set_pending(&self, plan: ProjectSavePlan) {
        super::super::lock(&self.inner)
            .pending_mut(plan.file)
            .replace(plan);
    }

    fn take_matching_pending(
        &self,
        file: ProjectFile,
        key: &SaveConfirmationKey,
        source: OperationSource,
        canonical_cwd: &Path,
    ) -> Option<ProjectSavePlan> {
        let mut inner = super::super::lock(&self.inner);
        let slot = inner.pending_mut(file);
        let matches = slot.as_ref().is_some_and(|plan| {
            plan.confirmation_key.as_ref() == Some(key)
                && plan.source == source
                && plan.canonical_cwd.as_path() == canonical_cwd
                && plan.file == file
        });
        if matches {
            slot.take()
        } else {
            None
        }
    }

    fn clear_pending(&self, file: ProjectFile) {
        super::super::lock(&self.inner).pending_mut(file).take();
    }

    fn record_publication(
        &self,
        file: ProjectFile,
        saved_overlay: &BTreeMap<Vec<String>, toml::Value>,
        final_overlay: &BTreeMap<Vec<String>, toml::Value>,
        masked_paths: &BTreeSet<Vec<String>>,
    ) {
        super::super::lock(&self.inner)
            .receipts_mut(file)
            .record_publication(saved_overlay, final_overlay, masked_paths);
    }
}

/// CAS binding of one project VFS token to an exact accepted workspace publication (`CFG-API-11`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ProjectVfsBinding {
    pub(crate) instance: usize,
    pub(crate) revision: u64,
    pub(crate) temp_generation: u64,
    pub(crate) trust_generation: Option<u64>,
}

/// Cutoff capture consumed by the `config://project/{shared,local}/values` provider (`CFG-API-11`).
pub(crate) struct ProjectCutoffCapture {
    pub(crate) selected: Arc<ConfigSnapshot>,
    pub(crate) field_sources: Option<Vec<FieldSourceEvidence>>,
    pub(crate) shadowed_by_higher: Option<bool>,
    pub(crate) revision: u64,
    pub(crate) binding: ProjectVfsBinding,
}

/// Admission outcome classes for project VFS writes (`CFG-API-11`, `CFG-ACC-47`).
pub(crate) enum ProjectVfsStageError {
    Target,
    FieldScope,
    Permission,
    Validation,
    Editor(EditorError),
}

pub(crate) enum ProjectSaveDisposition {
    Reply(ProjectSaveOutcome),
    Ready(ProjectSavePlan),
}

pub(crate) enum ProjectSaveRequest {
    Ready(ProjectSavePlan),
    Confirm(SaveConfirmation),
}

fn gate_for(scope: &Scope) -> Option<Arc<dyn WorkspaceTrustGate>> {
    scope.service::<dyn WorkspaceTrustGate>()
}

fn canonical_target_cwd(raw: &Path) -> Option<PathBuf> {
    std::fs::canonicalize(raw).ok()
}

fn field_scope_allows(graph: &BindingGraph, path: &ConfigPath) -> bool {
    graph.enclosing_field_scope(path) == Some(rcode_config_contract::FieldScope::Workspace)
}

fn valid_project_path(segments: &[String]) -> bool {
    if segments.is_empty() || segments.iter().any(String::is_empty) {
        return false;
    }
    if segments[0] == "workspace_trust" {
        return false;
    }
    if segments[0] == "config_loader"
        && (segments.len() == 1
            || matches!(segments.get(1).map(String::as_str), Some("path" | "env_prefix")))
    {
        return false;
    }
    true
}

fn region_permissions_for_path(segments: &[String], file: ProjectFile) -> Vec<&'static str> {
    let (base, skills, mcp) = match file {
        ProjectFile::Shared => (
            PERMISSION_CONFIG_SHARED,
            PERMISSION_CONFIG_SHARED_SKILLS,
            PERMISSION_CONFIG_SHARED_MCP,
        ),
        ProjectFile::Local => (
            PERMISSION_CONFIG_LOCAL,
            PERMISSION_CONFIG_LOCAL_SKILLS,
            PERMISSION_CONFIG_LOCAL_MCP,
        ),
    };
    if segments.len() >= 2 && segments[0] == "skills" && segments[1] == "items" {
        vec![skills]
    } else if segments.len() == 1 && segments[0] == "skills" {
        vec![base, skills]
    } else if segments.len() >= 2 && segments[0] == "mcp" && segments[1] == "servers" {
        vec![mcp]
    } else if segments.len() == 1 && segments[0] == "mcp" {
        vec![base, mcp]
    } else {
        vec![base]
    }
}

fn required_grants_for_overlay(
    overlay: &BTreeMap<Vec<String>, toml::Value>,
    file: ProjectFile,
) -> Vec<String> {
    let mut grants = BTreeSet::new();
    for path in overlay.keys() {
        for grant in region_permissions_for_path(path, file) {
            grants.insert(grant.to_string());
        }
    }
    grants.into_iter().collect()
}

fn grants_allowed(snapshot: &WorkspaceTrustSnapshot, grants: &[String]) -> bool {
    grants.iter().all(|grant| snapshot.is_granted(grant))
}

fn path_grants_allowed(snapshot: &WorkspaceTrustSnapshot, path: &[String], file: ProjectFile) -> bool {
    region_permissions_for_path(path, file)
        .iter()
        .all(|grant| snapshot.is_granted(*grant))
}

fn bucket_entry_admitted(
    path: &[String],
    graph: &BindingGraph,
    snapshot: &WorkspaceTrustSnapshot,
    file: ProjectFile,
) -> bool {
    valid_project_path(path)
        && field_scope_allows(graph, &ConfigPath::new(path.iter().map(String::as_str)).expect("nonempty path"))
        && path_grants_allowed(snapshot, path, file)
}

fn stamp_entry_admitted(
    path: &[String],
    stamps: Option<&BTreeMap<String, u64>>,
    trust: &WorkspaceTrustSnapshot,
    file: ProjectFile,
) -> bool {
    if !trust.revocations_known || trust.generation == 0 {
        return false;
    }
    region_permissions_for_path(path, file)
        .iter()
        .all(|grant| {
            trust.is_granted(grant)
                && trust
                    .revocation_generations
                    .get(*grant)
                    .copied()
                    .unwrap_or(0)
                    <= stamps
                        .and_then(|map| map.get(*grant))
                        .copied()
                        .unwrap_or(0)
        })
}

fn prune_bucket_with_stamps(
    overlay: &BTreeMap<Vec<String>, toml::Value>,
    prior_stamps: &BTreeMap<Vec<String>, BTreeMap<String, u64>>,
    graph: &BindingGraph,
    trust: &WorkspaceTrustSnapshot,
    file: ProjectFile,
) -> BTreeMap<Vec<String>, toml::Value> {
    overlay
        .iter()
        .filter(|(path, _)| {
            bucket_entry_admitted(path, graph, trust, file)
                && stamp_entry_admitted(path, prior_stamps.get(path.as_slice()), trust, file)
        })
        .map(|(path, value)| (path.clone(), value.clone()))
        .collect()
}

fn admission_stamps_for_map(
    next: &BTreeMap<Vec<String>, toml::Value>,
    prior_stamps: &BTreeMap<Vec<String>, BTreeMap<String, u64>>,
    prior_overlay: &BTreeMap<Vec<String>, toml::Value>,
    trust: &WorkspaceTrustSnapshot,
    file: ProjectFile,
    refresh_paths: &BTreeSet<Vec<String>>,
) -> BTreeMap<Vec<String>, BTreeMap<String, u64>> {
    let mut out = BTreeMap::new();
    for (path, value) in next {
        let unchanged = !refresh_paths.contains(path)
            && prior_overlay.get(path) == Some(value)
            && prior_stamps.contains_key(path);
        let stamps = if unchanged {
            prior_stamps.get(path).cloned().unwrap_or_default()
        } else {
            region_permissions_for_path(path, file)
                .into_iter()
                .map(|grant| {
                    (
                        grant.to_string(),
                        trust
                            .revocation_generations
                            .get(grant)
                            .copied()
                            .unwrap_or(0),
                    )
                })
                .collect()
        };
        out.insert(path.clone(), stamps);
    }
    out
}

fn current_masking_source_generation(core: &LoaderCore, entry: &super::WorkspaceEntry) -> u64 {
    use std::hash::{Hash, Hasher};
    let local_gen = entry.masking_source_generation();
    let shared_temp_gen = entry.temp_snapshot(ProjectFile::Shared).1;
    let local_temp_gen = entry.temp_snapshot(ProjectFile::Local).1;
    let root_gens = {
        let state = lock(&core.state);
        (
            state.overlay_generation,
            state.accepted_source_generation,
            state.accepted_extension_generation,
        )
    };
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    (local_gen, shared_temp_gen, local_temp_gen, root_gens).hash(&mut hasher);
    hasher.finish()
}

fn map_core_project_error(error: CoreError) -> EditorError {
    match error {
        CoreError::ConfigObserverPanicked { observer_id, version } => {
            EditorError::TerminalObserverPanic {
                observer_id,
                effective_version: version,
            }
        }
        CoreError::Cancelled => EditorError::Cancelled,
        CoreError::ConfigReloadRejected { reason } => EditorError::ValidationRejected(reason),
        _ => EditorError::ValidationRejected(crate::loader_diagnostic(
            "project",
            "candidate_rejected",
            "adjust the project setting value or permissions and retry",
        )),
    }
}

/// Active published workspace read for scoped inspection (including provisional fallback reads).
pub(crate) fn active_workspace_read(
    core: &LoaderCore,
    canonical_cwd: &Path,
) -> Option<Arc<SourcedConfigRead>> {
    let state = lock(&core.state);
    state
        .workspace
        .workspace_read(canonical_cwd)
        .map(|(_, read)| read)
}

/// Aggregated project `Temp` save status over both buckets of one workspace (`CFG-API-09`).
pub(crate) fn project_status_save(
    core: &LoaderCore,
    canonical_cwd: &Path,
) -> Option<SaveStatus> {
    let entry = {
        let state = lock(&core.state);
        state.workspace.lookup(canonical_cwd)?
    };
    let (shared_map, _) = entry.temp_snapshot(ProjectFile::Shared);
    let (local_map, _) = entry.temp_snapshot(ProjectFile::Local);
    Some(entry.save_bookkeeping.combined_status(&shared_map, &local_map))
}

fn value_at_path<'a>(document: &'a ConfigDocument, segments: &[String]) -> Option<&'a Value> {
    let (first, rest) = segments.split_first()?;
    let mut value = document.get(first)?;
    for segment in rest {
        value = value.as_object()?.get(segment)?;
    }
    Some(value)
}

fn unescape_escaped_literals(value: &mut Value) {
    match value {
        Value::String(text) => {
            crate::strip_escaped_command_literal(text);
        }
        Value::Array(items) => items.iter_mut().for_each(unescape_escaped_literals),
        Value::Object(map) => map.values_mut().for_each(unescape_escaped_literals),
        _ => {}
    }
}

struct LayerInput {
    layer: SourceLayer,
    document: ConfigDocument,
}

struct PureMerge {
    #[cfg(test)]
    document: ConfigDocument,
    provenance: CandidateProvenance,
}

fn merge_layer_list(layers: &[LayerInput], max_rank: u8) -> PureMerge {
    let mut document = ConfigDocument::new();
    let mut provenance = CandidateProvenance::default();
    for layer in layers {
        if layer.layer.rank() <= max_rank {
            provenance.merge_layer(&layer.document, layer.layer);
            crate::merge::merge_document(&mut document, layer.document.clone());
        }
    }
    for value in document.values_mut() {
        unescape_escaped_literals(value);
    }
    provenance.mark_commands(&document);
    provenance.matches_document(&document);
    PureMerge {
        #[cfg(test)]
        document,
        provenance,
    }
}

fn global_overlay_document(overlay: &BTreeMap<Vec<String>, toml::Value>) -> Option<ConfigDocument> {
    crate::transaction::overlay_document(overlay).ok()
}

/// Builds the pure (non-command-resolving, non-validating) ordered workspace layer list from
/// immutable accepted raw sources, Global Temp, and flat/FieldScope-filtered project layers.
fn pure_workspace_layers(
    lower: &LowerSources,
    global_extension: &ConfigDocument,
    global_overlay: &ConfigDocument,
    raw: &WorkspaceRawLayers,
    graph: &BindingGraph,
    trust: &WorkspaceTrustSnapshot,
    simulated_shared_file: Option<ConfigDocument>,
    simulated_local_file: Option<ConfigDocument>,
) -> Vec<LayerInput> {
    let mut layers = Vec::new();
    if let Some(defaults) = lower.preset_defaults.as_deref() {
        layers.push(LayerInput {
            layer: SourceLayer::PresetDefault,
            document: defaults.clone(),
        });
    }
    if let Some(toml_doc) = lower.toml.as_deref() {
        layers.push(LayerInput {
            layer: SourceLayer::File,
            document: toml_doc.clone(),
        });
    }
    layers.push(LayerInput {
        layer: SourceLayer::PresetOverride,
        document: (*lower.preset_initial).clone(),
    });
    layers.push(LayerInput {
        layer: SourceLayer::Environment,
        document: lower.environment_layer.document().clone(),
    });
    layers.push(LayerInput {
        layer: SourceLayer::ExtensionOverride,
        document: global_extension.clone(),
    });

    let shared_file_doc = simulated_shared_file.or_else(|| raw.shared_file.clone());
    let local_file_doc = simulated_local_file.or_else(|| raw.local_file.clone());

    if let Some(doc) = shared_file_doc.as_ref() {
        if let Ok(filtered) = filter_workspace_layer_document(
            doc,
            SourceLayer::ProjectSharedFile,
            graph,
            trust,
            ProjectFile::Shared,
        ) {
            layers.push(LayerInput {
                layer: SourceLayer::ProjectSharedFile,
                document: filtered,
            });
        }
    }
    for (doc, layer, file) in [
        (
            &raw.shared_extension,
            SourceLayer::ProjectSharedExtension,
            ProjectFile::Shared,
        ),
        (
            &raw.shared_temp,
            SourceLayer::ProjectSharedTemporaryOverlay,
            ProjectFile::Shared,
        ),
    ] {
        if let Ok(filtered) = filter_workspace_layer_document(doc, layer, graph, trust, file) {
            layers.push(LayerInput {
                layer,
                document: filtered,
            });
        }
    }
    if let Some(doc) = local_file_doc.as_ref() {
        if let Ok(filtered) = filter_workspace_layer_document(
            doc,
            SourceLayer::ProjectLocalFile,
            graph,
            trust,
            ProjectFile::Local,
        ) {
            layers.push(LayerInput {
                layer: SourceLayer::ProjectLocalFile,
                document: filtered,
            });
        }
    }
    for (doc, layer, file) in [
        (
            &raw.local_extension,
            SourceLayer::ProjectLocalExtension,
            ProjectFile::Local,
        ),
        (
            &raw.local_temp,
            SourceLayer::ProjectLocalTemporaryOverlay,
            ProjectFile::Local,
        ),
    ] {
        if let Ok(filtered) = filter_workspace_layer_document(doc, layer, graph, trust, file) {
            layers.push(LayerInput {
                layer,
                document: filtered,
            });
        }
    }
    layers.push(LayerInput {
        layer: SourceLayer::TemporaryOverlay,
        document: global_overlay.clone(),
    });
    layers
}

fn higher_layer_masks_file(flags: SourceFlags, target_file: ProjectFile) -> bool {
    let common = flags.temporary_overlay
        || flags.project_local_temporary_overlay
        || flags.project_local_extension;
    match target_file {
        ProjectFile::Local => common,
        ProjectFile::Shared => {
            common
                || flags.project_local_file
                || flags.project_shared_temporary_overlay
                || flags.project_shared_extension
        }
    }
}

fn entry_masked_in_simulation(
    provenance: &CandidateProvenance,
    value: &toml::Value,
    path: &mut Vec<String>,
    target_file: ProjectFile,
) -> bool {
    match provenance.flags_for_segments(path) {
        Some(flags) if !higher_layer_masks_file(flags, target_file) => {}
        _ => return true,
    }
    match value {
        toml::Value::Table(table) => {
            for (key, child) in table {
                path.push(key.clone());
                let masked = entry_masked_in_simulation(provenance, child, path, target_file);
                path.pop();
                if masked {
                    return true;
                }
            }
            false
        }
        _ => false,
    }
}

impl LoaderCore {
    async fn build_private_project_candidate(
        &self,
        scope: &Scope,
        graph: &BindingGraph,
        entry: &super::WorkspaceEntry,
        canonical: &Path,
        file: ProjectFile,
        candidate_map: &BTreeMap<Vec<String>, toml::Value>,
        trust: &WorkspaceTrustSnapshot,
        gate: &Arc<dyn WorkspaceTrustGate>,
    ) -> Result<super::build::WorkspaceCandidateBuild, CoreError> {
        let mut raw = entry.raw_layers_snapshot()?;
        let temp_doc = super::temp_document(candidate_map)?;
        match file {
            ProjectFile::Shared => raw.shared_temp = temp_doc,
            ProjectFile::Local => raw.local_temp = temp_doc,
        }
        let (lower_sources, selected_path, selected_path_source, global_overrides, global_overlay, version) = {
            let state = lock(&self.state);
            let lower_sources = state
                .accepted_lower_sources
                .clone()
                .ok_or(CoreError::Cancelled)?;
            (
                lower_sources,
                state.accepted_desired_path.clone(),
                state.accepted_path_source,
                state.extension_overrides.clone(),
                state.overlay.clone(),
                state.workspace.next_version(),
            )
        };
        let inputs = super::build::WorkspaceBuildInputs {
            lower_sources: &lower_sources,
            selected_path: selected_path.as_ref(),
            selected_path_source,
            extension_overrides: &global_overrides,
            global_overlay: &global_overlay,
            raw: &raw,
            graph,
            trust: Some(trust),
            gate: Some(gate.as_ref()),
            canonical_cwd: canonical,
        };
        // Strict explicit-mutation build: `prior: None` forbids last-good substitution, and no
        // accepted Temp/source slot is mutated before commit.
        let mut candidate = self.build_workspace_candidate(&inputs, version, None).await?;
        let prior_build = entry.vfs_publication(file).map(|published| published.build);
        let prior_provenance = prior_build.as_ref().map(|build| build.provenance());
        super::build::validate_workspace_candidate(
            scope,
            graph,
            &mut candidate.merged_document,
            prior_provenance,
            trust,
        )
        .await?;
        Ok(candidate)
    }

    /// Editor `set_project`/`unset_project` staging under the already-held transaction guard.
    pub(crate) async fn update_project_editor(
        &self,
        scope: &Scope,
        target: &ProjectTarget,
        path: ConfigPath,
        value: Option<toml::Value>,
    ) -> Result<ProjectEditOutcome, EditorError> {
        crate::editor::preflight_terminal(scope)?;
        if !valid_project_path(path.segments())
            || value.as_ref().is_some_and(crate::editor::contains_executable_string)
        {
            return Err(EditorError::InvalidInput);
        }
        let canonical = tokio::fs::canonicalize(&target.canonical_cwd)
            .await
            .map_err(|_| EditorError::SourceUnavailable)?;
        let entry = {
            let state = lock(&self.state);
            state
                .workspace
                .lookup(&canonical)
                .ok_or(EditorError::SourceUnavailable)?
        };
        let _continuation = entry.retain_continuation();
        let gate = gate_for(scope).ok_or(EditorError::SourceUnavailable)?;
        let graph = crate::editor_read::verified_graph(scope)?;
        if !field_scope_allows(&graph, &path) {
            return Err(EditorError::InvalidInput);
        }
        let snapshot = gate.snapshot(&canonical);
        if !path_grants_allowed(&snapshot, path.segments(), target.file)
            || !snapshot.revocations_known
            || snapshot.generation == 0
        {
            return Err(EditorError::InvalidInput);
        }
        let (current_map, base_temp_gen) = entry.temp_snapshot(target.file);
        let prior_stamps = entry.temp_stamps(target.file);
        let (base_revision, _) = entry.publication_pair();
        let mut next_map = prune_bucket_with_stamps(
            &current_map,
            &prior_stamps,
            &graph,
            &snapshot,
            target.file,
        );
        let mut refresh_paths = BTreeSet::new();
        match value {
            Some(value) => {
                set_overlay_entry(&mut next_map, path.segments(), value);
                refresh_paths.insert(path.segments().to_vec());
            }
            None => remove_overlay_entry(&mut next_map, path.segments()),
        }
        let next_stamps = admission_stamps_for_map(
            &next_map,
            &prior_stamps,
            &current_map,
            &snapshot,
            target.file,
            &refresh_paths,
        );
        let candidate = self
            .build_private_project_candidate(
                scope,
                &graph,
                &entry,
                &canonical,
                target.file,
                &next_map,
                &snapshot,
                &gate,
            )
            .await
            .map_err(map_core_project_error)?;
        let now_trust = gate.snapshot(&canonical);
        if now_trust.generation != snapshot.generation
            || !path_grants_allowed(&now_trust, path.segments(), target.file)
        {
            return Err(EditorError::InvalidInput);
        }
        let read = candidate.full_sourced_read();
        let build = Arc::new(candidate);
        match entry.commit_private_candidate(
            read,
            build,
            &[(target.file, next_map.clone(), next_stamps)],
            &[(target.file, base_temp_gen)],
            base_revision,
            snapshot.generation,
        ) {
            Some(revision) => {
                lock(&self.state).virtual_files.advance_epoch();
                entry
                    .save_bookkeeping
                    .retain_receipts(target.file, &next_map);
                Ok(ProjectEditOutcome {
                    canonical_cwd: canonical,
                    file: target.file,
                    revision,
                })
            }
            None => Err(EditorError::Conflict),
        }
    }

    /// Atomic project VFS stage + strict rebuild + private-candidate commit (`CFG-API-11`).
    pub(crate) async fn stage_project_vfs_edits(
        &self,
        scope: &Scope,
        target: &ProjectTarget,
        edits: Vec<OverlayEdit>,
        graph: &BindingGraph,
        expected_binding: &ProjectVfsBinding,
    ) -> Result<u64, ProjectVfsStageError> {
        crate::editor::preflight_terminal(scope).map_err(ProjectVfsStageError::Editor)?;
        let canonical = canonical_target_cwd(&target.canonical_cwd)
            .ok_or(ProjectVfsStageError::Target)?;
        let entry = {
            let state = lock(&self.state);
            state
                .workspace
                .lookup(&canonical)
                .ok_or(ProjectVfsStageError::Target)?
        };
        let _continuation = entry.retain_continuation();
        let gate = gate_for(scope).ok_or(ProjectVfsStageError::Target)?;
        let conflict = || {
            ProjectVfsStageError::Editor(rcode_config_contract::EditorError::Conflict)
        };
        if let Some(published) = entry.vfs_publication(target.file) {
            if published.instance != expected_binding.instance
                || published.revision != expected_binding.revision
                || published.temp_generation != expected_binding.temp_generation
                || published.trust_generation != expected_binding.trust_generation
            {
                return Err(conflict());
            }
        } else {
            return Err(ProjectVfsStageError::Target);
        }
        let snapshot = gate.snapshot(&canonical);
        if !snapshot.revocations_known || snapshot.generation == 0 {
            return Err(ProjectVfsStageError::Permission);
        }
        for edit in &edits {
            let path = edit.path();
            if !valid_project_path(path.segments())
                || !field_scope_allows(graph, path)
            {
                return Err(ProjectVfsStageError::FieldScope);
            }
        }
        let required: BTreeSet<String> = edits
            .iter()
            .flat_map(|edit| {
                region_permissions_for_path(edit.path().segments(), target.file)
                    .into_iter()
                    .map(str::to_string)
            })
            .collect();
        if !required.iter().all(|grant| snapshot.is_granted(grant)) {
            return Err(ProjectVfsStageError::Permission);
        }
        let (current_map, current_gen) = entry.temp_snapshot(target.file);
        if current_gen != expected_binding.temp_generation {
            return Err(conflict());
        }
        let prior_stamps = entry.temp_stamps(target.file);
        let mut next_map = prune_bucket_with_stamps(
            &current_map,
            &prior_stamps,
            graph,
            &snapshot,
            target.file,
        );
        let mut refresh_paths = BTreeSet::new();
        for edit in &edits {
            match edit {
                OverlayEdit::Set(path, value) => {
                    set_overlay_entry(&mut next_map, path.segments(), value.clone());
                    refresh_paths.insert(path.segments().to_vec());
                }
                OverlayEdit::Remove(path) => {
                    remove_overlay_entry(&mut next_map, path.segments())
                }
            }
        }
        let next_stamps = admission_stamps_for_map(
            &next_map,
            &prior_stamps,
            &current_map,
            &snapshot,
            target.file,
            &refresh_paths,
        );
        let candidate = self
            .build_private_project_candidate(
                scope,
                graph,
                &entry,
                &canonical,
                target.file,
                &next_map,
                &snapshot,
                &gate,
            )
            .await
            .map_err(|error| match error {
                CoreError::ConfigReloadRejected { .. } => ProjectVfsStageError::Validation,
                other => ProjectVfsStageError::Editor(map_core_project_error(other)),
            })?;
        let now_trust = gate.snapshot(&canonical);
        if now_trust.generation != snapshot.generation
            || !required.iter().all(|grant| now_trust.is_granted(grant))
        {
            return Err(ProjectVfsStageError::Permission);
        }
        let read = candidate.full_sourced_read();
        let build = Arc::new(candidate);
        entry
            .commit_private_candidate(
                read,
                build,
                &[(target.file, next_map.clone(), next_stamps)],
                &[(target.file, expected_binding.temp_generation)],
                expected_binding.revision,
                snapshot.generation,
            )
            .ok_or_else(conflict)
            .inspect(|_| {
                entry
                    .save_bookkeeping
                    .retain_receipts(target.file, &next_map);
            })
    }

    pub(crate) fn project_vfs_binding(
        &self,
        target: &ProjectTarget,
    ) -> Option<ProjectVfsBinding> {
        let (entry, gate) = {
            let state = lock(&self.state);
            let entry = state.workspace.lookup(&target.canonical_cwd)?;
            let gate = state
                .scope
                .as_ref()
                .and_then(|scope| gate_for(scope));
            (entry, gate)
        };
        let gate = gate?;
        let published = entry.vfs_publication(target.file)?;
        let snapshot = gate.snapshot(&target.canonical_cwd);
        if published.trust_generation.is_some_and(|generation| generation != snapshot.generation)
        {
            return None;
        }
        Some(ProjectVfsBinding {
            instance: published.instance,
            revision: published.revision,
            temp_generation: published.temp_generation,
            trust_generation: published.trust_generation,
        })
    }

    pub(crate) fn project_vfs_target_active(&self, target: &ProjectTarget) -> bool {
        self.project_vfs_binding(target).is_some()
    }

    /// Pure through-target-project-`Temp` cutoff capture from the accepted publication (`CFG-API-11`).
    pub(crate) async fn capture_project_vfs_cutoff(
        &self,
        target: &ProjectTarget,
        metadata: &PresentationMetadata,
    ) -> Result<Option<ProjectCutoffCapture>, EditorError> {
        let scope = self.project_editor_root_scope()?;
        crate::editor::preflight_terminal(&scope)?;
        let (entry, gate) = {
            let state = lock(&self.state);
            (
                state.workspace.lookup(&target.canonical_cwd),
                state.scope.as_ref().and_then(|scope| gate_for(scope)),
            )
        };
        let (Some(entry), Some(gate)) = (entry, gate) else {
            return Ok(None);
        };
        let Some(published) = entry.vfs_publication(target.file) else {
            return Ok(None);
        };
        if published.read.is_global_fallback() {
            return Ok(None);
        }
        let trust = gate.snapshot(&target.canonical_cwd);
        if published.trust_generation.is_some_and(|generation| generation != trust.generation) {
            return Ok(None);
        }
        let evidence = published.build.project_cutoff(target.file);
        let key_segments: Vec<String> = metadata
            .key()
            .path()
            .segments()
            .iter()
            .map(|segment| (*segment).to_string())
            .collect();
        Ok(Some(ProjectCutoffCapture {
            selected: evidence.cutoff_snapshot(published.revision),
            field_sources: evidence.field_sources(metadata),
            shadowed_by_higher: evidence.shadowed_by_higher(&key_segments),
            revision: published.revision,
            binding: ProjectVfsBinding {
                instance: published.instance,
                revision: published.revision,
                temp_generation: published.temp_generation,
                trust_generation: published.trust_generation,
            },
        }))
    }

    fn project_editor_root_scope(&self) -> Result<Scope, EditorError> {
        lock(&self.state).scope.clone().ok_or(EditorError::Cancelled)
    }

    /// Plans one all-bucket project save without `HOOK_CONFIG_VALIDATE` or command execution.
    pub(crate) async fn plan_project_save(
        &self,
        scope: &Scope,
        target: &ProjectTarget,
        source: OperationSource,
    ) -> Result<ProjectSaveDisposition, EditorError> {
        crate::editor::preflight_terminal(scope)?;
        let canonical = tokio::fs::canonicalize(&target.canonical_cwd)
            .await
            .map_err(|_| EditorError::SourceUnavailable)?;
        let entry = {
            let state = lock(&self.state);
            state
                .workspace
                .lookup(&canonical)
                .ok_or(EditorError::SourceUnavailable)?
        };
        let _continuation = entry.retain_continuation();
        let gate = gate_for(scope).ok_or(EditorError::SourceUnavailable)?;
        let graph = crate::editor_read::verified_graph(scope)?;
        let snapshot = gate.snapshot(&canonical);
        let (raw_map, _) = entry.temp_snapshot(target.file);
        let prior_stamps = entry.temp_stamps(target.file);
        let pruned = prune_bucket_with_stamps(&raw_map, &prior_stamps, &graph, &snapshot, target.file);
        if pruned != raw_map {
            entry.replace_temp(target.file, pruned.clone());
            entry.save_bookkeeping.retain_receipts(target.file, &pruned);
        }
        let (bucket, temp_generation) = entry.temp_snapshot(target.file);
        if bucket.is_empty() {
            entry.save_bookkeeping.clear_pending(target.file);
            return Ok(ProjectSaveDisposition::Reply(ProjectSaveOutcome::NoEntries));
        }
        let required_grants = required_grants_for_overlay(&bucket, target.file);
        if !grants_allowed(&snapshot, &required_grants) {
            return Err(EditorError::InvalidInput);
        }
        let path = crate::workspace::files::project_file_path(&canonical, target.file);
        let observation = {
            let path = path.clone();
            tokio::task::spawn_blocking(move || {
                crate::workspace::files::observe_project_file(&path)
            })
            .await
            .map_err(|_| EditorError::SaveFailed)??
        };
        let baseline = entry.project_file_accepted_bytes(target.file);
        match baseline {
            Some(bytes) => {
                if observation.is_missing()
                    || observation.regular_bytes() != Some(bytes.as_slice())
                {
                    return Err(EditorError::Conflict);
                }
            }
            None => {
                if !observation.is_missing() {
                    return Err(EditorError::Conflict);
                }
            }
        }
        let original_doc = if observation.is_missing() {
            ConfigDocument::new()
        } else {
            let text = observation
                .contents()
                .ok_or(EditorError::SourceUnavailable)?;
            crate::merge::parse_toml_document(text).map_err(|_| EditorError::SaveFailed)?
        };
        let overlay_doc = crate::transaction::overlay_document(&bucket)
            .map_err(|_| EditorError::SaveFailed)?;
        let mut candidate_file_doc = original_doc;
        crate::merge::merge_document(&mut candidate_file_doc, overlay_doc);

        let (lower, overrides, global_overlay_doc) = {
            let state = lock(&self.state);
            let lower = state
                .accepted_lower_sources
                .clone()
                .ok_or(EditorError::SourceUnavailable)?;
            let overrides = state.extension_overrides.clone();
            let overlay_doc = global_overlay_document(&state.overlay)
                .ok_or(EditorError::SaveFailed)?;
            (lower, overrides, overlay_doc)
        };
        let global_ext = overrides.merge().map_err(|_| EditorError::SaveFailed)?.0;
        let mut simulated_raw = entry
            .raw_layers_snapshot()
            .map_err(|_| EditorError::SaveFailed)?;
        match target.file {
            ProjectFile::Shared => simulated_raw.shared_temp = ConfigDocument::new(),
            ProjectFile::Local => simulated_raw.local_temp = ConfigDocument::new(),
        }
        let layers = pure_workspace_layers(
            &lower,
            &global_ext,
            &global_overlay_doc,
            &simulated_raw,
            &graph,
            &snapshot,
            match target.file {
                ProjectFile::Shared => Some(candidate_file_doc.clone()),
                ProjectFile::Local => None,
            },
            match target.file {
                ProjectFile::Local => Some(candidate_file_doc.clone()),
                ProjectFile::Shared => None,
            },
        );
        let simulated = merge_layer_list(&layers, SourceLayer::TemporaryOverlay.rank());
        let mut entry_masked = BTreeMap::new();
        for (entry_path, value) in &bucket {
            let masked = entry_masked_in_simulation(
                &simulated.provenance,
                value,
                &mut entry_path.clone(),
                target.file,
            );
            entry_masked.insert(entry_path.clone(), masked);
        }
        let masking_generation = current_masking_source_generation(self, &entry);
        let mut plan = build_project_save_plan(
            scope,
            canonical.clone(),
            target.file,
            source,
            observation,
            bucket,
            entry_masked,
            temp_generation,
            masking_generation,
            snapshot.generation,
            required_grants,
        )?;
        if plan.warnings.is_empty() {
            entry.save_bookkeeping.clear_pending(target.file);
            return Ok(ProjectSaveDisposition::Ready(plan));
        }
        let (token, key) = SaveConfirmation::issue();
        plan.confirmation_key = Some(key);
        plan.has_confirmation_token = true;
        let warnings: Vec<SaveWarning> = plan.warnings.clone();
        let paths = plan.paths();
        let masked_paths = plan.masked_paths();
        let current_snapshot = gate.snapshot(&canonical);
        if current_snapshot.generation != plan.wtc_generation
            || entry.temp_snapshot(target.file).1 != temp_generation
            || current_masking_source_generation(self, &entry) != plan.masking_source_generation
        {
            return Err(EditorError::InvalidConfirmation);
        }
        entry.save_bookkeeping.set_pending(plan);
        Ok(ProjectSaveDisposition::Reply(
            ProjectSaveOutcome::ConfirmationRequired {
                token,
                warnings,
                paths,
                masked_paths,
            },
        ))
    }

    /// Publishes one retained or warning-free project save plan (never replans a confirmation).
    pub(crate) async fn publish_project_save(
        &self,
        scope: &Scope,
        target: &ProjectTarget,
        source: OperationSource,
        request: ProjectSaveRequest,
    ) -> Result<ProjectSaveOutcome, EditorError> {
        crate::editor::preflight_terminal(scope)?;
        let canonical = tokio::fs::canonicalize(&target.canonical_cwd)
            .await
            .map_err(|_| EditorError::SourceUnavailable)?;
        let entry = {
            let state = lock(&self.state);
            state
                .workspace
                .lookup(&canonical)
                .ok_or(EditorError::SourceUnavailable)?
        };
        let _continuation = entry.retain_continuation();
        let gate = gate_for(scope).ok_or(EditorError::SourceUnavailable)?;
        let plan = match request {
            ProjectSaveRequest::Ready(plan)
                if plan.confirmation_key.is_none() && plan.warnings.is_empty() =>
            {
                if plan.canonical_cwd != canonical || plan.file != target.file || plan.source != source {
                    return Err(EditorError::InvalidConfirmation);
                }
                plan
            }
            ProjectSaveRequest::Ready(_) => return Err(EditorError::InvalidConfirmation),
            ProjectSaveRequest::Confirm(confirmation) => {
                let key = confirmation.into_key();
                entry
                    .save_bookkeeping
                    .take_matching_pending(target.file, &key, source, &canonical)
                    .ok_or(EditorError::InvalidConfirmation)?
            }
        };
        if plan.canonical_cwd != canonical || plan.file != target.file || plan.source != source {
            return Err(EditorError::InvalidConfirmation);
        }
        let snapshot = gate.snapshot(&canonical);
        if snapshot.generation != plan.wtc_generation
            || !grants_allowed(&snapshot, &plan.required_grants)
        {
            entry.save_bookkeeping.clear_pending(target.file);
            return Err(if plan.has_confirmation_token {
                EditorError::InvalidConfirmation
            } else {
                EditorError::InvalidInput
            });
        }
        let (current_map, current_gen) = entry.temp_snapshot(target.file);
        if current_gen != plan.overlay_generation
            || current_map != plan.overlay
            || current_masking_source_generation(self, &entry) != plan.masking_source_generation
        {
            entry.save_bookkeeping.clear_pending(target.file);
            return Err(EditorError::InvalidConfirmation);
        }
        {
            let path = plan.target_path.clone();
            let observed = tokio::task::spawn_blocking(move || {
                crate::workspace::files::observe_project_file(&path)
            })
            .await
            .map_err(|_| EditorError::SaveFailed)??;
            if observed.is_missing() != plan.expected_observation.is_missing()
                || observed.regular_bytes() != plan.expected_observation.regular_bytes()
            {
                return Err(EditorError::Conflict);
            }
            if observed != plan.expected_observation {
                return Err(EditorError::InvalidConfirmation);
            }
        }
        let expected_local_masking = entry.masking_source_generation();
        let expected_shared_temp_gen = entry.temp_snapshot(ProjectFile::Shared).1;
        let expected_local_temp_gen = entry.temp_snapshot(ProjectFile::Local).1;
        let masking_entry = Arc::clone(&entry);
        let masking_guard: Arc<dyn Fn() -> bool + Send + Sync> = Arc::new(move || {
            masking_entry.masking_source_generation() == expected_local_masking
                && masking_entry.temp_snapshot(ProjectFile::Shared).1 == expected_shared_temp_gen
                && masking_entry.temp_snapshot(ProjectFile::Local).1 == expected_local_temp_gen
        });
        let published_obs = match execute_project_save_plan(scope, gate, &plan, masking_guard).await {
            Ok(observation) => observation,
            Err(error) => {
                if error == EditorError::InvalidConfirmation || error == EditorError::InvalidInput {
                    entry.save_bookkeeping.clear_pending(target.file);
                }
                return Err(error);
            }
        };
        // Atomic rename handoff has completed: no rollback past this point (`CFG-API-09`).
        let published_doc = crate::merge::parse_toml_document(
            published_obs
                .contents()
                .unwrap_or(plan.replacement.as_str()),
        )
        .unwrap_or_else(|_| crate::merge::parse_toml_document(&plan.replacement).unwrap_or_default());
        let mut final_overlay = plan.overlay.clone();
        for (entry_path, value) in &plan.overlay {
            if plan.entry_masked.get(entry_path).copied().unwrap_or(true) {
                continue;
            }
            let Some(published_value) = value_at_path(&published_doc, entry_path) else {
                continue;
            };
            let Ok(raw_json) = crate::merge::toml_to_json(value.clone()) else {
                continue;
            };
            if &raw_json != published_value {
                continue;
            }
            let saved = final_overlay.remove(entry_path);
            let mut remaining_doc = published_doc.clone();
            if let Ok(remaining_overlay) = crate::transaction::overlay_document(&final_overlay) {
                crate::merge::merge_document(&mut remaining_doc, remaining_overlay);
            }
            let unchanged = value_at_path(&remaining_doc, entry_path)
                == value_at_path(&published_doc, entry_path);
            if !unchanged {
                if let Some(saved) = saved {
                    final_overlay.insert(entry_path.clone(), saved);
                }
            }
        }
        let masked_paths: BTreeSet<Vec<String>> = plan
            .entry_masked
            .iter()
            .filter(|(_, masked)| **masked)
            .map(|(path, _)| path.clone())
            .collect();
        entry.save_bookkeeping.record_publication(
            target.file,
            &plan.overlay,
            &final_overlay,
            &masked_paths,
        );
        let prior_stamps = entry.temp_stamps(target.file);
        let remaining_stamps = final_overlay
            .keys()
            .filter_map(|path| {
                prior_stamps
                    .get(path)
                    .map(|stamps| (path.clone(), stamps.clone()))
            })
            .collect();
        let bytes = plan.replacement.as_bytes().to_vec();
        entry.commit_saved_baseline(
            target.file,
            published_doc,
            bytes,
            final_overlay,
            remaining_stamps,
        );
        lock(&self.state).virtual_files.advance_epoch();
        let saved_but_masked = plan.masked_count();
        match self.rebuild_workspace_strict_locked(&canonical).await {
            Ok(revision) => Ok(ProjectSaveOutcome::Saved {
                entry_count: plan.overlay.len(),
                saved_but_masked,
                revision,
            }),
            Err(_) => Ok(ProjectSaveOutcome::SavedUnpublished {
                entry_count: plan.overlay.len(),
                saved_but_masked,
            }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ConfigLoaderExtension, Environment};
    use async_trait::async_trait;
    use rcode_config_contract::{
        ApplyTiming, BindingRegistry, Candidate, ConfigEditor, ConfigPresentationPayload,
        ConfigScope, DeclaredInputs, Disclosure, DisclosurePolicy, EffectiveOrigin,
        FactDeclaration, FactKey, FieldAbsent, FieldDeclaration, FieldKey, FieldNull, FieldPath,
        FieldScope, OwnerDeclaration, OwnerRegistration, PartialSection, PersistenceSensitivity,
        PresentationBatch, PresentationDeclaration, PresentationKey, PresentationRow,
        SafeDisplayValue, SectionAbsent, SectionNull, SourcedConfigReader, UnknownFields,
        WorkspaceProjectionLease, CONFIG_CONTRACT_PRESENTATION,
    };
    use rcode_core::{
        ConfigResolutionContext, CoreResult, Engine, EngineBuilder, Extension, HookOutcome,
        HOOK_CONFIG_VALIDATE,
    };
    use rcode_workspace_trust_contract::WorkspaceTrustFuture;
    use serde_json::json;

    #[test]
    fn project_region_grant_matrix_is_flat_and_standalone() {
        let ordinary = vec!["ui".to_string(), "theme".to_string()];
        assert_eq!(
            region_permissions_for_path(&ordinary, ProjectFile::Shared),
            vec![PERMISSION_CONFIG_SHARED]
        );
        let skills = vec!["skills".to_string(), "items".to_string(), "x".to_string()];
        assert_eq!(
            region_permissions_for_path(&skills, ProjectFile::Local),
            vec![PERMISSION_CONFIG_LOCAL_SKILLS]
        );
        let mcp = vec!["mcp".to_string(), "servers".to_string()];
        assert_eq!(
            region_permissions_for_path(&mcp, ProjectFile::Shared),
            vec![PERMISSION_CONFIG_SHARED_MCP]
        );
        let grants = required_grants_for_overlay(
            &BTreeMap::from([
                (ordinary, toml::Value::Integer(1)),
                (skills, toml::Value::Integer(2)),
            ]),
            ProjectFile::Shared,
        );
        assert_eq!(
            grants,
            vec![PERMISSION_CONFIG_SHARED.to_string(), PERMISSION_CONFIG_SHARED_SKILLS.to_string()]
        );
        let skills_only = BTreeMap::from([(
            vec!["skills".to_string(), "items".to_string()],
            toml::Value::Table(Default::default()),
        )]);
        assert_eq!(
            required_grants_for_overlay(&skills_only, ProjectFile::Local),
            vec![PERMISSION_CONFIG_LOCAL_SKILLS.to_string()]
        );
    }

    #[test]
    fn project_forbidden_selector_and_trust_paths_are_rejected() {
        assert!(!valid_project_path(&["workspace_trust".into(), "trust".into()]));
        assert!(!valid_project_path(&["config_loader".into(), "path".into()]));
        assert!(!valid_project_path(&["config_loader".into(), "env_prefix".into()]));
        assert!(!valid_project_path(&["config_loader".into()]));
        assert!(!valid_project_path(&[]));
        assert!(valid_project_path(&["ui".into(), "theme".into()]));
    }

    #[test]
    fn project_higher_mask_flags_follow_precedence_positions() {
        let mut global_temp = SourceFlags::default();
        global_temp.temporary_overlay = true;
        assert!(higher_layer_masks_file(global_temp, ProjectFile::Local));
        assert!(higher_layer_masks_file(global_temp, ProjectFile::Shared));
        let mut local_ext = SourceFlags::default();
        local_ext.project_local_extension = true;
        assert!(higher_layer_masks_file(local_ext, ProjectFile::Local));
        assert!(higher_layer_masks_file(local_ext, ProjectFile::Shared));
        let mut shared_temp = SourceFlags::default();
        shared_temp.project_shared_temporary_overlay = true;
        assert!(!higher_layer_masks_file(shared_temp, ProjectFile::Local));
        assert!(higher_layer_masks_file(shared_temp, ProjectFile::Shared));
        let mut target_flag = SourceFlags::default();
        target_flag.project_shared_file = true;
        assert!(!higher_layer_masks_file(target_flag, ProjectFile::Shared));
    }

    #[test]
    fn project_cutoff_layer_rank_excludes_only_higher_layers() {
        let base_doc = |key: &str, value: i64| {
            let mut map = ConfigDocument::new();
            map.insert(key.to_string(), Value::from(value));
            map
        };
        let layers = vec![
            LayerInput {
                layer: SourceLayer::ProjectSharedFile,
                document: base_doc("shared_file", 1),
            },
            LayerInput {
                layer: SourceLayer::ProjectSharedTemporaryOverlay,
                document: base_doc("shared_temp", 2),
            },
            LayerInput {
                layer: SourceLayer::ProjectLocalFile,
                document: base_doc("local_file", 3),
            },
            LayerInput {
                layer: SourceLayer::ProjectLocalTemporaryOverlay,
                document: base_doc("local_temp", 4),
            },
            LayerInput {
                layer: SourceLayer::TemporaryOverlay,
                document: base_doc("global_temp", 5),
            },
        ];
        let local_cutoff = merge_layer_list(
            &layers,
            SourceLayer::ProjectLocalTemporaryOverlay.rank(),
        );
        assert_eq!(local_cutoff.document.len(), 4);
        assert!(!local_cutoff.document.contains_key("global_temp"));
        let shared_cutoff = merge_layer_list(
            &layers,
            SourceLayer::ProjectSharedTemporaryOverlay.rank(),
        );
        assert_eq!(shared_cutoff.document.len(), 2);
        assert!(shared_cutoff.document.contains_key("shared_file"));
        assert!(shared_cutoff.document.contains_key("shared_temp"));
    }

    #[test]
    fn project_save_masking_uses_simulated_post_clearing_merge() {
        let file_layer = merge_json_document(serde_json::json!({"theme": "light", "font": "mono"}));
        let local_layer = merge_json_document(serde_json::json!({"theme": "dark"}));
        let simulated = merge_layer_list(
            &[
                LayerInput {
                    layer: SourceLayer::ProjectSharedFile,
                    document: file_layer,
                },
                LayerInput {
                    layer: SourceLayer::ProjectLocalFile,
                    document: local_layer,
                },
            ],
            SourceLayer::TemporaryOverlay.rank(),
        );
        let theme_value = toml::Value::String("light".to_string());
        let font_value = toml::Value::String("mono".to_string());
        assert!(entry_masked_in_simulation(
            &simulated.provenance,
            &theme_value,
            &mut vec!["theme".to_string()],
            ProjectFile::Shared,
        ));
        assert!(!entry_masked_in_simulation(
            &simulated.provenance,
            &font_value,
            &mut vec!["font".to_string()],
            ProjectFile::Shared,
        ));
    }

    fn merge_json_document(value: Value) -> ConfigDocument {
        value.as_object().expect("object document").clone()
    }

    #[tokio::test]
    async fn project_save_confirmation_is_caller_target_and_one_shot_bound() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cwd = std::fs::canonicalize(dir.path()).expect("canonical tempdir");
        let file_path = crate::workspace::files::project_file_path(&cwd, ProjectFile::Shared);
        let observation = crate::workspace::files::observe_project_file(&file_path)
            .expect("missing observation");
        assert!(observation.is_missing());
        let scope = Scope::new_root(ConfigDocument::new());
        let source = OperationSource::Internal;
        let overlay = BTreeMap::from([(
            vec!["project_only_key".to_string()],
            toml::Value::Integer(7),
        )]);
        let mut plan = build_project_save_plan(
            &scope,
            cwd.clone(),
            ProjectFile::Shared,
            source,
            observation,
            overlay,
            BTreeMap::from([(vec!["project_only_key".to_string()], false)]),
            4,
            23,
            11,
            Vec::new(),
        )
        .expect("plan builds");
        assert_eq!(plan.masking_source_generation, 23);
        assert!(!plan.warnings.is_empty(), "unclassified key requests confirmation");
        let (_token, key) = SaveConfirmation::issue();
        plan.confirmation_key = Some(key.clone());
        plan.has_confirmation_token = true;
        let bookkeeping = ProjectSaveBookkeeping::default();
        bookkeeping.set_pending(plan);
        let other_source = OperationSource::cli(false);
        assert!(bookkeeping
            .take_matching_pending(ProjectFile::Shared, &key, other_source, &cwd)
            .is_none());
        assert!(bookkeeping
            .take_matching_pending(ProjectFile::Local, &key, source, &cwd)
            .is_none());
        assert!(bookkeeping
            .take_matching_pending(ProjectFile::Shared, &key, source, Path::new("/"))
            .is_none());
        assert!(bookkeeping
            .take_matching_pending(ProjectFile::Shared, &key, source, &cwd)
            .is_some());
        assert!(bookkeeping
            .take_matching_pending(ProjectFile::Shared, &key, source, &cwd)
            .is_none());
    }

    const WS_GREETING_FIELD: FieldKey = FieldKey::new("ws_greeting");
    const WS_GREETING_FACT: FactKey<Option<String>> =
        FactKey::new("workspace_editor_test.greeting");
    const WS_PRESENTATION_KEY: PresentationKey = PresentationKey::new(
        "workspace_editor_test.greeting",
        FieldPath::new(&["ws", "greeting"]),
    );

    struct ProjectTestEnvironment {
        vars: BTreeMap<String, String>,
    }

    impl ProjectTestEnvironment {
        fn new() -> Self {
            Self {
                vars: BTreeMap::new(),
            }
        }

        fn with(mut self, key: &str, value: String) -> Self {
            self.vars.insert(key.to_string(), value);
            self
        }
    }

    impl Environment for ProjectTestEnvironment {
        fn get(&self, key: &str) -> Option<String> {
            self.vars.get(key).cloned()
        }

        fn prefixed(&self, prefix: &str) -> Vec<(String, String)> {
            self.vars
                .iter()
                .filter(|(name, _)| name.starts_with(prefix))
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect()
        }
    }

    struct ProjectTestGate {
        state: Mutex<WorkspaceTrustSnapshot>,
    }

    impl ProjectTestGate {
        fn granted(permissions: &[&str]) -> Self {
            Self {
                state: Mutex::new(WorkspaceTrustSnapshot {
                    generation: 1,
                    permission_version: 1,
                    permissions: permissions
                        .iter()
                        .map(|permission| (*permission).to_string())
                        .collect(),
                    revocation_generations: BTreeMap::new(),
                    revocations_known: true,
                }),
            }
        }
    }

    impl WorkspaceTrustGate for ProjectTestGate {
        fn snapshot(&self, _canonical_cwd: &Path) -> WorkspaceTrustSnapshot {
            self.state.lock().expect("test gate state").clone()
        }

        fn load<'a>(
            &'a self,
            _canonical_cwd: &'a Path,
        ) -> WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot> {
            Box::pin(async move {
                let snapshot = self.state.lock().expect("test gate state").clone();
                Ok(snapshot)
            })
        }
    }

    fn ws_greeting_fact(
        candidate: &Candidate<'_>,
        _inputs: &DeclaredInputs<'_>,
    ) -> CoreResult<Option<String>> {
        candidate.with_raw_field(&WS_GREETING_FIELD, |document, path| {
            let mut current: Option<&Value> = None;
            for segment in path.segments() {
                current = match current {
                    Some(parent) => parent.as_object().and_then(|object| object.get(*segment)),
                    None => document.get(*segment),
                };
            }
            match current {
                None => Ok(None),
                Some(Value::String(value)) => Ok(Some(value.clone())),
                Some(_) => Err(CoreError::Config(
                    "test workspace field must contain a string".to_string(),
                )),
            }
        })
    }

    struct WorkspaceEditorTestOwner;

    #[async_trait]
    impl Extension for WorkspaceEditorTestOwner {
        fn name(&self) -> &str {
            "workspace_editor_test_owner"
        }

        fn after(&self) -> &[&str] {
            &["config_loader"]
        }

        async fn init(&self, scope: &Scope) -> CoreResult<()> {
            let registry = scope.require_service::<BindingRegistry>()?;
            let owner = registry.register_owner(OwnerDeclaration::new(
                "workspace_editor_test_owner",
                "ws",
                "workspace_editor_test_owner.validate",
                SectionAbsent::Defaults,
                SectionNull::TreatAsAbsent,
                PartialSection::FillFieldDefaults,
                UnknownFields::Ignore,
                vec![FieldDeclaration::new(
                    WS_GREETING_FIELD,
                    FieldPath::new(&["ws", "greeting"]),
                    WS_GREETING_FACT.id(),
                    None,
                    FieldAbsent::Optional,
                    FieldNull::TreatAsAbsent,
                    ApplyTiming::Immediate,
                    None,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                )
                .with_scope(FieldScope::Workspace)],
            ));
            owner.register_fact(FactDeclaration::new(
                WS_GREETING_FACT,
                ConfigResolutionContext::new(None),
                [WS_GREETING_FIELD],
                [],
                ws_greeting_fact,
            ))?;
            owner.register_presentation(PresentationDeclaration::new(
                WS_PRESENTATION_KEY,
                "workspace editor test greeting",
                [WS_GREETING_FACT.id()],
                [WS_GREETING_FIELD],
            ))?;
            let owner = Arc::new(owner);
            scope.hooks().register(
                &CONFIG_CONTRACT_PRESENTATION,
                10,
                move |_scope, batch: &mut PresentationBatch| {
                    let owner = Arc::clone(&owner);
                    Box::pin(async move {
                        batch.for_owner(&owner, |payload: &mut ConfigPresentationPayload| {
                            project_test_presentation(&owner, payload)
                        })?;
                        Ok(HookOutcome::Continue)
                    })
                },
            )?;
            Ok(())
        }
    }

    fn project_test_presentation(
        owner: &OwnerRegistration,
        payload: &mut ConfigPresentationPayload,
    ) -> CoreResult<()> {
        if payload.request().metadata.key().name() != WS_PRESENTATION_KEY.name() {
            return Ok(());
        }
        let Some(value) = payload.evaluation(owner, &WS_PRESENTATION_KEY, &WS_GREETING_FACT)? else {
            return Ok(());
        };
        let Some(value) = value.as_ref() else {
            return Ok(());
        };
        let field = payload
            .request()
            .metadata
            .field_closure()
            .iter()
            .find(|field| field.key() == &WS_GREETING_FIELD)
            .expect("test presentation metadata declares its projected field");
        let source = payload.evidence().source(field);
        payload.push(
            owner,
            PresentationRow::new(
                WS_PRESENTATION_KEY,
                Disclosure::Withheld,
                Disclosure::Known(SafeDisplayValue::string(value.clone())),
                Disclosure::Known(ApplyTiming::Immediate),
                source,
            ),
        )?;
        Ok(())
    }

    struct ProjectEditorHarness {
        _engine: Engine,
        scope: Scope,
        core: Arc<LoaderCore>,
        canonical_cwd: PathBuf,
        _directory: tempfile::TempDir,
        global_file: PathBuf,
        _lease: WorkspaceProjectionLease,
    }

    impl ProjectEditorHarness {
        fn editor(&self) -> Arc<dyn ConfigEditor> {
            self.scope
                .require_service::<dyn ConfigEditor>()
                .expect("root ConfigEditor service registered")
        }

        fn target(&self) -> ProjectTarget {
            ProjectTarget {
                canonical_cwd: self.canonical_cwd.clone(),
                file: ProjectFile::Shared,
            }
        }

        fn workspace_scope(&self) -> ConfigScope {
            ConfigScope::Workspace {
                canonical_cwd: self.canonical_cwd.clone(),
            }
        }

        fn project_file_path(&self) -> PathBuf {
            crate::workspace::files::project_file_path(&self.canonical_cwd, ProjectFile::Shared)
        }
    }

    async fn project_editor_harness() -> ProjectEditorHarness {
        let directory = tempfile::TempDir::new().expect("unique temporary directory");
        let global_file = directory.path().join("rcode.toml");
        std::fs::write(&global_file, "[demo]\nvalue = 'global-value'\n")
            .expect("write global configuration file");
        let workspace_dir = directory.path().join("workspace");
        std::fs::create_dir(&workspace_dir).expect("create workspace directory");
        let canonical_cwd =
            std::fs::canonicalize(&workspace_dir).expect("canonical workspace directory");
        let environment = ProjectTestEnvironment::new()
            .with("RCODE_CONFIG", global_file.to_string_lossy().to_string());
        let core = Arc::new(LoaderCore::for_test(Arc::new(environment), None));
        let extension = Arc::new(ConfigLoaderExtension {
            core: Arc::clone(&core),
        });
        let loader: Arc<dyn Extension> = extension;
        let owner: Arc<dyn Extension> = Arc::new(WorkspaceEditorTestOwner);
        let preset = json!({
            "config_loader": {
                "watch_enabled": false,
                "debounce_ms": 20,
                "env_prefix": "RCODE__"
            }
        });
        let initial_config = preset
            .as_object()
            .cloned()
            .expect("initial preset document is an object");
        let engine = EngineBuilder::new()
            .with_config_source_coordinator("config_loader")
            .with_initial_config(initial_config)
            .register_arc(loader)
            .expect("register config loader extension")
            .register_arc(owner)
            .expect("register workspace editor test owner")
            .build()
            .expect("build workspace editor test engine");
        let scope = engine.root_scope();
        scope
            .hooks()
            .register(&HOOK_CONFIG_VALIDATE, 5, |_scope, payload| {
                Box::pin(async move {
                    let non_string = payload
                        .candidate
                        .raw_section("ws")
                        .and_then(|section| section.get("greeting"))
                        .is_some_and(|value| !value.is_string());
                    if non_string {
                        payload.rejection_reason = Some(crate::loader_diagnostic(
                            "ws",
                            "test_greeting_type",
                            "workspace greeting must be a string",
                        ));
                        Ok::<HookOutcome, CoreError>(HookOutcome::ShortCircuit)
                    } else {
                        Ok::<HookOutcome, CoreError>(HookOutcome::Continue)
                    }
                })
            })
            .expect("register test HOOK_CONFIG_VALIDATE validator");
        let gate: Arc<dyn WorkspaceTrustGate> = Arc::new(ProjectTestGate::granted(&[
            PERMISSION_CONFIG_SHARED,
            PERMISSION_CONFIG_LOCAL,
        ]));
        scope
            .register_service::<dyn WorkspaceTrustGate>(gate)
            .expect("register workspace trust gate");
        engine
            .init()
            .await
            .expect("initialize workspace editor test engine");
        let reader = scope
            .require_service::<dyn SourcedConfigReader>()
            .expect("root SourcedConfigReader service registered");
        let lease = reader
            .acquire_workspace(&canonical_cwd)
            .await
            .expect("workspace projection lease acquired");
        ProjectEditorHarness {
            _engine: engine,
            scope,
            core,
            canonical_cwd,
            _directory: directory,
            global_file,
            _lease: lease,
        }
    }

    #[tokio::test]
    async fn project_editor_set_scoped_read_save_and_global_untouched() {
        let harness = project_editor_harness().await;
        let editor = harness.editor();
        let target = harness.target();
        let workspace_scope = harness.workspace_scope();
        let root_version_before = harness.scope.config().version();
        let root_document_before = harness.scope.config().document().clone();
        let global_before = std::fs::read_to_string(&harness.global_file)
            .expect("global configuration readable");

        let edit = editor
            .set_project(
                "ws.greeting".to_string(),
                "'project hello'".to_string(),
                target.clone(),
                OperationSource::Internal,
            )
            .await
            .outcome
            .expect("set_project stages a project Temp entry and rebuilds the workspace");
        assert_eq!(edit.canonical_cwd, harness.canonical_cwd);
        assert_eq!(edit.file, ProjectFile::Shared);
        assert!(edit.revision >= 1, "project edit publishes a workspace revision");

        let inspection = editor
            .inspect_scoped(Some("ws.greeting".to_string()), workspace_scope.clone())
            .await
            .expect("scoped workspace inspection");
        assert_eq!(inspection.rows.len(), 1);
        assert_eq!(
            inspection.effective_origin,
            Disclosure::Known(EffectiveOrigin::Workspace)
        );
        assert_eq!(
            inspection.rows[0].key.name(),
            "workspace_editor_test.greeting"
        );
        match &inspection.rows[0].effective {
            Disclosure::Known(value) => assert_eq!(value.as_str(), "\"project hello\""),
            Disclosure::Withheld => panic!("workspace project Temp value must be owner-projected"),
        }
        let status = editor
            .status_scoped(workspace_scope.clone())
            .await
            .expect("scoped workspace status");
        assert_eq!(status.save.unsaved_entries, 1);
        assert_eq!(
            status.save.unsaved_paths,
            vec![ConfigPath::new(["ws", "greeting"]).expect("valid config path")]
        );
        assert_eq!(status.save.saved_but_masked_entries, 0);

        let saved = editor
            .save_project(None, target.clone(), OperationSource::Internal)
            .await
            .outcome
            .expect("warning-free project save publishes the retained plan");
        match saved {
            ProjectSaveOutcome::Saved {
                entry_count,
                saved_but_masked,
                revision,
            } => {
                assert_eq!((entry_count, saved_but_masked), (1, 0));
                assert!(revision >= edit.revision);
            }
            _ => panic!("expected warning-free Saved outcome for ordinary workspace field"),
        }

        let saved_text =
            std::fs::read_to_string(harness.project_file_path()).expect("project config written");
        let saved_document =
            crate::merge::parse_toml_document(&saved_text).expect("saved project TOML parses");
        assert_eq!(
            saved_document
                .get("ws")
                .and_then(Value::as_object)
                .and_then(|ws| ws.get("greeting"))
                .and_then(Value::as_str),
            Some("project hello")
        );

        assert_eq!(
            std::fs::read_to_string(&harness.global_file).expect("global configuration readable"),
            global_before,
            "global configuration file is untouched by project save"
        );
        assert_eq!(harness.scope.config().version(), root_version_before);
        assert_eq!(harness.scope.config().document(), &root_document_before);
        assert!(!harness.scope.config().document().contains_key("ws"));

        let after_status = editor
            .status_scoped(workspace_scope)
            .await
            .expect("scoped status after save");
        assert_eq!(after_status.save.unsaved_entries, 0);
    }

    #[tokio::test]
    async fn project_editor_save_conflicts_after_external_project_file_change() {
        let harness = project_editor_harness().await;
        let editor = harness.editor();
        let target = harness.target();

        editor
            .set_project(
                "ws.greeting".to_string(),
                "'first'".to_string(),
                target.clone(),
                OperationSource::Internal,
            )
            .await
            .outcome
            .expect("first project edit stages");
        let first_saved = editor
            .save_project(None, target.clone(), OperationSource::Internal)
            .await
            .outcome
            .expect("first project save publishes");
        assert!(matches!(first_saved, ProjectSaveOutcome::Saved { .. }));
        let project_path = harness.project_file_path();
        let saved_bytes = std::fs::read_to_string(&project_path).expect("saved project config");

        editor
            .set_project(
                "ws.greeting".to_string(),
                "'second'".to_string(),
                target.clone(),
                OperationSource::Internal,
            )
            .await
            .outcome
            .expect("second project edit stages against accepted baseline");
        let external = "[ws]\ngreeting = 'external'\nmarker = 'tampered'\n";
        std::fs::write(&project_path, external).expect("simulate external project file change");

        let conflict = editor
            .save_project(None, target, OperationSource::Internal)
            .await
            .outcome;
        assert!(
            matches!(conflict, Err(EditorError::Conflict)),
            "external project file byte change must reject the save with Conflict"
        );
        assert_eq!(
            std::fs::read_to_string(&project_path).expect("project config remains readable"),
            external,
            "conflicting save must not overwrite the externally changed project file"
        );
        assert_ne!(saved_bytes, external);
    }

    #[test]
    fn gate3_revocation_stamps_drop_revoked_regranted_and_unproven_temp() {
        let shared_path = vec!["ui".to_string(), "theme".to_string()];
        let skills_path = vec!["skills".to_string(), "items".to_string(), "s1".to_string()];
        let base_trust = WorkspaceTrustSnapshot {
            generation: 1,
            permission_version: 1,
            permissions: BTreeSet::from([
                PERMISSION_CONFIG_SHARED.to_string(),
                PERMISSION_CONFIG_SHARED_SKILLS.to_string(),
            ]),
            revocation_generations: BTreeMap::new(),
            revocations_known: true,
        };
        let map = BTreeMap::from([
            (shared_path.clone(), toml::Value::Integer(1)),
            (skills_path.clone(), toml::Value::Integer(2)),
        ]);
        let stamps = admission_stamps_for_map(
            &map,
            &BTreeMap::new(),
            &BTreeMap::new(),
            &base_trust,
            ProjectFile::Shared,
            &BTreeSet::new(),
        );
        assert!(stamp_entry_admitted(
            &shared_path,
            stamps.get(&shared_path),
            &base_trust,
            ProjectFile::Shared,
        ));

        // Re-grant after revoke restores `is_granted` but advances the authority stamp; the
        // unrelated skills stamp did not advance and must survive.
        let regranted_trust = WorkspaceTrustSnapshot {
            generation: 3,
            permission_version: 3,
            permissions: base_trust.permissions.clone(),
            revocation_generations: BTreeMap::from([(
                PERMISSION_CONFIG_SHARED.to_string(),
                2,
            )]),
            revocations_known: true,
        };
        assert!(!stamp_entry_admitted(
            &shared_path,
            stamps.get(&shared_path),
            &regranted_trust,
            ProjectFile::Shared,
        ));
        assert!(stamp_entry_admitted(
            &skills_path,
            stamps.get(&skills_path),
            &regranted_trust,
            ProjectFile::Shared,
        ));

        let unknown_continuity = WorkspaceTrustSnapshot {
            generation: 4,
            revocations_known: false,
            ..regranted_trust
        };
        assert!(!stamp_entry_admitted(
            &skills_path,
            stamps.get(&skills_path),
            &unknown_continuity,
            ProjectFile::Shared,
        ));
    }

    #[tokio::test]
    async fn gate3_rejected_project_edit_preserves_accepted_temp_and_revision() {
        let harness = project_editor_harness().await;
        let editor = harness.editor();
        let target = harness.target();
        editor
            .set_project(
                "ws.greeting".to_string(),
                "'stable'".to_string(),
                target.clone(),
                OperationSource::Internal,
            )
            .await
            .outcome
            .expect("initial project edit commits");

        let entry = {
            let state = lock(&harness.core.state);
            state
                .workspace
                .lookup(&harness.canonical_cwd)
                .expect("workspace entry active")
        };
        let (map_before, gen_before) = entry.temp_snapshot(ProjectFile::Shared);
        let stamps_before = entry.temp_stamps(ProjectFile::Shared);
        let (revision_before, read_before) = entry.publication_pair();
        let masking_before = current_masking_source_generation(&harness.core, &entry);

        // Non-string value passes TOML admission but fails the registered HOOK_CONFIG_VALIDATE validator.
        let rejected = editor
            .set_project(
                "ws.greeting".to_string(),
                "123".to_string(),
                target.clone(),
                OperationSource::Internal,
            )
            .await
            .outcome;
        assert!(rejected.is_err(), "validation failure rejects private candidate");

        assert_eq!(entry.temp_snapshot(ProjectFile::Shared), (map_before, gen_before));
        assert_eq!(entry.temp_stamps(ProjectFile::Shared), stamps_before);
        let (revision_after, read_after) = entry.publication_pair();
        assert_eq!(revision_after, revision_before);
        assert!(Arc::ptr_eq(
            &read_before.expect("published read before"),
            &read_after.expect("published read after")
        ));
        assert_eq!(
            current_masking_source_generation(&harness.core, &entry),
            masking_before,
            "rejected candidate never advances masking inputs or token generation"
        );
    }
}
