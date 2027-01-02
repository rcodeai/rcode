//! Per-workspace candidate assembly, trust/FieldScope source filtering, per-spawn command
//! authorization cutoff, layer snapshots and provenance packaging (`CFG-API-13`, `CFG-API-02`,
//! `CQC-API-05`, `WTC-API-01`). Never mutates root `ConfigStore` or publishes itself.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use rcode_config_contract::{
    BindingGraph, ConfigScope, Disclosure, FieldPath, FieldScope, FieldSourceEvidence,
    PresentationMetadata, ProjectFile, SourceFlags, SourcedConfigRead, SourcedConfigReadInput,
};
use rcode_core::{
    ConfigDocument, ConfigPath, ConfigSnapshot, ConfigValidationPayload, CoreError, CoreResult,
    HookOutcome, Scope, HOOK_CONFIG_VALIDATE,
};
use rcode_workspace_trust_contract::{
    WorkspaceTrustGate, WorkspaceTrustSnapshot, PERMISSION_CONFIG_LOCAL,
    PERMISSION_CONFIG_LOCAL_EXECUTE, PERMISSION_CONFIG_LOCAL_MCP,
    PERMISSION_CONFIG_LOCAL_SKILLS, PERMISSION_CONFIG_SHARED, PERMISSION_CONFIG_SHARED_EXECUTE,
    PERMISSION_CONFIG_SHARED_MCP, PERMISSION_CONFIG_SHARED_SKILLS,
};
use serde_json::{Map, Value};

use crate::command_cache::{resolve_scoped_command_values, CommandResolutionCache};
use crate::overrides::Overrides;
use crate::provenance::{CandidateProvenance, SourceLayer};
use crate::{merge, transaction, LoaderCore, LowerSources, SelectedPath, NAMESPACE};

const SKILLS_KEY: &str = "skills";
const ITEMS_KEY: &str = "items";
const MCP_KEY: &str = "mcp";
const SERVERS_KEY: &str = "servers";
const TRUST_KEY: &str = "workspace_trust";

/// Gated subtree classification under the flat region grant matrix (`CFG-API-13`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum ProjectRegion {
    Ordinary,
    Skills,
    Mcp,
}

/// Raw source kind governing pre-command filter strictness (`CFG-API-13`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProjectLayerKind {
    TomlFile,
    Extension,
    Temp,
}

/// Immutable raw (pre-filter, pre-resolution) project source candidates for one workspace.
#[derive(Clone, Debug, Default)]
pub(crate) struct WorkspaceRawLayers {
    pub(crate) shared_file: Option<ConfigDocument>,
    pub(crate) shared_extension: ConfigDocument,
    pub(crate) local_file: Option<ConfigDocument>,
    pub(crate) local_extension: ConfigDocument,
    pub(crate) shared_temp: ConfigDocument,
    pub(crate) local_temp: ConfigDocument,
}

/// Inputs borrowed for one pure-ish workspace candidate assembly (`CFG-API-13`).
pub(crate) struct WorkspaceBuildInputs<'a> {
    pub(crate) lower_sources: &'a LowerSources,
    pub(crate) selected_path: Option<&'a SelectedPath>,
    pub(crate) selected_path_source: SourceLayer,
    pub(crate) extension_overrides: &'a Overrides,
    pub(crate) global_overlay: &'a BTreeMap<Vec<String>, toml::Value>,
    pub(crate) raw: &'a WorkspaceRawLayers,
    pub(crate) graph: &'a BindingGraph,
    /// Loaded trust snapshot (`gate.load(cwd)` result); `None` fails closed to zero project effects.
    pub(crate) trust: Option<&'a WorkspaceTrustSnapshot>,
    /// Optional gate for synchronous zero-I/O per-spawn `snapshot` cutoffs.
    pub(crate) gate: Option<&'a dyn WorkspaceTrustGate>,
    pub(crate) canonical_cwd: &'a Path,
}

#[derive(Clone, Copy)]
struct SubLayerSpec {
    layer: SourceLayer,
    file: ProjectFile,
    kind: ProjectLayerKind,
}

/// Ordered strictly low-to-high (`CFG-API-02`): Shared file, Shared ext, Shared Temp, Local file,
/// Local ext, Local Temp; Global Temp sits above all six and is merged separately.
const SUB_LAYERS: [SubLayerSpec; 6] = [
    SubLayerSpec {
        layer: SourceLayer::ProjectSharedFile,
        file: ProjectFile::Shared,
        kind: ProjectLayerKind::TomlFile,
    },
    SubLayerSpec {
        layer: SourceLayer::ProjectSharedExtension,
        file: ProjectFile::Shared,
        kind: ProjectLayerKind::Extension,
    },
    SubLayerSpec {
        layer: SourceLayer::ProjectSharedTemporaryOverlay,
        file: ProjectFile::Shared,
        kind: ProjectLayerKind::Temp,
    },
    SubLayerSpec {
        layer: SourceLayer::ProjectLocalFile,
        file: ProjectFile::Local,
        kind: ProjectLayerKind::TomlFile,
    },
    SubLayerSpec {
        layer: SourceLayer::ProjectLocalExtension,
        file: ProjectFile::Local,
        kind: ProjectLayerKind::Extension,
    },
    SubLayerSpec {
        layer: SourceLayer::ProjectLocalTemporaryOverlay,
        file: ProjectFile::Local,
        kind: ProjectLayerKind::Temp,
    },
];

/// Result of one workspace candidate assembly; publication belongs to the workspace manager.
pub(crate) struct WorkspaceCandidateBuild {
    pub(crate) merged_document: ConfigDocument,
    pub(crate) global_layer_document: ConfigDocument,
    pub(crate) shared_layer: Option<ConfigDocument>,
    pub(crate) local_layer: Option<ConfigDocument>,
    pub(crate) trust_generation: u64,
    canonical_cwd: PathBuf,
    version: u64,
    provenance: CandidateProvenance,
    assembled_document: ConfigDocument,
    global_aggregate_source: Disclosure<SourceFlags>,
    global_field_sources: Vec<FieldSourceEvidence>,
    filtered_sub_layers: [ConfigDocument; 6],
    field_paths: BTreeSet<FieldPath>,
    project_cutoffs: [ProjectTargetCutoffEvidence; 2],
}

/// Pure, zero-I/O per-target VFS cutoff evidence captured from one candidate's accepted input
/// layers and provenance (`CFG-API-13`, finding-4 publication binding). Never re-reads raw slots
/// and never executes commands. `cutoff_document` is the raw merged prefix through the target's
/// project `Temp` layer (before command resolution), matching prior VFS cutoff semantics.
pub(crate) struct ProjectTargetCutoffEvidence {
    target: ProjectFile,
    cutoff_max_rank: u8,
    cutoff_document: ConfigDocument,
    cutoff_provenance: CandidateProvenance,
    full_provenance: CandidateProvenance,
}

impl ProjectTargetCutoffEvidence {
    #[cfg(test)]
    pub(crate) fn cutoff_document(&self) -> &ConfigDocument {
        &self.cutoff_document
    }

    /// Detached cutoff snapshot bound to the publisher's accepted revision (zero I/O).
    pub(crate) fn cutoff_snapshot(&self, revision: u64) -> Arc<ConfigSnapshot> {
        ConfigSnapshot::detached(self.cutoff_document.clone(), revision, 0)
    }

    /// Cutoff-provenance flags at `segments`; `None` when unproven, tainted, or extension-conflicted.
    #[cfg(test)]
    pub(crate) fn source_flags(&self, segments: &[String]) -> Option<SourceFlags> {
        self.cutoff_provenance.source_for_segments(segments)
    }

    /// Field-closure source evidence, omitted (`None`) if any field is tainted, conflicted, or
    /// unproven (`source_flags_for_field` already fails closed on conflicts and taint).
    pub(crate) fn field_sources(
        &self,
        metadata: &PresentationMetadata,
    ) -> Option<Vec<FieldSourceEvidence>> {
        let mut evidence = Vec::with_capacity(metadata.field_closure().len());
        for field in metadata.field_closure() {
            let source = self
                .cutoff_provenance
                .source_flags_for_field(metadata, field.path())?;
            evidence.push(FieldSourceEvidence {
                path: *field.path(),
                source,
            });
        }
        Some(evidence)
    }

    /// Whether an actually higher layer above this target's cutoff rank supplies the winning
    /// value at `segments`. Uses provenance layer contribution rather than value inequality so
    /// equal-value takeover by a higher layer still reports `Some(true)`.
    pub(crate) fn shadowed_by_higher(&self, segments: &[String]) -> Option<bool> {
        if let Some(layer) = self.full_provenance.layer_for_value_segments(segments) {
            return Some(layer.rank() > self.cutoff_max_rank);
        }
        let flags = self.full_provenance.flags_for_segments(segments)?;
        let higher = match self.target {
            ProjectFile::Shared => {
                flags.temporary_overlay
                    || flags.project_local_file
                    || flags.project_local_extension
                    || flags.project_local_temporary_overlay
            }
            ProjectFile::Local => flags.temporary_overlay,
        };
        Some(higher)
    }
}

/// Region permission constant for `(source, region)`; `.execute` is never a region grant.
pub(crate) fn region_permission(source: ProjectFile, region: ProjectRegion) -> &'static str {
    match (source, region) {
        (ProjectFile::Shared, ProjectRegion::Ordinary) => PERMISSION_CONFIG_SHARED,
        (ProjectFile::Shared, ProjectRegion::Skills) => PERMISSION_CONFIG_SHARED_SKILLS,
        (ProjectFile::Shared, ProjectRegion::Mcp) => PERMISSION_CONFIG_SHARED_MCP,
        (ProjectFile::Local, ProjectRegion::Ordinary) => PERMISSION_CONFIG_LOCAL,
        (ProjectFile::Local, ProjectRegion::Skills) => PERMISSION_CONFIG_LOCAL_SKILLS,
        (ProjectFile::Local, ProjectRegion::Mcp) => PERMISSION_CONFIG_LOCAL_MCP,
    }
}

fn execute_permission(source: ProjectFile) -> &'static str {
    match source {
        ProjectFile::Shared => PERMISSION_CONFIG_SHARED_EXECUTE,
        ProjectFile::Local => PERMISSION_CONFIG_LOCAL_EXECUTE,
    }
}

fn static_forbidden_path(segments: &[String]) -> bool {
    match segments.split_first() {
        Some((first, _)) if first == TRUST_KEY => true,
        Some((first, rest)) if first == NAMESPACE => match rest.split_first() {
            Some((second, _)) => second == "path" || second == "env_prefix",
            None => false,
        },
        _ => false,
    }
}

/// Gated region for a path; `None` for forbidden trust/selector paths (`CFG-API-13`).
pub(crate) fn region_for_path(segments: &[String]) -> Option<ProjectRegion> {
    if segments.is_empty() || static_forbidden_path(segments) {
        return None;
    }
    if segments.len() >= 2 && segments[0] == SKILLS_KEY && segments[1] == ITEMS_KEY {
        Some(ProjectRegion::Skills)
    } else if segments.len() >= 2 && segments[0] == MCP_KEY && segments[1] == SERVERS_KEY {
        Some(ProjectRegion::Mcp)
    } else {
        Some(ProjectRegion::Ordinary)
    }
}

fn region_granted(
    trust: Option<&WorkspaceTrustSnapshot>,
    source: ProjectFile,
    region: ProjectRegion,
) -> bool {
    trust.is_some_and(|snapshot| snapshot.is_granted(region_permission(source, region)))
}

fn any_region_granted(trust: Option<&WorkspaceTrustSnapshot>, source: ProjectFile) -> bool {
    [
        ProjectRegion::Ordinary,
        ProjectRegion::Skills,
        ProjectRegion::Mcp,
    ]
    .into_iter()
    .any(|region| region_granted(trust, source, region))
}

fn workspace_trust_master_enabled(document: &ConfigDocument) -> bool {
    document
        .get(TRUST_KEY)
        .and_then(Value::as_object)
        .and_then(|section| section.get("enabled"))
        .and_then(Value::as_bool)
        != Some(false)
}

fn project_source_identity(layer: SourceLayer) -> Option<(ProjectFile, ProjectLayerKind)> {
    match layer {
        SourceLayer::ProjectSharedFile => Some((ProjectFile::Shared, ProjectLayerKind::TomlFile)),
        SourceLayer::ProjectSharedExtension => {
            Some((ProjectFile::Shared, ProjectLayerKind::Extension))
        }
        SourceLayer::ProjectSharedTemporaryOverlay => {
            Some((ProjectFile::Shared, ProjectLayerKind::Temp))
        }
        SourceLayer::ProjectLocalFile => Some((ProjectFile::Local, ProjectLayerKind::TomlFile)),
        SourceLayer::ProjectLocalExtension => {
            Some((ProjectFile::Local, ProjectLayerKind::Extension))
        }
        SourceLayer::ProjectLocalTemporaryOverlay => {
            Some((ProjectFile::Local, ProjectLayerKind::Temp))
        }
        _ => None,
    }
}

fn filter_project_value(
    value: &Value,
    path: &mut Vec<String>,
    source: ProjectFile,
    kind: ProjectLayerKind,
    graph: &BindingGraph,
    trust: Option<&WorkspaceTrustSnapshot>,
    last_good: bool,
) -> CoreResult<Option<Value>> {
    let config_loader_scalar_replacement = path.len() == 1
        && path.first().is_some_and(|key| key == NAMESPACE)
        && !value.is_object();
    if static_forbidden_path(path) || config_loader_scalar_replacement {
        if kind == ProjectLayerKind::Temp || last_good {
            return Ok(None);
        }
        return Err(CoreError::Config(
            "project configuration source targets a global-only selector or trust section"
                .to_string(),
        ));
    }

    match value {
        Value::Object(object) if !object.is_empty() => {
            let mut filtered = Map::new();
            for (key, child) in object {
                path.push(key.clone());
                let kept =
                    filter_project_value(child, path, source, kind, graph, trust, last_good)?;
                path.pop();
                if let Some(kept) = kept {
                    filtered.insert(key.clone(), kept);
                }
            }
            if filtered.is_empty() {
                Ok(None)
            } else {
                Ok(Some(Value::Object(filtered)))
            }
        }
        Value::Array(array) if !array.is_empty() => {
            let mut filtered = Vec::with_capacity(array.len());
            for (index, child) in array.iter().enumerate() {
                path.push(index.to_string());
                let kept =
                    filter_project_value(child, path, source, kind, graph, trust, last_good)?;
                path.pop();
                if let Some(kept) = kept {
                    filtered.push(kept);
                }
            }
            if filtered.is_empty() {
                Ok(None)
            } else {
                Ok(Some(Value::Array(filtered)))
            }
        }
        _ => {
            let region = region_for_path(path).unwrap_or(ProjectRegion::Ordinary);
            if !region_granted(trust, source, region) {
                return Ok(None);
            }
            let Ok(config_path) = ConfigPath::new(path.iter().map(String::as_str)) else {
                return Ok(None);
            };
            if graph.enclosing_field_scope(&config_path) != Some(FieldScope::Workspace) {
                return Ok(None);
            }
            if let Value::String(text) = value {
                if text.starts_with('!') {
                    match kind {
                        ProjectLayerKind::Temp | ProjectLayerKind::Extension => return Ok(None),
                        ProjectLayerKind::TomlFile => {
                            let execute_ok = trust.is_some_and(|snapshot| {
                                snapshot.is_granted(execute_permission(source))
                            });
                            if !execute_ok {
                                if last_good {
                                    return Ok(None);
                                }
                                return Err(CoreError::Config(
                                    "authorized project TOML command lacks the source execute trust grant"
                                        .to_string(),
                                ));
                            }
                        }
                    }
                }
            }
            Ok(Some(value.clone()))
        }
    }
}

fn filter_layer_doc(
    document: &ConfigDocument,
    source: ProjectFile,
    kind: ProjectLayerKind,
    graph: &BindingGraph,
    trust: Option<&WorkspaceTrustSnapshot>,
    last_good: bool,
) -> CoreResult<ConfigDocument> {
    let mut output = Map::new();
    for (key, value) in document {
        let mut path = vec![key.clone()];
        if let Some(kept) =
            filter_project_value(value, &mut path, source, kind, graph, trust, last_good)?
        {
            output.insert(key.clone(), kept);
        }
    }
    Ok(output)
}

/// Pure pre-command filter (`CFG-API-13`): flat region grants AND verified `FieldScope::Workspace`,
/// with zero command execution, zero hook invocation, zero file I/O. TOML `!` strings in an
/// admitted region without `.execute` reject the source; `Temp` prunes forbidden/executable leaves.
pub(crate) fn filter_workspace_layer_document(
    document: &ConfigDocument,
    layer: SourceLayer,
    graph: &BindingGraph,
    trust: &WorkspaceTrustSnapshot,
    file: ProjectFile,
) -> CoreResult<ConfigDocument> {
    let kind = project_source_identity(layer)
        .map(|(_, kind)| kind)
        .unwrap_or(ProjectLayerKind::Temp);
    filter_layer_doc(document, file, kind, graph, Some(trust), false)
}

fn without_domain_regions(document: &ConfigDocument) -> ConfigDocument {
    let mut copy = document.clone();
    remove_value_at(
        &mut copy,
        &[SKILLS_KEY.to_string(), ITEMS_KEY.to_string()],
    );
    remove_value_at(&mut copy, &[MCP_KEY.to_string(), SERVERS_KEY.to_string()]);
    copy
}

fn value_at_map<'a>(map: &'a ConfigDocument, segments: &[String]) -> Option<&'a Value> {
    let (first, rest) = segments.split_first()?;
    let mut value = map.get(first)?;
    for segment in rest {
        value = match value {
            Value::Object(object) => object.get(segment)?,
            Value::Array(array) => array.get(segment.parse::<usize>().ok()?)?,
            _ => return None,
        };
    }
    Some(value)
}

fn set_value_at(map: &mut ConfigDocument, segments: &[String], value: Value) {
    let Some((first, rest)) = segments.split_first() else {
        return;
    };
    if rest.is_empty() {
        map.insert(first.clone(), value);
        return;
    }
    let child = map
        .entry(first.clone())
        .or_insert_with(|| Value::Object(Map::new()));
    if !child.is_object() {
        *child = Value::Object(Map::new());
    }
    if let Some(object) = child.as_object_mut() {
        set_value_at(object, rest, value);
    }
}

fn remove_value_at(map: &mut ConfigDocument, segments: &[String]) {
    let Some((first, rest)) = segments.split_first() else {
        return;
    };
    if rest.is_empty() {
        map.remove(first);
        return;
    }
    let mut prune_child = false;
    if let Some(Value::Object(child)) = map.get_mut(first) {
        remove_value_at(child, rest);
        prune_child = child.is_empty();
    }
    if prune_child {
        map.remove(first);
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .unwrap_or(0)
}

fn closure_field_paths(graph: &BindingGraph) -> BTreeSet<FieldPath> {
    let mut paths = BTreeSet::new();
    for metadata in graph.presentation_metadata_iter() {
        paths.insert(metadata.key().path());
        for field in metadata.field_closure() {
            paths.insert(*field.path());
        }
    }
    paths
}

fn aggregate_disclosure(provenance: &CandidateProvenance) -> Disclosure<SourceFlags> {
    match provenance.aggregate_source_flags() {
        Some(flags) if provenance.is_proven_complete() => Disclosure::Known(flags),
        _ => Disclosure::Withheld,
    }
}

fn collect_changed_doc_paths(
    left: &ConfigDocument,
    right: &ConfigDocument,
    path: &mut Vec<String>,
    out: &mut Vec<ConfigPath>,
) {
    if left == right {
        return;
    }
    let keys: BTreeSet<&String> = left.keys().chain(right.keys()).collect();
    for key in keys {
        path.push(key.clone());
        match (left.get(key), right.get(key)) {
            (Some(a), Some(b)) => match (a, b) {
                (Value::Object(a), Value::Object(b)) => {
                    collect_changed_doc_paths(a, b, path, out);
                }
                _ if a == b => {}
                _ => {
                    if let Ok(config_path) = ConfigPath::new(path.iter().map(String::as_str)) {
                        out.push(config_path);
                    }
                }
            },
            _ => {
                if let Ok(config_path) = ConfigPath::new(path.iter().map(String::as_str)) {
                    out.push(config_path);
                }
            }
        }
        path.pop();
    }
}

impl WorkspaceCandidateBuild {
    pub(crate) fn provenance(&self) -> &CandidateProvenance {
        &self.provenance
    }

    /// Accepted per-target cutoff evidence for `ProjectFile::Shared` or `ProjectFile::Local`,
    /// computed purely from this candidate's filtered layers and provenance (zero I/O).
    pub(crate) fn project_cutoff(&self, target: ProjectFile) -> &ProjectTargetCutoffEvidence {
        match target {
            ProjectFile::Shared => &self.project_cutoffs[0],
            ProjectFile::Local => &self.project_cutoffs[1],
        }
    }

    /// Full non-fallback detached read rebuilt at call time from current `merged_document` so
    /// post-build validation/reversion mutations are captured with exact `Arc` binding.
    pub(crate) fn full_sourced_read(&self) -> Arc<SourcedConfigRead> {
        let mut provenance = self.provenance.clone();
        if self.assembled_document != self.merged_document {
            let mut changed = Vec::new();
            collect_changed_doc_paths(
                &self.assembled_document,
                &self.merged_document,
                &mut Vec::new(),
                &mut changed,
            );
            provenance.withhold_pending_paths(&changed);
        }
        provenance.matches_document(&self.merged_document);
        let timestamp = now_ms();
        let input = SourcedConfigReadInput {
            scope: ConfigScope::Workspace {
                canonical_cwd: self.canonical_cwd.clone(),
            },
            snapshot: ConfigSnapshot::detached(self.merged_document.clone(), self.version, timestamp),
            global_layer: Some(ConfigSnapshot::detached(
                self.global_layer_document.clone(),
                self.version,
                timestamp,
            )),
            project_shared: self
                .shared_layer
                .as_ref()
                .map(|doc| ConfigSnapshot::detached(doc.clone(), self.version, timestamp)),
            project_local: self
                .local_layer
                .as_ref()
                .map(|doc| ConfigSnapshot::detached(doc.clone(), self.version, timestamp)),
            aggregate_source: aggregate_disclosure(&provenance),
            field_sources: provenance.field_evidence_for_paths(&self.field_paths),
            trust_generation: Some(self.trust_generation),
            global_fallback: false,
        };
        Arc::new(SourcedConfigRead::from_input(input))
    }

    /// Provisional global-only fallback (`global_fallback: true`, global layers + root `Temp` only,
    /// zero project layers or flags).
    pub(crate) fn fallback_sourced_read(&self, generation: u64) -> Arc<SourcedConfigRead> {
        let snapshot = ConfigSnapshot::detached(
            self.global_layer_document.clone(),
            self.version,
            now_ms(),
        );
        let input = SourcedConfigReadInput {
            scope: ConfigScope::Workspace {
                canonical_cwd: self.canonical_cwd.clone(),
            },
            snapshot: snapshot.clone(),
            global_layer: Some(snapshot),
            project_shared: None,
            project_local: None,
            aggregate_source: self.global_aggregate_source,
            field_sources: self.global_field_sources.clone(),
            trust_generation: Some(generation),
            global_fallback: true,
        };
        Arc::new(SourcedConfigRead::from_input(input))
    }
}

fn project_command_allowed(
    gate: Option<&dyn WorkspaceTrustGate>,
    expected_generation: Option<u64>,
    cwd: &Path,
    source: ProjectFile,
    key_segments: &[String],
    scope: Option<&Scope>,
    master_initial: bool,
) -> bool {
    let (Some(gate), Some(expected)) = (gate, expected_generation) else {
        return false;
    };
    let snapshot = gate.snapshot(cwd);
    if snapshot.generation != expected {
        return false;
    }
    let master = scope
        .map(|scope| workspace_trust_master_enabled(scope.config().document()))
        .unwrap_or(master_initial);
    if !master {
        return false;
    }
    let Some(region) = region_for_path(key_segments) else {
        return false;
    };
    snapshot.is_granted(region_permission(source, region))
        && snapshot.is_granted(execute_permission(source))
}

async fn run_config_validate_hook(
    scope: &Scope,
    current: &Arc<ConfigSnapshot>,
    candidate_doc: &ConfigDocument,
) -> CoreResult<()> {
    let candidate = ConfigSnapshot::detached(
        candidate_doc.clone(),
        current.version().wrapping_add(1),
        now_ms(),
    );
    let mut changed_sections: Vec<String> = current
        .document()
        .keys()
        .filter(|key| candidate_doc.get(*key) != current.document().get(*key))
        .cloned()
        .collect();
    for key in candidate_doc.keys() {
        if !current.document().contains_key(key) {
            changed_sections.push(key.clone());
        }
    }
    changed_sections.sort();
    changed_sections.dedup();
    let mut payload = ConfigValidationPayload {
        current: Arc::clone(current),
        candidate,
        changed_sections,
        rejection_reason: None,
    };
    match scope
        .hooks()
        .trigger(&HOOK_CONFIG_VALIDATE, scope, &mut payload)
        .await
    {
        Ok(HookOutcome::Continue) => Ok(()),
        Ok(HookOutcome::ShortCircuit) => Err(CoreError::ConfigReloadRejected {
            reason: payload.rejection_reason.unwrap_or_else(|| {
                crate::loader_diagnostic(
                    "",
                    "workspace_validation",
                    "fix the invalid workspace configuration value and retry",
                )
            }),
        }),
        Err(error) => Err(error),
    }
}

fn restart_reversion_allowed(
    graph: &BindingGraph,
    prior_provenance: Option<&CandidateProvenance>,
    path: &ConfigPath,
    trust: &WorkspaceTrustSnapshot,
) -> bool {
    if graph.enclosing_field_scope(path) != Some(FieldScope::Workspace) {
        return true;
    }
    let Some(provenance) = prior_provenance else {
        return true;
    };
    if !provenance.is_proven_complete() {
        return false;
    }
    let segments = path.segments();
    let Some(flags) = provenance.source_for_segments(segments) else {
        return false;
    };
    let Some(region) = region_for_path(segments) else {
        return true;
    };
    let tainted = provenance.path_has_taint(segments);
    for source in [ProjectFile::Shared, ProjectFile::Local] {
        let project_flag = match source {
            ProjectFile::Shared => {
                flags.project_shared_file
                    || flags.project_shared_extension
                    || flags.project_shared_temporary_overlay
            }
            ProjectFile::Local => {
                flags.project_local_file
                    || flags.project_local_extension
                    || flags.project_local_temporary_overlay
            }
        };
        if project_flag {
            if !trust.is_granted(region_permission(source, region)) {
                return false;
            }
            if tainted && !trust.is_granted(execute_permission(source)) {
                return false;
            }
        }
    }
    true
}

/// Triggers `HOOK_CONFIG_VALIDATE` for a detached workspace candidate and applies restart-comparator
/// reversion only for restart-marked paths whose prior provenance closure has no revoked or
/// unproven project layer (`CFG-API-13`). Never mutates root `ConfigStore`; never performs I/O.
pub(crate) async fn validate_workspace_candidate(
    scope: &Scope,
    graph: &BindingGraph,
    candidate_doc: &mut ConfigDocument,
    prior_provenance: Option<&CandidateProvenance>,
    trust: &WorkspaceTrustSnapshot,
) -> CoreResult<()> {
    let current = scope.config_store().current();
    run_config_validate_hook(scope, &current, candidate_doc).await?;
    let restart_paths = scope.config_store().restart_required_paths();
    let mut reverted = false;
    for path in restart_paths {
        let equivalent = match graph.restart_declaration_for_path(&path) {
            Some(declaration) => {
                (declaration.comparator)(current.document(), candidate_doc, &path)?
            }
            None => {
                value_at_map(current.document(), path.segments())
                    == value_at_map(candidate_doc, path.segments())
            }
        };
        if equivalent {
            continue;
        }
        if !restart_reversion_allowed(graph, prior_provenance, &path, trust) {
            continue;
        }
        match value_at_map(current.document(), path.segments()).cloned() {
            Some(value) => set_value_at(candidate_doc, path.segments(), value),
            None => remove_value_at(candidate_doc, path.segments()),
        }
        reverted = true;
    }
    if reverted {
        run_config_validate_hook(scope, &current, candidate_doc).await?;
    }
    Ok(())
}

fn raw_sub_layer(raw: &WorkspaceRawLayers, index: usize) -> ConfigDocument {
    match index {
        0 => raw.shared_file.clone().unwrap_or_default(),
        1 => raw.shared_extension.clone(),
        2 => raw.shared_temp.clone(),
        3 => raw.local_file.clone().unwrap_or_default(),
        4 => raw.local_extension.clone(),
        5 => raw.local_temp.clone(),
        _ => ConfigDocument::new(),
    }
}

impl LoaderCore {
    fn workspace_master_enabled_snapshot(&self) -> (Option<Scope>, bool) {
        let scope = crate::lock(&self.state).scope.clone();
        let enabled = scope
            .as_ref()
            .map(|scope| workspace_trust_master_enabled(scope.config().document()))
            .unwrap_or(true);
        (scope, enabled)
    }

    /// Builds one detached workspace candidate without publishing or triggering
    /// `HOOK_CONFIG_VALIDATE`. Applies pre-command trust/FieldScope filtering, per-spawn command
    /// cutoff, per-source layer snapshots, cutoff/shadow packages, and last-good retention when
    /// `prior` is supplied (`CFG-API-13`).
    pub(crate) async fn build_workspace_candidate(
        &self,
        inputs: &WorkspaceBuildInputs<'_>,
        version: u64,
        prior: Option<&WorkspaceCandidateBuild>,
    ) -> CoreResult<WorkspaceCandidateBuild> {
        let (scope_opt, master_enabled) = self.workspace_master_enabled_snapshot();
        let effective_trust = if master_enabled && inputs.gate.is_some() {
            inputs.trust
        } else {
            None
        };
        let filtered: [ConfigDocument; 6] = match effective_trust {
            Some(trust) => {
                let mut layers: [ConfigDocument; 6] = std::array::from_fn(|_| ConfigDocument::new());
                let mut error = None;
                for (index, spec) in SUB_LAYERS.into_iter().enumerate() {
                    let raw = raw_sub_layer(inputs.raw, index);
                    match filter_layer_doc(
                        &raw,
                        spec.file,
                        spec.kind,
                        inputs.graph,
                        Some(trust),
                        false,
                    ) {
                        Ok(doc) => layers[index] = doc,
                        Err(failure) => {
                            error = Some(failure);
                            break;
                        }
                    }
                }
                match error {
                    Some(failure) => {
                        return match prior {
                            Some(prior) => {
                                match self
                                    .build_last_good_from(
                                        inputs,
                                        &scope_opt,
                                        master_enabled,
                                        prior,
                                        version,
                                    )
                                    .await
                                {
                                    Ok(candidate) => Ok(candidate),
                                    Err(_) => Err(failure),
                                }
                            }
                            None => Err(failure),
                        };
                    }
                    None => layers,
                }
            }
            None => std::array::from_fn(|_| ConfigDocument::new()),
        };
        match self
            .assemble_workspace(
                inputs,
                &scope_opt,
                master_enabled,
                filtered,
                effective_trust,
                version,
            )
            .await
        {
            Ok(candidate) => Ok(candidate),
            Err(failure) => match prior {
                Some(prior) => match self
                    .build_last_good_from(inputs, &scope_opt, master_enabled, prior, version)
                    .await
                {
                    Ok(candidate) => Ok(candidate),
                    Err(_) => Err(failure),
                },
                None => Err(failure),
            },
        }
    }

    /// Retains last-admitted-good project values strictly per source and gated region from
    /// `prior`, re-filtered by current flat grants + verified `FieldScope` + `.execute` provenance
    /// (command-derived leaves fall back when `.execute` is absent).
    pub(crate) async fn build_last_good_workspace_candidate(
        &self,
        inputs: &WorkspaceBuildInputs<'_>,
        version: u64,
        prior: &WorkspaceCandidateBuild,
    ) -> CoreResult<WorkspaceCandidateBuild> {
        let (scope_opt, master_enabled) = self.workspace_master_enabled_snapshot();
        self.build_last_good_from(inputs, &scope_opt, master_enabled, prior, version)
            .await
    }

    async fn build_last_good_from(
        &self,
        inputs: &WorkspaceBuildInputs<'_>,
        scope_opt: &Option<Scope>,
        master_enabled: bool,
        prior: &WorkspaceCandidateBuild,
        version: u64,
    ) -> CoreResult<WorkspaceCandidateBuild> {
        let effective_trust = if master_enabled && inputs.gate.is_some() {
            inputs.trust
        } else {
            None
        };
        let filtered: [ConfigDocument; 6] = match effective_trust {
            Some(trust) => std::array::from_fn(|index| {
                let spec = SUB_LAYERS[index];
                filter_layer_doc(
                    &prior.filtered_sub_layers[index],
                    spec.file,
                    spec.kind,
                    inputs.graph,
                    Some(trust),
                    true,
                )
                .unwrap_or_default()
            }),
            None => std::array::from_fn(|_| ConfigDocument::new()),
        };
        self.assemble_workspace(
            inputs,
            scope_opt,
            master_enabled,
            filtered,
            effective_trust,
            version,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn build_source_layer_doc(
        &self,
        indices: &[usize],
        source: ProjectFile,
        filtered: &[ConfigDocument; 6],
        command_cache: &mut CommandResolutionCache,
        effective_trust: Option<&WorkspaceTrustSnapshot>,
        gate: Option<&dyn WorkspaceTrustGate>,
        expected_generation: Option<u64>,
        cwd: &Path,
        scope_opt: Option<&Scope>,
        master_enabled: bool,
    ) -> CoreResult<Option<ConfigDocument>> {
        if !any_region_granted(effective_trust, source) {
            return Ok(None);
        }
        let mut raw = ConfigDocument::new();
        let mut layer_prov = CandidateProvenance::default();
        for &index in indices {
            if !filtered[index].is_empty() {
                layer_prov.merge_layer(&filtered[index], SUB_LAYERS[index].layer);
                merge::merge_document(&mut raw, filtered[index].clone());
            }
        }
        if raw.is_empty() {
            return Ok(None);
        }
        layer_prov.matches_document(&raw);
        let mut resolved = raw;
        let source_for = |key_segments: &[String]| layer_prov.layer_for_value_segments(key_segments);
        let cutoff = |key_segments: &[String]| {
            project_command_allowed(
                gate,
                expected_generation,
                cwd,
                source,
                key_segments,
                scope_opt,
                master_enabled,
            )
        };
        resolve_scoped_command_values(
            &mut resolved,
            self.command_runner.as_ref(),
            command_cache,
            &source_for,
            &cutoff,
        )
        .await
        .map_err(|failure| failure.into_core_error())?;
        Ok(Some(resolved))
    }

    async fn assemble_workspace(
        &self,
        inputs: &WorkspaceBuildInputs<'_>,
        scope_opt: &Option<Scope>,
        master_enabled: bool,
        filtered: [ConfigDocument; 6],
        effective_trust: Option<&WorkspaceTrustSnapshot>,
        version: u64,
    ) -> CoreResult<WorkspaceCandidateBuild> {
        let mut global_below_doc = ConfigDocument::new();
        let mut global_below_prov = CandidateProvenance::default();
        if let Some(defaults) = inputs.lower_sources.preset_defaults.as_deref() {
            global_below_prov.merge_layer(defaults, SourceLayer::PresetDefault);
            merge::merge_document(&mut global_below_doc, (*defaults).clone());
        }
        if let Some(toml) = inputs.lower_sources.toml.as_deref() {
            global_below_prov.merge_layer(toml, SourceLayer::File);
            merge::merge_document(&mut global_below_doc, (*toml).clone());
        }
        global_below_prov.merge_layer(
            &inputs.lower_sources.preset_initial,
            SourceLayer::PresetOverride,
        );
        merge::merge_document(
            &mut global_below_doc,
            (*inputs.lower_sources.preset_initial).clone(),
        );
        inputs
            .lower_sources
            .environment_layer
            .apply_to(&mut global_below_doc);
        global_below_prov.apply_environment(
            inputs.lower_sources.environment.variables(),
            &inputs.lower_sources.env_prefix,
            &global_below_doc,
        );
        let (extension_document, extension_conflicts) = inputs.extension_overrides.merge()?;
        global_below_prov.record_extension_conflicts(&extension_conflicts);
        if !extension_document.is_empty() || !extension_conflicts.is_empty() {
            global_below_prov.mark_extension_override_present();
        }
        global_below_prov.merge_layer(&extension_document, SourceLayer::ExtensionOverride);
        merge::merge_document(&mut global_below_doc, extension_document);
        crate::write_selected_path(
            &mut global_below_doc,
            inputs.selected_path.map(|selected| selected.raw.as_path()),
        );
        global_below_prov
            .set_selected_path_source(&global_below_doc, inputs.selected_path_source);

        let global_temp_raw = transaction::overlay_document(inputs.global_overlay)?;

        let mut full_raw = global_below_doc.clone();
        let mut full_prov = global_below_prov.clone();
        for (index, spec) in SUB_LAYERS.into_iter().enumerate() {
            if !filtered[index].is_empty() {
                full_prov.merge_layer(&filtered[index], spec.layer);
                merge::merge_document(&mut full_raw, filtered[index].clone());
            }
        }
        if !global_temp_raw.is_empty() {
            full_prov.merge_layer(&global_temp_raw, SourceLayer::TemporaryOverlay);
            merge::merge_document(&mut full_raw, global_temp_raw.clone());
        }
        full_prov.mark_commands(&full_raw);

        let gate = inputs.gate;
        let cwd = inputs.canonical_cwd;
        let expected_generation = inputs.trust.map(|snapshot| snapshot.generation);
        let scope_for_cutoff = scope_opt.clone();
        let mut scoped_cache = CommandResolutionCache::default();
        let mut full_resolved = full_raw;
        {
            let full_source_for =
                |key_segments: &[String]| full_prov.layer_for_value_segments(key_segments);
            let full_cutoff = |key_segments: &[String]| {
                let Some(layer) = full_prov.layer_for_value_segments(key_segments) else {
                    return false;
                };
                let Some((source, _)) = project_source_identity(layer) else {
                    return true;
                };
                project_command_allowed(
                    gate,
                    expected_generation,
                    cwd,
                    source,
                    key_segments,
                    scope_for_cutoff.as_ref(),
                    master_enabled,
                )
            };
            resolve_scoped_command_values(
                &mut full_resolved,
                self.command_runner.as_ref(),
                &mut scoped_cache,
                &full_source_for,
                &full_cutoff,
            )
            .await
            .map_err(|failure| failure.into_core_error())?;
        }
        if let (Some(gate), Some(expected)) = (gate, expected_generation) {
            if gate.snapshot(cwd).generation != expected {
                return Err(crate::command_cache::command_cutoff_error());
            }
        }

        let mut global_raw_doc = global_below_doc.clone();
        if !global_temp_raw.is_empty() {
            merge::merge_document(&mut global_raw_doc, global_temp_raw.clone());
        }
        let mut global_prov = global_below_prov.clone();
        if !global_temp_raw.is_empty() {
            global_prov.merge_layer(&global_temp_raw, SourceLayer::TemporaryOverlay);
        }
        global_prov.mark_commands(&global_raw_doc);
        let mut global_doc = global_raw_doc;
        {
            let global_source_for =
                |key_segments: &[String]| global_prov.layer_for_value_segments(key_segments);
            let global_cutoff = |_: &[String]| {
                expected_generation.map_or(true, |expected| {
                    gate.map_or(true, |gate| gate.snapshot(cwd).generation == expected)
                })
            };
            resolve_scoped_command_values(
                &mut global_doc,
                self.command_runner.as_ref(),
                &mut scoped_cache,
                &global_source_for,
                &global_cutoff,
            )
            .await
            .map_err(|failure| failure.into_core_error())?;
        }
        global_prov.matches_document(&global_doc);

        let mut merged_document = full_resolved.clone();
        for region_path in [
            vec![SKILLS_KEY.to_string(), ITEMS_KEY.to_string()],
            vec![MCP_KEY.to_string(), SERVERS_KEY.to_string()],
        ] {
            match value_at_map(&global_doc, &region_path).cloned() {
                Some(value) => set_value_at(&mut merged_document, &region_path, value),
                None => remove_value_at(&mut merged_document, &region_path),
            }
        }

        let mut main_prov = global_below_prov.clone();
        let mut ordinary_raw = global_below_doc.clone();
        for (index, spec) in SUB_LAYERS.into_iter().enumerate() {
            let ordinary = without_domain_regions(&filtered[index]);
            if !ordinary.is_empty() {
                main_prov.merge_layer(&ordinary, spec.layer);
                merge::merge_document(&mut ordinary_raw, ordinary);
            }
        }
        if !global_temp_raw.is_empty() {
            main_prov.merge_layer(&global_temp_raw, SourceLayer::TemporaryOverlay);
            merge::merge_document(&mut ordinary_raw, global_temp_raw.clone());
        }
        main_prov.mark_commands(&ordinary_raw);
        main_prov.matches_document(&merged_document);

        let shared_layer = self
            .build_source_layer_doc(
                &[0, 1, 2],
                ProjectFile::Shared,
                &filtered,
                &mut scoped_cache,
                effective_trust,
                gate,
                expected_generation,
                cwd,
                scope_opt.as_ref(),
                master_enabled,
            )
            .await?;
        let local_layer = self
            .build_source_layer_doc(
                &[3, 4, 5],
                ProjectFile::Local,
                &filtered,
                &mut scoped_cache,
                effective_trust,
                gate,
                expected_generation,
                cwd,
                scope_opt.as_ref(),
                master_enabled,
            )
            .await?;

        let field_paths = closure_field_paths(inputs.graph);
        let global_aggregate_source = aggregate_disclosure(&global_prov);
        let global_field_sources = global_prov.field_evidence_for_paths(&field_paths);
        let trust_generation = expected_generation
            .or_else(|| gate.map(|gate| gate.snapshot(cwd).generation))
            .unwrap_or(0);
        let assembled_document = merged_document.clone();
        full_prov.matches_document(&full_resolved);
        let build_target_cutoff = |target: ProjectFile, temp_layer: SourceLayer| {
            let cutoff_max_rank = temp_layer.rank();
            let mut cutoff_document = global_below_doc.clone();
            let mut cutoff_provenance = global_below_prov.clone();
            for (index, spec) in SUB_LAYERS.iter().enumerate() {
                if spec.layer.rank() <= cutoff_max_rank && !filtered[index].is_empty() {
                    cutoff_provenance.merge_layer(&filtered[index], spec.layer);
                    merge::merge_document(&mut cutoff_document, filtered[index].clone());
                }
            }
            cutoff_provenance.mark_commands(&cutoff_document);
            cutoff_provenance.matches_document(&cutoff_document);
            ProjectTargetCutoffEvidence {
                target,
                cutoff_max_rank,
                cutoff_document,
                cutoff_provenance,
                full_provenance: full_prov.clone(),
            }
        };
        let project_cutoffs = [
            build_target_cutoff(
                ProjectFile::Shared,
                SourceLayer::ProjectSharedTemporaryOverlay,
            ),
            build_target_cutoff(
                ProjectFile::Local,
                SourceLayer::ProjectLocalTemporaryOverlay,
            ),
        ];

        Ok(WorkspaceCandidateBuild {
            merged_document,
            global_layer_document: global_doc,
            shared_layer,
            local_layer,
            trust_generation,
            canonical_cwd: cwd.to_path_buf(),
            version,
            provenance: main_prov,
            assembled_document,
            global_aggregate_source,
            global_field_sources,
            filtered_sub_layers: filtered,
            field_paths,
            project_cutoffs,
        })
    }

    /// Builds the root `Global` sourced read from the admitted root Effective snapshot and its
    /// matching accepted proof (`CQC-API-05`). `trust_generation` is `None` and fallback `false`.
    pub(crate) fn build_root_sourced_read(
        &self,
        scope: &Scope,
        graph: &BindingGraph,
    ) -> Option<Arc<SourcedConfigRead>> {
        let snapshot = scope.config_store().current();
        let provenance = {
            let state = crate::lock(&self.state);
            state
                .proof
                .as_ref()
                .and_then(|proof| proof.provenance_for_snapshot(&snapshot))
                .cloned()
        };
        let field_paths = closure_field_paths(graph);
        let (aggregate_source, field_sources) = match provenance {
            Some(provenance) => (
                aggregate_disclosure(&provenance),
                provenance.field_evidence_for_paths(&field_paths),
            ),
            None => (Disclosure::Withheld, Vec::new()),
        };
        let input = SourcedConfigReadInput {
            scope: ConfigScope::Global,
            snapshot: snapshot.clone(),
            global_layer: Some(snapshot),
            project_shared: None,
            project_local: None,
            aggregate_source,
            field_sources,
            trust_generation: None,
            global_fallback: false,
        };
        Some(Arc::new(SourcedConfigRead::from_input(input)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use rcode_config_contract::{
        ApplyTiming, BindingRegistry, Candidate, ConfigSourceLayer, DeclaredInputs,
        DisclosurePolicy, EffectiveOrigin, FactDeclaration, FactKey, FieldAbsent,
        FieldDeclaration, FieldKey, FieldNull, LowerConfig, OwnerDeclaration, PartialSection,
        PersistenceSensitivity, PresentationDeclaration, PresentationKey, SectionAbsent,
        SectionNull, UnknownFields,
    };
    use rcode_core::ConfigResolutionContext;
    use rcode_workspace_trust_contract::WorkspaceTrustFuture;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;

    fn constant_fact(_candidate: &Candidate<'_>, _inputs: &DeclaredInputs<'_>) -> CoreResult<u32> {
        Ok(7)
    }

    struct TestGate {
        state: Mutex<WorkspaceTrustSnapshot>,
    }

    impl TestGate {
        fn new(permissions: &[&str]) -> Self {
            Self {
                state: Mutex::new(WorkspaceTrustSnapshot {
                    generation: 1,
                    permission_version: 1,
                    permissions: permissions.iter().map(|p| (*p).to_string()).collect(),
                    revocation_generations: BTreeMap::new(),
                    revocations_known: true,
                }),
            }
        }

        fn current(&self) -> WorkspaceTrustSnapshot {
            self.state.lock().unwrap().clone()
        }

        fn bump_generation(&self) {
            self.state.lock().unwrap().generation += 1;
        }

        fn revoke(&self, permission: &str) {
            self.state.lock().unwrap().permissions.remove(permission);
        }
    }

    impl WorkspaceTrustGate for TestGate {
        fn snapshot(&self, _w: &Path) -> WorkspaceTrustSnapshot {
            self.current()
        }

        fn load<'a>(&'a self, _w: &'a Path) -> WorkspaceTrustFuture<'a, WorkspaceTrustSnapshot> {
            Box::pin(async move { Ok(self.current()) })
        }
    }

    fn register_owner(
        registry: &BindingRegistry,
        owner_name: &'static str,
        namespace: &'static str,
        fields: &[(&'static str, &'static str, &'static [&'static str], FieldScope)],
        present: Option<(&'static str, &'static str, &'static [&'static str])>,
    ) {
        let mut declarations = Vec::new();
        let mut facts = Vec::new();
        for &(field_name, fact_name, segments, scope) in fields {
            let field_key = FieldKey::new(field_name);
            let fact_key = FactKey::<u32>::new(fact_name);
            declarations.push(
                FieldDeclaration::new(
                    field_key,
                    FieldPath::new(segments),
                    fact_key.id(),
                    None,
                    FieldAbsent::Required,
                    FieldNull::Reject,
                    ApplyTiming::Immediate,
                    None,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                )
                .with_scope(scope),
            );
            facts.push((field_key, fact_key));
        }
        let owner = registry.register_owner(OwnerDeclaration::new(
            owner_name,
            namespace,
            match namespace {
                "ws" => "ws.validate",
                "skills" => "skills.validate",
                _ => "mcp.validate",
            },
            SectionAbsent::Reject,
            SectionNull::Reject,
            PartialSection::RequireComplete,
            UnknownFields::Reject,
            declarations,
        ));
        for (field_key, fact_key) in facts {
            owner
                .register_fact(FactDeclaration::new(
                    fact_key,
                    ConfigResolutionContext::new(None),
                    [field_key],
                    [],
                    constant_fact,
                ))
                .expect("register test fact");
        }
        if let Some((presentation_name, fact_name, segments)) = present {
            let key = PresentationKey::new(presentation_name, FieldPath::new(segments));
            owner
                .register_presentation(PresentationDeclaration::new(
                    key,
                    "test presentation",
                    [FactKey::<u32>::new(fact_name).id()],
                    [FieldKey::new(fields[0].0)],
                ))
                .expect("register test presentation");
        }
    }

    fn test_graph() -> BindingGraph {
        let registry = BindingRegistry::new();
        register_owner(
            &registry,
            "test_ws",
            "ws",
            &[
                ("f_ordinary", "fact_ordinary", &["ws", "ordinary"], FieldScope::Workspace),
                ("f_second", "fact_second", &["ws", "second"], FieldScope::Workspace),
                ("f_global", "fact_global", &["ws", "global"], FieldScope::Global),
            ],
            Some(("test.ordinary", "fact_ordinary", &["ws", "ordinary"])),
        );
        register_owner(
            &registry,
            "test_skills",
            "skills",
            &[("f_skills", "fact_skills", &["skills", "items"], FieldScope::Workspace)],
            None,
        );
        register_owner(
            &registry,
            "test_mcp",
            "mcp",
            &[("f_mcp", "fact_mcp", &["mcp", "servers"], FieldScope::Workspace)],
            None,
        );
        registry.verify().expect("verify test graph")
    }

    fn doc(value: Value) -> ConfigDocument {
        value.as_object().cloned().expect("test document is an object")
    }

    fn segments(parts: &[&str]) -> Vec<String> {
        parts.iter().map(|part| (*part).to_string()).collect()
    }

    fn lower_sources(global_toml: ConfigDocument) -> LowerSources {
        let empty_sample = merge::EnvironmentSample::default();
        let environment_layer =
            crate::lower::EnvironmentLayer::from_sample(&empty_sample, "RCODE__");
        let lower_config = LowerConfig::new(
            None,
            Some(Arc::new(global_toml.clone())),
            Some(Arc::new(ConfigDocument::new())),
            None,
            Arc::new(ConfigDocument::new()),
            Arc::new(BTreeMap::new()),
        );
        LowerSources {
            preset_defaults: None,
            toml: Some(Arc::new(global_toml)),
            preset_initial: Arc::new(ConfigDocument::new()),
            environment: empty_sample,
            environment_layer,
            env_prefix: "RCODE__".to_string(),
            lower_config: Arc::new(lower_config),
        }
    }

    struct FakeRunner {
        commands: Mutex<Vec<String>>,
        outputs: BTreeMap<&'static str, &'static str>,
        on_run: Option<Box<dyn Fn(&str) + Send + Sync>>,
    }

    impl FakeRunner {
        fn new() -> Self {
            Self {
                commands: Mutex::new(Vec::new()),
                outputs: BTreeMap::new(),
                on_run: None,
            }
        }

        fn output(mut self, command: &'static str, output: &'static str) -> Self {
            self.outputs.insert(command, output);
            self
        }

        fn on_run(mut self, callback: impl Fn(&str) + Send + Sync + 'static) -> Self {
            self.on_run = Some(Box::new(callback));
            self
        }

        fn recorded(&self) -> Vec<String> {
            self.commands.lock().unwrap().clone()
        }
    }

    #[async_trait]
    impl crate::CommandRunner for FakeRunner {
        async fn run(&self, command: &str) -> CoreResult<String> {
            self.commands.lock().unwrap().push(command.to_string());
            if let Some(callback) = &self.on_run {
                callback(command);
            }
            Ok(self
                .outputs
                .get(command)
                .copied()
                .unwrap_or("command-output")
                .to_string())
        }
    }

    fn build_inputs<'a>(
        lower_sources: &'a LowerSources,
        raw: &'a WorkspaceRawLayers,
        graph: &'a BindingGraph,
        trust: Option<&'a WorkspaceTrustSnapshot>,
        gate: Option<&'a dyn WorkspaceTrustGate>,
        global_overlay: &'a BTreeMap<Vec<String>, toml::Value>,
        extension_overrides: &'a Overrides,
        cwd: &'a Path,
    ) -> WorkspaceBuildInputs<'a> {
        WorkspaceBuildInputs {
            lower_sources,
            selected_path: None,
            selected_path_source: SourceLayer::PresetOverride,
            extension_overrides,
            global_overlay,
            raw,
            graph,
            trust,
            gate,
            canonical_cwd: cwd,
        }
    }

    #[test]
    fn project_source_layer_ranks_and_flags_are_disjoint() {
        let order = [
            SourceLayer::BuiltInDefault,
            SourceLayer::PresetDefault,
            SourceLayer::File,
            SourceLayer::PresetOverride,
            SourceLayer::Environment,
            SourceLayer::ExtensionOverride,
            SourceLayer::ProjectSharedFile,
            SourceLayer::ProjectSharedExtension,
            SourceLayer::ProjectSharedTemporaryOverlay,
            SourceLayer::ProjectLocalFile,
            SourceLayer::ProjectLocalExtension,
            SourceLayer::ProjectLocalTemporaryOverlay,
            SourceLayer::TemporaryOverlay,
        ];
        for (index, layer) in order.into_iter().enumerate() {
            assert_eq!(layer.rank() as usize, index, "rank order for {layer:?}");
        }
        assert_eq!(
            SourceLayer::ProjectSharedTemporaryOverlay.flags(),
            SourceFlags {
                project_shared_temporary_overlay: true,
                ..SourceFlags::default()
            }
        );
        assert_eq!(
            SourceLayer::ProjectLocalTemporaryOverlay.flags(),
            SourceFlags {
                project_local_temporary_overlay: true,
                ..SourceFlags::default()
            }
        );
        let global_temp = SourceLayer::TemporaryOverlay.flags();
        assert!(global_temp.temporary_overlay);
        assert!(
            !global_temp.project_shared_temporary_overlay
                && !global_temp.project_local_temporary_overlay
        );
        for project in [
            SourceLayer::ProjectSharedFile,
            SourceLayer::ProjectSharedExtension,
            SourceLayer::ProjectSharedTemporaryOverlay,
            SourceLayer::ProjectLocalFile,
            SourceLayer::ProjectLocalExtension,
            SourceLayer::ProjectLocalTemporaryOverlay,
        ] {
            let flags = project.flags();
            assert!(!flags.file && !flags.extension_override && !flags.temporary_overlay);
            assert_eq!(
                flags.effective_origin(),
                EffectiveOrigin::Workspace,
                "project layer origin for {project:?}"
            );
        }
    }

    #[test]
    fn project_flat_region_matrix_and_field_scope_filter() {
        let graph = test_graph();
        let raw = doc(serde_json::json!({
            "ws": {
                "ordinary": "plain",
                "global": "dropped-global-scope",
                "undeclared": "dropped-undeclared"
            },
            "skills": {"items": {"s1": {"body": "skill"}}},
            "mcp": {"servers": {"m1": {"command": "srv"}}}
        }));

        // `.skills` alone authorizes only `skills.items`; base `config.shared` is not required.
        let skills_only = TestGate::new(&[PERMISSION_CONFIG_SHARED_SKILLS]).current();
        let filtered = filter_workspace_layer_document(
            &raw,
            SourceLayer::ProjectSharedFile,
            &graph,
            &skills_only,
            ProjectFile::Shared,
        )
        .expect("filter with standalone skills grant");
        assert!(filtered.get("ws").is_none());
        assert!(filtered.get("mcp").is_none());
        assert_eq!(
            filtered
                .get("skills")
                .and_then(|v| v.get("items"))
                .and_then(|v| v.get("s1"))
                .and_then(|v| v.get("body")),
            Some(&Value::String("skill".to_string()))
        );

        // Base grant admits ordinary Workspace fields only; default Global scope and undeclared
        // paths never enter project layers.
        let ordinary_only = TestGate::new(&[PERMISSION_CONFIG_SHARED]).current();
        let filtered = filter_workspace_layer_document(
            &raw,
            SourceLayer::ProjectSharedFile,
            &graph,
            &ordinary_only,
            ProjectFile::Shared,
        )
        .expect("filter with base grant");
        assert_eq!(
            filtered
                .get("ws")
                .and_then(|v| v.get("ordinary"))
                .and_then(Value::as_str),
            Some("plain")
        );
        assert!(filtered
            .get("ws")
            .and_then(|v| v.get("global"))
            .is_none());
        assert!(filtered
            .get("ws")
            .and_then(|v| v.get("undeclared"))
            .is_none());
        assert!(filtered.get("skills").is_none());
        assert!(filtered.get("mcp").is_none());

        // Selector and trust sections are rejected on TOML files/extensions, pruned on Temp.
        for bad in [
            serde_json::json!({"workspace_trust": {"enabled": true}}),
            serde_json::json!({"config_loader": {"path": "/tmp/x.toml"}}),
            serde_json::json!({"config_loader": "scalar-replacement"}),
        ] {
            let bad = doc(bad);
            let all = TestGate::new(&[
                PERMISSION_CONFIG_SHARED,
                PERMISSION_CONFIG_SHARED_SKILLS,
                PERMISSION_CONFIG_SHARED_MCP,
                PERMISSION_CONFIG_SHARED_EXECUTE,
            ])
            .current();
            assert!(filter_workspace_layer_document(
                &bad,
                SourceLayer::ProjectSharedFile,
                &graph,
                &all,
                ProjectFile::Shared,
            )
            .is_err());
            let pruned = filter_workspace_layer_document(
                &bad,
                SourceLayer::ProjectSharedTemporaryOverlay,
                &graph,
                &all,
                ProjectFile::Shared,
            )
            .expect("Temp prunes forbidden paths");
            assert!(pruned.is_empty());
        }

        // TOML `!command` in an authorized ordinary region requires `.execute`; Temp drops it.
        let command_doc = doc(serde_json::json!({"ws": {"ordinary": "!echo hi"}}));
        let base = TestGate::new(&[PERMISSION_CONFIG_SHARED]).current();
        assert!(filter_workspace_layer_document(
            &command_doc,
            SourceLayer::ProjectSharedFile,
            &graph,
            &base,
            ProjectFile::Shared,
        )
        .is_err());
        let with_execute = TestGate::new(&[
            PERMISSION_CONFIG_SHARED,
            PERMISSION_CONFIG_SHARED_EXECUTE,
        ])
        .current();
        let kept = filter_workspace_layer_document(
            &command_doc,
            SourceLayer::ProjectSharedFile,
            &graph,
            &with_execute,
            ProjectFile::Shared,
        )
        .expect("execute grant admits TOML command");
        assert_eq!(
            kept.get("ws")
                .and_then(|v| v.get("ordinary"))
                .and_then(Value::as_str),
            Some("!echo hi")
        );
        let temp_pruned = filter_workspace_layer_document(
            &command_doc,
            SourceLayer::ProjectSharedTemporaryOverlay,
            &graph,
            &with_execute,
            ProjectFile::Shared,
        )
        .expect("Temp drops executable strings");
        assert!(temp_pruned.is_empty());
    }

    #[tokio::test]
    async fn project_assembly_precedence_and_domain_snapshots() {
        let graph = test_graph();
        let global_toml = doc(serde_json::json!({"ws": {"ordinary": "global"}}));
        let lower = lower_sources(global_toml);
        let gate = TestGate::new(&[
            PERMISSION_CONFIG_SHARED,
            PERMISSION_CONFIG_SHARED_SKILLS,
            PERMISSION_CONFIG_LOCAL,
            PERMISSION_CONFIG_LOCAL_SKILLS,
        ]);
        let trust = gate.current();
        let mut overlay = BTreeMap::new();
        overlay.insert(
            vec!["ws".to_string(), "ordinary".to_string()],
            toml::Value::String("global-temp".to_string()),
        );
        let extensions = Overrides::default();
        let raw = WorkspaceRawLayers {
            shared_file: Some(doc(serde_json::json!({
                "ws": {"ordinary": "shared-file"},
                "skills": {"items": {"s1": {"body": "shared-skill"}}}
            }))),
            shared_extension: ConfigDocument::new(),
            local_file: Some(doc(serde_json::json!({
                "ws": {"ordinary": "local-file"}
            }))),
            local_extension: ConfigDocument::new(),
            shared_temp: doc(serde_json::json!({
                "ws": {"ordinary": "shared-temp"},
                "skills": {"items": {"s2": {"body": "shared-temp-skill"}}}
            })),
            local_temp: doc(serde_json::json!({
                "ws": {"ordinary": "local-temp"},
                "skills": {"items": {"l1": {"body": "local-skill"}}}
            })),
        };
        let cwd = Path::new("/tmp/rcode-project-test");
        let inputs = build_inputs(
            &lower,
            &raw,
            &graph,
            Some(&trust),
            Some(&gate),
            &overlay,
            &extensions,
            cwd,
        );
        let core = LoaderCore::new();
        let candidate = core
            .build_workspace_candidate(&inputs, 3, None)
            .await
            .expect("assemble workspace candidate");

        // Global Temp is highest overall; project skills.items/mcp.servers never enter snapshot().
        let ordinary = segments(&["ws", "ordinary"]);
        assert_eq!(
            value_at_map(&candidate.merged_document, &ordinary).and_then(Value::as_str),
            Some("global-temp")
        );
        assert!(
            value_at_map(&candidate.merged_document, &segments(&["skills", "items"])).is_none()
        );

        // Per-source isolated layer snapshots keep only that source's authorized subtrees.
        let shared_layer = candidate.shared_layer.as_ref().expect("shared layer");
        assert_eq!(
            value_at_map(shared_layer, &ordinary).and_then(Value::as_str),
            Some("shared-temp")
        );
        let shared_items = value_at_map(shared_layer, &segments(&["skills", "items"]))
            .and_then(Value::as_object)
            .expect("shared skills items");
        assert!(shared_items.contains_key("s1"));
        assert!(shared_items.contains_key("s2"));
        assert!(!shared_items.contains_key("l1"));

        let local_layer = candidate.local_layer.as_ref().expect("local layer");
        assert_eq!(
            value_at_map(local_layer, &ordinary).and_then(Value::as_str),
            Some("local-temp")
        );
        let local_items = value_at_map(local_layer, &segments(&["skills", "items"]))
            .and_then(Value::as_object)
            .expect("local skills items");
        assert!(local_items.contains_key("l1"));
        assert!(!local_items.contains_key("s1"));

        let full_read = candidate.full_sourced_read();
        assert!(!full_read.is_global_fallback());
        assert_eq!(full_read.trust_generation(), Some(1));
        let winner_flags = candidate
            .provenance()
            .flags_for_segments(&ordinary)
            .expect("proven full winner flags");
        assert!(winner_flags.temporary_overlay);
        assert!(!winner_flags.project_shared_temporary_overlay);
        assert!(!winner_flags.project_local_temporary_overlay);
        assert_eq!(
            full_read
                .snapshot()
                .document()
                .get("ws")
                .and_then(|v| v.get("ordinary"))
                .and_then(Value::as_str),
            Some("global-temp")
        );
        assert!(full_read
            .layer_snapshot(ConfigSourceLayer::ProjectShared)
            .is_some());
        assert!(full_read
            .layer_snapshot(ConfigSourceLayer::ProjectLocal)
            .is_some());

        // Provisional fallback includes global layers + root Global Temp only, never project layers.
        let fallback = candidate.fallback_sourced_read(42);
        assert!(fallback.is_global_fallback());
        assert_eq!(fallback.trust_generation(), Some(42));
        assert!(fallback
            .layer_snapshot(ConfigSourceLayer::ProjectShared)
            .is_none());
        assert!(fallback
            .layer_snapshot(ConfigSourceLayer::ProjectLocal)
            .is_none());
        assert_eq!(
            fallback
                .snapshot()
                .document()
                .get("ws")
                .and_then(|v| v.get("ordinary"))
                .and_then(Value::as_str),
            Some("global-temp")
        );
        assert_eq!(
            fallback.origin(),
            Disclosure::Known(EffectiveOrigin::Global)
        );
    }

    #[tokio::test]
    async fn project_command_spawn_cutoff_aborts_before_unauthorized_handoff() {
        let graph = test_graph();
        let lower = lower_sources(doc(serde_json::json!({"ws": {"ordinary": "global"}})));
        let gate = Arc::new(TestGate::new(&[
            PERMISSION_CONFIG_SHARED,
            PERMISSION_CONFIG_SHARED_EXECUTE,
        ]));
        let trust = gate.current();
        let raw = WorkspaceRawLayers {
            shared_file: Some(doc(serde_json::json!({
                "ws": {"ordinary": "!first", "second": "!second"}
            }))),
            ..WorkspaceRawLayers::default()
        };
        let extensions = Overrides::default();
        let overlay = BTreeMap::new();
        let cwd = Path::new("/tmp/rcode-cutoff-test");
        let inputs = build_inputs(
            &lower,
            &raw,
            &graph,
            Some(&trust),
            Some(gate.as_ref()),
            &overlay,
            &extensions,
            cwd,
        );
        let bumped = Arc::new(AtomicBool::new(false));
        let fake = Arc::new(FakeRunner::new().on_run({
            let bumped = Arc::clone(&bumped);
            let gate = Arc::clone(&gate);
            move |_command: &str| {
                if !bumped.swap(true, Ordering::SeqCst) {
                    gate.bump_generation();
                }
            }
        }));
        let mut core = LoaderCore::new();
        let trait_runner: Arc<dyn crate::CommandRunner> = fake.clone();
        core.command_runner = trait_runner;
        let error = core
            .build_workspace_candidate(&inputs, 1, None)
            .await
            .err()
            .expect("generation change at first handoff aborts build");
        assert!(
            error.to_string().contains("cutoff rejected"),
            "unexpected error: {error}"
        );
        // First command spawned, second never reached because generation changed at first handoff.
        assert_eq!(fake.recorded(), vec!["first".to_string()]);

        // Without `.execute` grant the TOML source rejects before any process is spawned.
        let no_execute = TestGate::new(&[PERMISSION_CONFIG_SHARED]).current();
        let raw_two = WorkspaceRawLayers {
            shared_file: Some(doc(serde_json::json!({
                "ws": {"ordinary": "!first"}
            }))),
            ..WorkspaceRawLayers::default()
        };
        let fake = Arc::new(FakeRunner::new());
        let mut core = LoaderCore::new();
        let trait_runner: Arc<dyn crate::CommandRunner> = fake.clone();
        core.command_runner = trait_runner;
        let inputs = build_inputs(
            &lower,
            &raw_two,
            &graph,
            Some(&no_execute),
            Some(gate.as_ref()),
            &overlay,
            &extensions,
            cwd,
        );
        let error = core
            .build_workspace_candidate(&inputs, 2, None)
            .await
            .err()
            .expect("missing execute grant rejects TOML command source");
        assert!(error.to_string().contains("execute trust grant"));
        assert!(fake.recorded().is_empty());
    }

    #[tokio::test]
    async fn project_last_good_drops_revoked_execute_and_keeps_plain_values() {
        let graph = test_graph();
        let lower = lower_sources(doc(serde_json::json!({
            "ws": {"ordinary": "global", "second": "global-second"}
        })));
        let gate = TestGate::new(&[
            PERMISSION_CONFIG_SHARED,
            PERMISSION_CONFIG_SHARED_EXECUTE,
        ]);
        let trust = gate.current();
        let extensions = Overrides::default();
        let overlay = BTreeMap::new();
        let cwd = Path::new("/tmp/rcode-last-good-test");
        let raw = WorkspaceRawLayers {
            shared_file: Some(doc(serde_json::json!({
                "ws": {"ordinary": "prior-plain", "second": "!prio"}
            }))),
            ..WorkspaceRawLayers::default()
        };
        let inputs = build_inputs(
            &lower,
            &raw,
            &graph,
            Some(&trust),
            Some(&gate),
            &overlay,
            &extensions,
            cwd,
        );
        let fake = Arc::new(FakeRunner::new().output("prio", "prio-out"));
        let mut core = LoaderCore::new();
        let trait_runner: Arc<dyn crate::CommandRunner> = fake.clone();
        core.command_runner = trait_runner;
        let prior = core
            .build_workspace_candidate(&inputs, 1, None)
            .await
            .expect("prior candidate");
        assert_eq!(fake.recorded(), vec!["prio".to_string()]);
        assert_eq!(
            value_at_map(&prior.merged_document, &segments(&["ws", "second"]))
                .and_then(Value::as_str),
            Some("prio-out")
        );

        // Fresh source is rejected (forbidden trust section); `.execute` was revoked meanwhile.
        gate.revoke(PERMISSION_CONFIG_SHARED_EXECUTE);
        let trust_revoked = gate.current();
        let bad_raw = WorkspaceRawLayers {
            shared_file: Some(doc(serde_json::json!({
                "workspace_trust": {"enabled": true},
                "ws": {"ordinary": "new"},
            }))),
            ..WorkspaceRawLayers::default()
        };
        let inputs = build_inputs(
            &lower,
            &bad_raw,
            &graph,
            Some(&trust_revoked),
            Some(&gate),
            &overlay,
            &extensions,
            cwd,
        );
        let last_good = core
            .build_workspace_candidate(&inputs, 2, Some(&prior))
            .await
            .expect("last-good candidate");
        // Plain value retained from prior while its base grant still holds.
        assert_eq!(
            value_at_map(&last_good.merged_document, &segments(&["ws", "ordinary"]))
                .and_then(Value::as_str),
            Some("prior-plain")
        );
        let source = last_good
            .provenance()
            .source_for_segments(&segments(&["ws", "ordinary"]))
            .expect("proven plain source");
        assert!(source.project_shared_file);
        // Command-derived value dropped (never retained, never respawned) -> global fallback value.
        assert_eq!(
            value_at_map(&last_good.merged_document, &segments(&["ws", "second"]))
                .and_then(Value::as_str),
            Some("global-second")
        );
        assert_eq!(fake.recorded(), vec!["prio".to_string()]);
        assert!(last_good
            .provenance()
            .source_for_segments(&segments(&["ws", "ordinary"]))
            .is_some_and(|flags| flags.project_shared_file));
        assert_eq!(
            value_at_map(&last_good.merged_document, &segments(&["ws", "second"]))
                .and_then(Value::as_str),
            Some("global-second")
        );
    }

    #[tokio::test]
    async fn project_validation_restart_reversion_skips_revoked_project_provenance() {
        let graph = test_graph();
        let scope = rcode_core::Scope::new_root(doc(serde_json::json!({
            "ws": {
                "ordinary": "root-plain",
                "second": "root-second",
                "global": "root-global"
            }
        })));
        for path in [
            vec!["ws", "ordinary"],
            vec!["ws", "second"],
            vec!["ws", "global"],
        ] {
            scope
                .config_store()
                .declare_restart_required(ConfigPath::new(path).expect("restart path"))
                .expect("declare restart path");
        }
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze startup");

        let raw_project = doc(serde_json::json!({
            "ws": {"ordinary": "project-plain", "second": "!cmd"}
        }));
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&raw_project, SourceLayer::ProjectSharedFile);
        provenance.mark_commands(&raw_project);
        provenance.matches_document(&raw_project);
        assert!(provenance.is_proven_complete());

        let trust = TestGate::new(&[PERMISSION_CONFIG_SHARED]).current();
        let mut candidate = doc(serde_json::json!({
            "ws": {
                "ordinary": "candidate-plain",
                "second": "candidate-tainted",
                "global": "candidate-global"
            }
        }));
        validate_workspace_candidate(&scope, &graph, &mut candidate, Some(&provenance), &trust)
            .await
            .expect("validate candidate");
        // Granted project plain value reverts to the root active value.
        assert_eq!(
            value_at_map(&candidate, &segments(&["ws", "ordinary"])).and_then(Value::as_str),
            Some("root-plain")
        );
        // Tainted project value whose `.execute` grant is absent is NEVER reinstated by reversion.
        assert_eq!(
            value_at_map(&candidate, &segments(&["ws", "second"])).and_then(Value::as_str),
            Some("candidate-tainted")
        );
        // Global-scope restart path reverts regardless of project provenance.
        assert_eq!(
            value_at_map(&candidate, &segments(&["ws", "global"])).and_then(Value::as_str),
            Some("root-global")
        );
    }

    #[tokio::test]
    async fn gate3_cross_source_commands_and_literals_resolve_from_own_source() {
        let graph = test_graph();
        let lower = lower_sources(doc(serde_json::json!({
            "ws": {"ordinary": "!global-cmd"},
            "root_literal": "\\!root-escaped"
        })));
        let gate = TestGate::new(&[
            PERMISSION_CONFIG_SHARED,
            PERMISSION_CONFIG_SHARED_EXECUTE,
            PERMISSION_CONFIG_SHARED_SKILLS,
            PERMISSION_CONFIG_LOCAL,
            PERMISSION_CONFIG_LOCAL_EXECUTE,
        ]);
        let trust = gate.current();
        let raw = WorkspaceRawLayers {
            shared_file: Some(doc(serde_json::json!({
                "ws": {"ordinary": "!shared-cmd", "second": "!bang-cmd"},
                "skills": {"items": {"s1": {"body": "\\!skill-escaped"}}}
            }))),
            local_file: Some(doc(serde_json::json!({
                "ws": {"ordinary": "!local-cmd"}
            }))),
            ..WorkspaceRawLayers::default()
        };
        let extensions = Overrides::default();
        let overlay = BTreeMap::new();
        let cwd = Path::new("/tmp/rcode-gate3-commands");
        let inputs = build_inputs(
            &lower,
            &raw,
            &graph,
            Some(&trust),
            Some(&gate),
            &overlay,
            &extensions,
            cwd,
        );
        let fake = Arc::new(
            FakeRunner::new()
                .output("global-cmd", "global-out")
                .output("shared-cmd", "shared-out")
                .output("local-cmd", "local-out")
                .output("bang-cmd", "!recursive-bang"),
        );
        let mut core = LoaderCore::new();
        core.command_runner = fake.clone();
        let candidate = core
            .build_workspace_candidate(&inputs, 1, None)
            .await
            .expect("workspace build succeeds");

        let ordinary = segments(&["ws", "ordinary"]);
        let second = segments(&["ws", "second"]);
        assert_eq!(
            value_at_map(&candidate.merged_document, &ordinary).and_then(Value::as_str),
            Some("local-out")
        );
        assert_eq!(
            value_at_map(&candidate.global_layer_document, &ordinary).and_then(Value::as_str),
            Some("global-out")
        );
        assert_eq!(
            value_at_map(&candidate.global_layer_document, &segments(&["root_literal"]))
                .and_then(Value::as_str),
            Some("!root-escaped")
        );
        let shared_layer = candidate.shared_layer.as_ref().expect("shared layer");
        assert_eq!(
            value_at_map(shared_layer, &ordinary).and_then(Value::as_str),
            Some("shared-out")
        );
        assert_eq!(
            value_at_map(shared_layer, &second).and_then(Value::as_str),
            Some("!recursive-bang")
        );
        assert_eq!(
            value_at_map(shared_layer, &segments(&["skills", "items", "s1", "body"]))
                .and_then(Value::as_str),
            Some("!skill-escaped")
        );
        let local_layer = candidate.local_layer.as_ref().expect("local layer");
        assert_eq!(
            value_at_map(local_layer, &ordinary).and_then(Value::as_str),
            Some("local-out")
        );

        let calls = fake.recorded();
        assert_eq!(calls.len(), 4, "each distinct (source, path, expr) runs once: {calls:?}");
        for command in ["global-cmd", "shared-cmd", "local-cmd", "bang-cmd"] {
            assert_eq!(calls.iter().filter(|call| call.as_str() == command).count(), 1);
        }
        for forbidden in ["root-escaped", "skill-escaped", "recursive-bang", "!recursive-bang"] {
            assert!(!calls.iter().any(|call| call == forbidden), "unexpected spawn: {forbidden}");
        }
    }

    #[tokio::test]
    async fn gate3_project_cutoff_evidence_tracks_masking_taint_and_conflicts() {
        use rcode_config_contract::OverrideOp;

        let graph = test_graph();
        let lower = lower_sources(doc(serde_json::json!({})));
        let gate = TestGate::new(&[
            PERMISSION_CONFIG_SHARED,
            PERMISSION_CONFIG_SHARED_EXECUTE,
            PERMISSION_CONFIG_LOCAL,
        ]);
        let trust = gate.current();
        let raw = WorkspaceRawLayers {
            shared_file: Some(doc(serde_json::json!({
                "ws": {"ordinary": "same", "second": "!tainted-cmd"}
            }))),
            local_file: Some(doc(serde_json::json!({
                "ws": {"ordinary": "same"}
            }))),
            ..WorkspaceRawLayers::default()
        };
        let overlay = BTreeMap::new();
        let cwd = Path::new("/tmp/rcode-gate3-cutoff");
        let clean_ext = Overrides::default();
        let clean_inputs = build_inputs(
            &lower,
            &raw,
            &graph,
            Some(&trust),
            Some(&gate),
            &overlay,
            &clean_ext,
            cwd,
        );
        let fake = Arc::new(FakeRunner::new().output("tainted-cmd", "tainted-out"));
        let mut core = LoaderCore::new();
        core.command_runner = fake;
        let clean = core
            .build_workspace_candidate(&clean_inputs, 1, None)
            .await
            .expect("clean candidate");

        let ordinary = segments(&["ws", "ordinary"]);
        let second = segments(&["ws", "second"]);
        let shared_cut = clean.project_cutoff(ProjectFile::Shared);
        assert_eq!(
            value_at_map(shared_cut.cutoff_document(), &ordinary).and_then(Value::as_str),
            Some("same")
        );
        // Higher Local layer takes over with an EQUAL value: still masked by higher contribution.
        assert_eq!(shared_cut.shadowed_by_higher(&ordinary), Some(true));
        assert_eq!(
            clean
                .project_cutoff(ProjectFile::Local)
                .shadowed_by_higher(&ordinary),
            Some(false)
        );
        // Raw command taint and extension conflicts fail closed to no source flags.
        assert!(shared_cut.source_flags(&second).is_none());
        assert!(shared_cut
            .source_flags(&ordinary)
            .is_some_and(|flags| flags.project_shared_file));
        assert_eq!(shared_cut.cutoff_snapshot(42).version(), 42);

        let mut conflict_ext = Overrides::default();
        let conflict_path = ConfigPath::new(["ws", "ordinary"]).unwrap();
        conflict_ext
            .apply("owner-a", vec![OverrideOp::Set(conflict_path.clone(), serde_json::json!("a"))])
            .expect("apply owner-a");
        conflict_ext
            .apply("owner-b", vec![OverrideOp::Set(conflict_path, serde_json::json!("b"))])
            .expect("apply owner-b");
        let conflict_inputs = build_inputs(
            &lower,
            &raw,
            &graph,
            Some(&trust),
            Some(&gate),
            &overlay,
            &conflict_ext,
            cwd,
        );
        let conflicted = core
            .build_workspace_candidate(&conflict_inputs, 2, None)
            .await
            .expect("conflicted candidate builds");
        assert!(conflicted
            .project_cutoff(ProjectFile::Shared)
            .source_flags(&ordinary)
            .is_none());
    }
}
