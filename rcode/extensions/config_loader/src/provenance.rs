mod lineage;

use super::{LoaderCore, NAMESPACE};
use rcode_config_contract::{
    AuxiliaryInput, FieldPath, FieldSourceEvidence, MemberSelection, OverrideHint,
    PresentationMetadata, PresentationProjection, PresentationView, ProtectedPath,
    ProtectedPathSegment, SourceFlags,
};
use rcode_core::{
    ConfigDocument, ConfigPath, ConfigSnapshot, ConfigStore, CoreResult, Scope,
};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use lineage::{LayerMode, LayerRecord};


#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum SourceLayer {
    BuiltInDefault,
    PresetDefault,
    File,
    PresetOverride,
    Environment,
    ExtensionOverride,
    ProjectSharedFile,
    ProjectSharedExtension,
    ProjectSharedTemporaryOverlay,
    ProjectLocalFile,
    ProjectLocalExtension,
    ProjectLocalTemporaryOverlay,
    /// Process-root Global Temp (`temporary_overlay`), highest layer overall (`CFG-API-02`).
    TemporaryOverlay,
}

impl SourceLayer {
    /// Strictly increasing low-to-high precedence rank (`CFG-API-02`, `CFG-API-13`).
    pub(crate) fn rank(self) -> u8 {
        match self {
            Self::BuiltInDefault => 0,
            Self::PresetDefault => 1,
            Self::File => 2,
            Self::PresetOverride => 3,
            Self::Environment => 4,
            Self::ExtensionOverride => 5,
            Self::ProjectSharedFile => 6,
            Self::ProjectSharedExtension => 7,
            Self::ProjectSharedTemporaryOverlay => 8,
            Self::ProjectLocalFile => 9,
            Self::ProjectLocalExtension => 10,
            Self::ProjectLocalTemporaryOverlay => 11,
            Self::TemporaryOverlay => 12,
        }
    }

    pub(crate) fn flags(self) -> SourceFlags {
        let mut flags = SourceFlags::default();
        match self {
            Self::BuiltInDefault => flags.built_in_default = true,
            Self::PresetDefault => flags.preset_default = true,
            Self::File => flags.file = true,
            Self::PresetOverride => flags.preset_override = true,
            Self::Environment => flags.environment_override = true,
            Self::ExtensionOverride => flags.extension_override = true,
            Self::ProjectSharedFile => flags.project_shared_file = true,
            Self::ProjectSharedExtension => flags.project_shared_extension = true,
            Self::ProjectSharedTemporaryOverlay => {
                flags.project_shared_temporary_overlay = true;
            }
            Self::ProjectLocalFile => flags.project_local_file = true,
            Self::ProjectLocalExtension => flags.project_local_extension = true,
            Self::ProjectLocalTemporaryOverlay => {
                flags.project_local_temporary_overlay = true;
            }
            Self::TemporaryOverlay => flags.temporary_overlay = true,
        }
        flags
    }

    /// Recovers one exact layer from a single-layer flag set (`SourceNode` leaf flags).
    pub(crate) fn from_single_flags(flags: SourceFlags) -> Option<Self> {
        const ALL: [SourceLayer; 13] = [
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
        ALL.into_iter().find(|layer| layer.flags() == flags)
    }
}

#[derive(Clone)]
struct SourceNode {
    flags: SourceFlags,
    /// Layers that replaced this node's structure as a whole (environment assignment at this
    /// path or a non-object/object collision), used only by selected-member proofs.
    structural: SourceFlags,
    /// Whether this node is an explicit JSON null, projected as a nullable terminal by member
    /// selections instead of a shape mismatch.
    null: bool,
    kind: SourceKind,
}

#[derive(Clone)]
enum SourceKind {
    Object(BTreeMap<String, SourceNode>),
    Array(Vec<SourceNode>),
    Scalar,
}

impl SourceNode {
    fn empty_object() -> Self {
        Self {
            flags: SourceFlags::default(),
            structural: SourceFlags::default(),
            null: false,
            kind: SourceKind::Object(BTreeMap::new()),
        }
    }

    fn from_value(value: &Value, layer: SourceLayer) -> Self {
        match value {
            Value::Object(object) if object.is_empty() => Self {
                flags: layer.flags(),
                structural: SourceFlags::default(),
                null: false,
                kind: SourceKind::Object(BTreeMap::new()),
            },
            Value::Object(object) => Self {
                flags: SourceFlags::default(),
                structural: SourceFlags::default(),
                null: false,
                kind: SourceKind::Object(
                    object
                        .iter()
                        .map(|(key, value)| (key.clone(), Self::from_value(value, layer)))
                        .collect(),
                ),
            },
            Value::Array(array) => Self {
                flags: layer.flags(),
                structural: SourceFlags::default(),
                null: false,
                kind: SourceKind::Array(
                    array.iter().map(|value| Self::from_value(value, layer)).collect(),
                ),
            },
            _ => Self {
                flags: layer.flags(),
                structural: SourceFlags::default(),
                null: value.is_null(),
                kind: SourceKind::Scalar,
            },
        }
    }

    fn from_value_replacing(value: &Value, layer: SourceLayer) -> Self {
        let mut node = Self::from_value(value, layer);
        node.structural = layer.flags();
        node
    }

    fn aggregate_flags(&self) -> SourceFlags {
        let mut flags = self.flags;
        match &self.kind {
            SourceKind::Object(children) => {
                for child in children.values() {
                    combine_flags(&mut flags, child.aggregate_flags());
                }
            }
            SourceKind::Array(items) => {
                for item in items {
                    combine_flags(&mut flags, item.aggregate_flags());
                }
            }
            SourceKind::Scalar => {}
        }
        flags
    }

    fn matches_value_shape(&self, value: &Value) -> bool {
        match (&self.kind, value) {
            (SourceKind::Object(nodes), Value::Object(values)) => {
                nodes.len() == values.len()
                    && nodes.iter().all(|(key, node)| {
                        values
                            .get(key)
                            .is_some_and(|value| node.matches_value_shape(value))
                    })
            }
            (SourceKind::Array(nodes), Value::Array(values)) => {
                nodes.len() == values.len()
                    && nodes
                        .iter()
                        .zip(values)
                        .all(|(node, value)| node.matches_value_shape(value))
            }
            (SourceKind::Scalar, value) => !value.is_object() && !value.is_array(),
            _ => false,
        }
    }
}

/// Value-free source precedence and executable-taint evidence for one unresolved candidate.
#[derive(Clone)]
pub(crate) struct CandidateProvenance {
    root: BTreeMap<String, SourceNode>,
    tainted: BTreeSet<Vec<String>>,
    withheld: BTreeSet<Vec<String>>,
    conflicts: BTreeSet<Vec<String>>,
    conflicts_complete: bool,
    extension_override_present: bool,
    complete: bool,
    layers: Vec<LayerRecord>,
}

impl Default for CandidateProvenance {
    fn default() -> Self {
        Self {
            root: BTreeMap::new(),
            tainted: BTreeSet::new(),
            withheld: BTreeSet::new(),
            conflicts: BTreeSet::new(),
            conflicts_complete: true,
            extension_override_present: false,
            complete: true,
            layers: Vec::new(),
        }
    }
}

impl CandidateProvenance {
    /// Deep-merges one object layer using `merge::merge_document` precedence (`CFG-API-02`).
    pub(crate) fn merge_layer(&mut self, document: &ConfigDocument, layer: SourceLayer) {
        self.layers
            .push(LayerRecord::deep_merge(layer, document));
        merge_object(&mut self.root, document, layer);
    }

    /// Records conflicted public extension override paths so presentation fails closed on them.
    pub(crate) fn record_extension_conflicts(&mut self, conflicts: &[String]) {
        for rendered in conflicts {
            match parse_conflict_path(rendered) {
                Some(path) => {
                    self.conflicts.insert(path);
                }
                None => {
                    self.conflicts_complete = false;
                }
            }
        }
    }

    pub(crate) fn mark_extension_override_present(&mut self) {
        self.extension_override_present = true;
    }

    /// Labels environment assignments on the exact already-merged document shape.
    pub(crate) fn apply_environment(
        &mut self,
        variables: &[(String, String)],
        prefix: &str,
        document: &ConfigDocument,
    ) {
        let mut environment_document = ConfigDocument::new();
        let environment_paths = crate::merge::apply_env_overrides_with_assignments(
            &mut environment_document,
            variables,
            prefix,
        );
        self.layers.push(LayerRecord::environment(
            SourceLayer::Environment,
            environment_document,
            environment_paths,
        ));
        let mut assignments = environment_assignments(variables, prefix);
        assignments.sort();
        assignments.dedup();
        apply_environment_source_tree(&mut self.root, document, &assignments);
    }

    /// Mirrors `write_selected_path` after the write without retaining the selected path text.
    pub(crate) fn set_selected_path_source(
        &mut self,
        document: &ConfigDocument,
        layer: SourceLayer,
    ) {
        let Some(section) = document.get("config_loader").and_then(Value::as_object) else {
            return;
        };
        let path_value = section.get("path");
        let present = path_value.is_some();
        let mut path_document = ConfigDocument::new();
        if let Some(value) = path_value {
            let mut path_section = ConfigDocument::new();
            path_section.insert("path".to_string(), value.clone());
            path_document.insert("config_loader".to_string(), Value::Object(path_section));
        }
        self.layers.push(LayerRecord::selected_path(
            layer,
            path_document,
            present,
        ));
        let Some(path_value) = path_value else {
            remove_path(&mut self.root, &["config_loader", "path"]);
            return;
        };
        let Some(SourceNode { kind: SourceKind::Object(section), .. }) =
            self.root.get_mut("config_loader")
        else {
            let mut children = BTreeMap::new();
            children.insert("path".to_string(), SourceNode::from_value(path_value, layer));
            self.root.insert(
                "config_loader".to_string(),
                SourceNode {
                    flags: SourceFlags::default(),
                    structural: SourceFlags::default(),
                    null: false,
                    kind: SourceKind::Object(children),
                },
            );
            return;
        };
        section.insert("path".to_string(), SourceNode::from_value(path_value, layer));
    }

    /// Marks the strings the existing resolver executes before substitution (`CFG-ACC-16`).
    pub(crate) fn mark_commands(&mut self, document: &ConfigDocument) {
        let mut path = Vec::new();
        for (key, value) in document {
            path.push(key.clone());
            mark_command_values(value, &mut path, &mut self.tainted);
            path.clear();
        }
    }

    pub(crate) fn withhold_pending_paths(&mut self, paths: &[ConfigPath]) {
        self.withheld
            .extend(paths.iter().map(|path| path.segments().to_vec()));
    }

    /// Carries the proven active source tree, taint and conflicts into restart-reverted paths
    /// when the receipt identifies the same active snapshot.
    fn retain_pending_sources(&mut self, active: &Self, paths: &[ConfigPath]) {
        if !self.complete || !active.complete {
            return;
        }
        self.conflicts_complete &= active.conflicts_complete;
        for path in paths {
            let segments = path.segments();
            self.tainted
                .retain(|unsafe_path| !paths_intersect(unsafe_path, segments));
            self.tainted.extend(
                active
                    .tainted
                    .iter()
                    .filter(|unsafe_path| paths_intersect(unsafe_path, segments))
                    .cloned(),
            );
            self.conflicts
                .retain(|unsafe_path| !paths_intersect(unsafe_path, segments));
            self.conflicts.extend(
                active
                    .conflicts
                    .iter()
                    .filter(|unsafe_path| paths_intersect(unsafe_path, segments))
                    .cloned(),
            );
            self.withheld
                .retain(|unsafe_path| !paths_intersect(unsafe_path, segments));
            self.withheld.extend(
                active
                    .withheld
                    .iter()
                    .filter(|unsafe_path| paths_intersect(unsafe_path, segments))
                    .cloned(),
            );
            match lookup(&active.root, segments) {
                Lookup::Found(node) => set_path(&mut self.root, segments, node.clone()),
                Lookup::Missing => remove_path(
                    &mut self.root,
                    &segments.iter().map(String::as_str).collect::<Vec<_>>(),
                ),
                Lookup::Blocked => {
                    remove_path(
                        &mut self.root,
                        &segments.iter().map(String::as_str).collect::<Vec<_>>(),
                    );
                    self.withheld.insert(segments.to_vec());
                }
            }
        }
    }

    /// Removes unproven desired-source nodes from paths reverted by Core.
    fn discard_pending_paths(&mut self, paths: &[ConfigPath]) {
        for path in paths {
            let segments = path.segments();
            self.tainted
                .retain(|unsafe_path| !paths_intersect(unsafe_path, segments));
            self.conflicts
                .retain(|unsafe_path| !paths_intersect(unsafe_path, segments));
            self.withheld
                .retain(|unsafe_path| !paths_intersect(unsafe_path, segments));
            remove_path(
                &mut self.root,
                &segments.iter().map(String::as_str).collect::<Vec<_>>(),
            );
        }
    }



    pub(crate) fn matches_document(&mut self, document: &ConfigDocument) {
        self.complete = self.root.len() == document.len()
            && self.root.iter().all(|(key, node)| {
                document
                    .get(key)
                    .is_some_and(|value| node.matches_value_shape(value))
            });
    }

    pub(crate) fn source_for_segments(&self, path: &[String]) -> Option<SourceFlags> {
        if !self.complete || self.path_is_unsafe(path) {
            return None;
        }
        match lookup(&self.root, path) {
            Lookup::Found(node) => {
                let flags = node.aggregate_flags();
                has_any_flag(flags).then_some(flags)
            }
            Lookup::Missing => Some(SourceLayer::BuiltInDefault.flags()),
            Lookup::Blocked => None,
        }
    }

    /// Proven winning closure source flags at `path` (`CQC-API-05`).
    pub(crate) fn flags_for_segments(&self, path: &[String]) -> Option<SourceFlags> {
        self.source_for_segments(path)
    }

    /// Provenance source flags for one field of `metadata`, honoring member selection.
    pub(crate) fn source_flags_for_field(
        &self,
        metadata: &PresentationMetadata,
        field: &FieldPath,
    ) -> Option<SourceFlags> {
        field_source_for(self, metadata, field)
    }

    /// Aggregate non-selector source flags when the whole provenance tree is proven complete.
    pub(crate) fn aggregate_source_flags(&self) -> Option<SourceFlags> {
        if self.complete && self.conflicts_complete {
            Some(self.aggregate_hint_flags())
        } else {
            None
        }
    }

    pub(crate) fn is_proven_complete(&self) -> bool {
        self.complete && self.conflicts_complete
    }

    pub(crate) fn path_has_taint(&self, path: &[String]) -> bool {
        self.tainted.iter().any(|tainted| paths_intersect(tainted, path))
    }

    /// Single winning `SourceLayer` recorded at an exact leaf path (for command source cutoff).
    pub(crate) fn layer_for_value_segments(&self, path: &[String]) -> Option<SourceLayer> {
        let (first, rest) = path.split_first()?;
        let mut node = self.root.get(first)?;
        for segment in rest {
            node = match &node.kind {
                SourceKind::Object(children) => children.get(segment)?,
                SourceKind::Array(items) => {
                    let index = segment.parse::<usize>().ok()?;
                    items.get(index)?
                }
                SourceKind::Scalar => return None,
            };
        }
        SourceLayer::from_single_flags(node.flags)
            .or_else(|| highest_layer(node.aggregate_flags()).ok().flatten())
    }

    /// Flat source evidence entries for a set of closure field paths; unsafe/unproven omitted.
    pub(crate) fn field_evidence_for_paths(
        &self,
        paths: &BTreeSet<FieldPath>,
    ) -> Vec<FieldSourceEvidence> {
        let mut evidence = Vec::with_capacity(paths.len());
        for path in paths {
            if let Some(source) = self.source_for_segments(&field_segments(path)) {
                evidence.push(FieldSourceEvidence { path: *path, source });
            }
        }
        evidence
    }

    /// Selection-scoped source proof: only selected member paths/ancestors participate.
    pub(super) fn selected_source_for_segments(
        &self,
        path: &[String],
        selection: &MemberSelection,
    ) -> Option<MemberProof> {
        if !self.complete || !self.conflicts_complete {
            return None;
        }
        prove_selection(
            &self.root,
            path,
            selection,
            &[&self.tainted, &self.withheld, &self.conflicts],
        )
    }

    fn path_is_unsafe(&self, path: &[String]) -> bool {
        if !self.conflicts_complete {
            return true;
        }
        self.tainted
            .iter()
            .chain(&self.withheld)
            .chain(&self.conflicts)
            .any(|unsafe_path| paths_intersect(path, unsafe_path))
    }

    fn aggregate_hint_flags(&self) -> SourceFlags {
        let mut flags = SourceFlags::default();
        let mut path = Vec::new();
        for (key, node) in &self.root {
            // Loader controls and path selectors are not user-value override participation.
            if key == NAMESPACE {
                continue;
            }
            path.push(key.clone());
            self.aggregate_hint_node(node, &mut path, &mut flags);
            path.pop();
        }
        flags
    }

    fn aggregate_hint_node(
        &self,
        node: &SourceNode,
        path: &mut Vec<String>,
        flags: &mut SourceFlags,
    ) {
        if !self.withheld.iter().any(|withheld| paths_intersect(path, withheld)) {
            combine_flags(flags, node.flags);
        }
        match &node.kind {
            SourceKind::Object(children) => {
                for (key, child) in children {
                    path.push(key.clone());
                    self.aggregate_hint_node(child, path, flags);
                    path.pop();
                }
            }
            SourceKind::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    path.push(index.to_string());
                    self.aggregate_hint_node(item, path, flags);
                    path.pop();
                }
            }
            SourceKind::Scalar => {}
        }
    }

    fn override_present(&self) -> Option<bool> {
        if !self.complete {
            return None;
        }
        let flags = self.aggregate_hint_flags();
        Some(
            self.extension_override_present
                || flags.preset_override
                || flags.environment_override
                || flags.extension_override
                || flags.temporary_overlay,
        )
    }

    /// Whether a snapshot-derived inventory name may be shown without exposing tainted or
    /// environment-derived structure (`CQC-API-02`, `CFG-EXC-06`).
    #[cfg(test)]
    fn inventory_path_allowed(&self, path: &[String]) -> bool {
        if !self.complete || !self.conflicts_complete {
            return false;
        }
        for unsafe_path in self
            .tainted
            .iter()
            .chain(&self.withheld)
            .chain(&self.conflicts)
        {
            if path.starts_with(unsafe_path) {
                return false;
            }
        }
        self.environment_path_allowed(path)
    }

    #[cfg(test)]
    fn inventory_protected_path_allowed(&self, path: &ProtectedPath) -> bool {
        if !self.inventory_unsafe_path_allowed(path) {
            return false;
        }
        let keys: Vec<String> = path.keys().map(str::to_owned).collect();
        Self::environment_path_allowed_in(&self.layers, &keys)
    }

    fn inventory_unsafe_path_allowed(&self, path: &ProtectedPath) -> bool {
        if !self.complete || !self.conflicts_complete {
            return false;
        }
        for unsafe_path in self
            .tainted
            .iter()
            .chain(&self.withheld)
            .chain(&self.conflicts)
        {
            if protected_path_starts_with(path, unsafe_path) {
                return false;
            }
        }
        true
    }

    #[cfg(test)]
    fn environment_path_allowed(&self, keys: &[String]) -> bool {
        Self::environment_path_allowed_in(&self.layers, keys)
    }

    fn environment_path_allowed_in(layers: &[LayerRecord], keys: &[String]) -> bool {
        for record in layers {
            let LayerMode::Environment { assignments } = &record.mode else {
                continue;
            };
            for assignment in assignments.iter() {
                if keys.starts_with(assignment) {
                    return false;
                }
                if assignment.starts_with(keys)
                    && !Self::path_exists_in_non_environment_layer_in(layers, keys)
                {
                    return false;
                }
            }
        }
        true
    }

    fn path_exists_in_non_environment_layer_in(
        layers: &[LayerRecord],
        path: &[String],
    ) -> bool {
        layers.iter().any(|record| {
            !matches!(record.mode, LayerMode::Environment { .. })
                && document_has_path(&record.document, path)
        })
    }
}

#[derive(Clone)]
struct DesiredProof {
    /// Resolved accepted desired document used for the pending auxiliary view.
    document: Arc<ConfigDocument>,
    /// Pre-command-resolution desired document retained to compare raw saved sources
    /// without re-executing commands.
    raw_document: Arc<ConfigDocument>,
    provenance: CandidateProvenance,
    pending_paths: Vec<ConfigPath>,
}

#[derive(Clone)]
struct RetainedLineage {
    path: Vec<String>,
    layers: Option<Vec<LayerRecord>>,
}

#[derive(Clone)]
pub(super) struct SnapshotProof {
    snapshot: Arc<ConfigSnapshot>,
    provenance: CandidateProvenance,
    desired: Option<DesiredProof>,
    /// Accepted final pending set, used only for desired reporting and membership checks.
    pending_paths: Vec<ConfigPath>,
    /// Exact pre-reversion comparator-difference paths from the authority receipt; the only
    /// paths whose effective sources, lineage and taint are retained from the prior active view.
    reverted_paths: Vec<ConfigPath>,
    retained: Vec<RetainedLineage>,
}

/// One immutable accepted proof captured once for all views of an inspection (`CQC-API-02`).
pub(super) struct AcceptedProof {
    proof: SnapshotProof,
}

impl SnapshotProof {
    pub(super) fn new(snapshot: Arc<ConfigSnapshot>, provenance: CandidateProvenance) -> Self {
        Self {
            snapshot,
            provenance,
            desired: None,
            pending_paths: Vec::new(),
            reverted_paths: Vec::new(),
            retained: Vec::new(),
        }
    }

    pub(crate) fn provenance_for_snapshot(
        &self,
        snapshot: &Arc<ConfigSnapshot>,
    ) -> Option<&CandidateProvenance> {
        (Arc::ptr_eq(&self.snapshot, snapshot) && self.provenance.is_proven_complete())
            .then_some(&self.provenance)
    }

    fn pending_matches(&self, admitted: &[ConfigPath]) -> bool {
        same_pending_paths(&self.pending_paths, admitted)
    }

    /// Proves a snapshot-derived inventory name against the effective source basis,
    /// using retained layers for restart-reverted paths and withholding when unavailable.
    fn inventory_path_allowed(&self, path: &ProtectedPath) -> bool {
        let provenance = &self.provenance;
        if !provenance.inventory_unsafe_path_allowed(path) {
            return false;
        }
        let keys: Vec<String> = path.keys().map(str::to_owned).collect();
        let mut chosen: Option<&RetainedLineage> = None;
        let mut ancestors: Vec<&RetainedLineage> = Vec::new();
        for retained in &self.retained {
            if keys.starts_with(&retained.path) {
                if chosen.map_or(true, |previous| retained.path.len() >= previous.path.len()) {
                    chosen = Some(retained);
                }
            } else if retained.path.starts_with(&keys) {
                ancestors.push(retained);
            }
        }
        if let Some(retained) = chosen {
            return retained.layers.as_deref().is_some_and(|layers| {
                CandidateProvenance::environment_path_allowed_in(layers, &keys)
            });
        }
        if !CandidateProvenance::environment_path_allowed_in(&provenance.layers, &keys) {
            return false;
        }
        for retained in ancestors {
            let Some(layers) = retained.layers.as_deref() else {
                return false;
            };
            if !CandidateProvenance::environment_path_allowed_in(layers, &keys) {
                return false;
            }
        }
        true
    }

    fn basis_layers_for(&self, segments: &[String]) -> Option<&[LayerRecord]> {
        let mut chosen: Option<&RetainedLineage> = None;
        for retained in &self.retained {
            if paths_intersect(&retained.path, segments) {
                if segments.starts_with(&retained.path) {
                    if chosen.map_or(true, |previous| retained.path.len() >= previous.path.len()) {
                        chosen = Some(retained);
                    }
                } else {
                    return None;
                }
            }
        }
        match chosen {
            Some(retained) => retained.layers.as_deref(),
            None => Some(&self.provenance.layers),
        }
    }

    /// Selection-scoped retained basis: unselected pending descendants do not participate.
    fn basis_layers_for_selection(
        &self,
        segments: &[String],
        selection: &MemberSelection,
    ) -> Option<&[LayerRecord]> {
        let mut chosen: Option<&RetainedLineage> = None;
        for retained in &self.retained {
            if segments.starts_with(&retained.path) {
                if chosen.map_or(true, |previous| retained.path.len() >= previous.path.len()) {
                    chosen = Some(retained);
                }
            } else if retained.path.starts_with(segments) {
                let relative = &retained.path[segments.len()..];
                if selection_intersects_descendant(selection, relative) {
                    return None;
                }
            }
        }
        match chosen {
            Some(retained) => retained.layers.as_deref(),
            None => Some(&self.provenance.layers),
        }
    }
}

pub(super) struct SnapshotParticipation {
    snapshot: Arc<ConfigSnapshot>,
    hint: OverrideHint,
}

impl SnapshotParticipation {
    pub(super) fn from_provenance(
        snapshot: Arc<ConfigSnapshot>,
        provenance: &CandidateProvenance,
    ) -> Self {
        let hint = match provenance.override_present() {
            Some(true) => OverrideHint::Present,
            Some(false) => OverrideHint::None,
            None => OverrideHint::Unknown,
        };
        Self { snapshot, hint }
    }

    fn hint_for(&self, selected: &Arc<ConfigSnapshot>) -> OverrideHint {
        if Arc::ptr_eq(&self.snapshot, selected) {
            self.hint
        } else {
            OverrideHint::Unknown
        }
    }
}


impl LoaderCore {
    /// Captures one immutable accepted proof for all views in an inspection (`CQC-API-02`).
    pub(super) fn capture_proof(&self, selected: &Arc<ConfigSnapshot>) -> Option<AcceptedProof> {
        let state = super::lock(&self.state);
        if !state.scope.as_ref()?.config_store().is_startup_frozen() {
            return None;
        }
        let proof = state.proof.as_ref()?;
        if !Arc::ptr_eq(&proof.snapshot, selected) || !proof.provenance.complete {
            return None;
        }
        Some(AcceptedProof {
            proof: proof.clone(),
        })
    }

    #[cfg(test)]
    pub(super) fn evidence_for(
        &self,
        selected: &Arc<ConfigSnapshot>,
        metadata: &PresentationMetadata,
        pending_paths: &[ConfigPath],
    ) -> Option<Vec<FieldSourceEvidence>> {
        self.capture_proof(selected)?
            .evidence_for(selected, metadata, pending_paths)
    }

    #[cfg(test)]
    pub(super) fn pending_auxiliary(
        &self,
        selected: &Arc<ConfigSnapshot>,
        metadata: &PresentationMetadata,
        pending_paths: &[ConfigPath],
    ) -> Option<AuxiliaryInput> {
        self.capture_proof(selected)?
            .pending_auxiliary(selected, metadata, pending_paths)
    }

    #[cfg(test)]
    pub(super) fn origin_auxiliary(
        &self,
        selected: &Arc<ConfigSnapshot>,
        metadata: &PresentationMetadata,
    ) -> Option<AuxiliaryInput> {
        self.capture_proof(selected)?
            .origin_auxiliary(selected, metadata)
    }
}

impl AcceptedProof {
    fn matches(&self, selected: &Arc<ConfigSnapshot>) -> bool {
        Arc::ptr_eq(&self.proof.snapshot, selected)
    }

    /// Exact accepted-final-pending membership check against Core's sampled pending set.
    pub(super) fn pending_matches_sampled(&self, pending_paths: &[ConfigPath]) -> bool {
        self.proof.pending_matches(pending_paths)
    }

    pub(super) fn inventory_path_allowed(&self, path: &ProtectedPath) -> bool {
        self.proof.inventory_path_allowed(path)
    }

    /// Returns complete closure source evidence for the effective view. Pending differences
    /// are auxiliary evidence and never withhold this view.
    pub(super) fn evidence_for(
        &self,
        selected: &Arc<ConfigSnapshot>,
        metadata: &PresentationMetadata,
        _pending_paths: &[ConfigPath],
    ) -> Option<Vec<FieldSourceEvidence>> {
        if !self.matches(selected) {
            return None;
        }
        let proof = &self.proof;
        let mut evidence = Vec::with_capacity(metadata.field_closure().len());
        let mut has_target = false;
        for field in metadata.field_closure() {
            let source = field_source_for(&proof.provenance, metadata, field.path())?;
            if same_field_segments(field.path(), &metadata.key().path()) {
                has_target = true;
            }
            evidence.push(FieldSourceEvidence { path: *field.path(), source });
        }
        if !has_target {
            field_source_for(&proof.provenance, metadata, &metadata.key().path())?;
        }
        Some(evidence)
    }

    /// Builds the independently attested pending auxiliary view for one selected key.
    ///
    /// `Some(AuxiliaryInput::Absent)` is returned only when the exact accepted proof matches
    /// Core's admitted pending set and no admitted restart difference applies to the key.
    /// `None` means unknown, stale, mismatched or unsafe; never substitutes active provenance.
    pub(super) fn pending_auxiliary(
        &self,
        selected: &Arc<ConfigSnapshot>,
        metadata: &PresentationMetadata,
        pending_paths: &[ConfigPath],
    ) -> Option<AuxiliaryInput> {
        if !self.matches(selected) {
            return None;
        }
        let proof = &self.proof;
        if !proof.pending_matches(pending_paths) {
            return None;
        }
        let pending_applies = metadata.restart_paths().iter().any(|field| {
            let path = field_segments(field);
            pending_paths
                .iter()
                .any(|pending| paths_intersect(&path, pending.segments()))
        });
        if !pending_applies {
            return Some(AuxiliaryInput::Absent);
        }
        let desired = proof.desired.as_ref()?;
        if !same_pending_paths(&desired.pending_paths, pending_paths) {
            return None;
        }
        field_source_for(&desired.provenance, metadata, &metadata.key().path())?;
        let mut field_sources = Vec::with_capacity(metadata.field_closure().len());
        for field in metadata.field_closure() {
            let source = field_source_for(&desired.provenance, metadata, field.path())?;
            field_sources.push(FieldSourceEvidence { path: *field.path(), source });
        }
        let mut document = (*desired.document).clone();
        lineage::sanitize_tainted_document(&mut document, &desired.provenance.tainted);
        let snapshot = ConfigStore::new(document).current();
        Some(member_auxiliary_input(
            snapshot,
            metadata,
            PresentationProjection::Pending,
            field_sources,
        ))
    }

    /// Builds the next-lower supplying layer auxiliary view for one selected key.
    ///
    /// `Some(AuxiliaryInput::Absent)` means no lower layer supplies a value (implicit built-in
    /// defaults are omitted). `None` means unknown, stale, ambiguous or unsafe; an unsafe next
    /// lower supplier is never skipped in favor of a still lower value.
    pub(super) fn origin_auxiliary(
        &self,
        selected: &Arc<ConfigSnapshot>,
        metadata: &PresentationMetadata,
    ) -> Option<AuxiliaryInput> {
        if !self.matches(selected) {
            return None;
        }
        let proof = &self.proof;
        let key_path = field_segments(&metadata.key().path());
        let key_source = field_source_for(&proof.provenance, metadata, &metadata.key().path())?;
        for field in metadata.field_closure() {
            field_source_for(&proof.provenance, metadata, field.path())?;
        }
        for retained in &proof.retained {
            if key_path.starts_with(&retained.path) {
                continue;
            }
            if field_closure_intersects_retained(metadata, &retained.path) {
                return None;
            }
        }
        let winner = match highest_layer(key_source) {
            Ok(Some(layer)) => layer,
            Ok(None) => return Some(AuxiliaryInput::Absent),
            Err(()) => return None,
        };
        let layers = match metadata.member_selection() {
            Some(selection) => proof.basis_layers_for_selection(&key_path, selection)?,
            None => proof.basis_layers_for(&key_path)?,
        };
        let mut replay = lineage::replay_lower(layers, winner);
        let lower_tainted = lineage::collect_taint(&replay.document);
        if let Some(selection) = metadata.member_selection() {
            let lower_proof = replay.selected_proof(&key_path, selection, &lower_tainted)?;
            if !lower_proof.present {
                return Some(AuxiliaryInput::Absent);
            }
            for field in metadata.field_closure() {
                if same_field_segments(field.path(), &metadata.key().path()) {
                    continue;
                }
                let path = field_segments(field.path());
                if lower_tainted
                    .iter()
                    .any(|tainted| paths_intersect(tainted, &path))
                {
                    return None;
                }
            }
            let mut field_sources = Vec::with_capacity(metadata.field_closure().len());
            for field in metadata.field_closure() {
                let source = if same_field_segments(field.path(), &metadata.key().path()) {
                    lower_proof.flags
                } else {
                    replay.field_source(field)?.source
                };
                field_sources.push(FieldSourceEvidence { path: *field.path(), source });
            }
            lineage::sanitize_lower_document(&mut replay.document, &lower_tainted);
            let snapshot = ConfigStore::new(replay.document).current();
            return Some(member_auxiliary_input(
                snapshot,
                metadata,
                PresentationProjection::Origin,
                field_sources,
            ));
        }
        if lineage::value_at_path(&replay.document, &key_path).is_none() {
            return Some(AuxiliaryInput::Absent);
        }
        if lower_tainted
            .iter()
            .any(|tainted| paths_intersect(tainted, &key_path))
        {
            return None;
        }
        for field in metadata.field_closure() {
            let path = field_segments(field.path());
            if lower_tainted
                .iter()
                .any(|tainted| paths_intersect(tainted, &path))
            {
                return None;
            }
        }
        let field_sources = replay.field_sources(metadata.field_closure())?;
        lineage::sanitize_lower_document(&mut replay.document, &lower_tainted);
        let snapshot = ConfigStore::new(replay.document).current();
        Some(AuxiliaryInput::from_field_sources(snapshot, field_sources))
    }
}

impl LoaderCore {
    /// Refreshes accepted source evidence after a save promoted overlay values into the file.
    ///
    /// Only actual equivalence to the selected active snapshot is accepted. Existing effective
    /// sources/lineage/taint are retained strictly for the accepted pre-reversion paths stored in
    /// the proof; the final pending set is used only for desired reporting. Any unproven path is
    /// withheld fail-closed.
    pub(super) fn update_proof_after_save(
        &self,
        selected: &Arc<ConfigSnapshot>,
        final_document: &ConfigDocument,
        mut provenance: CandidateProvenance,
    ) {
        let mut state = super::lock(&self.state);
        let Some(scope) = state.scope.clone() else {
            return;
        };
        if !scope.config_store().is_startup_frozen() {
            return;
        }
        let known_identity = state
            .participation
            .as_ref()
            .is_some_and(|participation| Arc::ptr_eq(&participation.snapshot, selected))
            || state
                .proof
                .as_ref()
                .is_some_and(|proof| Arc::ptr_eq(&proof.snapshot, selected));
        if !known_identity {
            return;
        }
        state.participation = Some(SnapshotParticipation::from_provenance(
            Arc::clone(selected),
            &provenance,
        ));
        let admitted_pending = scope.config_store().pending_restart_paths();
        let old_proof = {
            let Some(old_proof) = state.proof.take() else {
                return;
            };
            if !Arc::ptr_eq(&old_proof.snapshot, selected) {
                state.proof = Some(old_proof);
                return;
            }
            if !old_proof.provenance.complete || !provenance.complete {
                return;
            }
            old_proof
        };
        let desired_pending_matches =
            old_proof.desired.is_some() && old_proof.pending_matches(&admitted_pending);
        let reverted_paths = old_proof.reverted_paths.clone();
        let mut mismatches = BTreeSet::new();
        let mut path = Vec::new();
        collect_document_mismatches(
            final_document,
            selected.document(),
            &mut path,
            &reverted_paths,
            &mut mismatches,
        );
        let desired_provenance = if desired_pending_matches {
            Some(provenance.clone())
        } else {
            None
        };
        let mismatch_paths: Vec<Vec<String>> = mismatches.into_iter().collect();
        for mismatch in &mismatch_paths {
            provenance.withheld.insert(mismatch.clone());
        }
        let mut retained = Vec::new();
        for path in &reverted_paths {
            let segments = path.segments();
            let layers = old_proof
                .basis_layers_for(segments)
                .map(|layers| layers.to_vec());
            retained.push(RetainedLineage {
                path: segments.to_vec(),
                layers,
            });
        }
        if !reverted_paths.is_empty() {
            provenance.retain_pending_sources(&old_proof.provenance, &reverted_paths);
            for mismatch in &mismatch_paths {
                provenance.withheld.insert(mismatch.clone());
            }
        }
        let mut desired = None;
        if desired_pending_matches {
            if let Some(old_desired) = old_proof.desired.as_ref() {
                if final_document == old_desired.raw_document.as_ref() {
                    if let Some(desired_provenance) = desired_provenance {
                        desired = Some(DesiredProof {
                            document: Arc::clone(&old_desired.document),
                            raw_document: Arc::new(final_document.clone()),
                            provenance: desired_provenance,
                            pending_paths: admitted_pending,
                        });
                    }
                }
            }
        }
        state.proof = Some(SnapshotProof {
            snapshot: Arc::clone(selected),
            provenance,
            desired,
            pending_paths: old_proof.pending_paths,
            reverted_paths,
            retained,
        });
    }
    /// Returns only the exact selected snapshot's accepted source-participation hint (`CQC-API-03`).
    pub(super) fn override_hint(&self, selected: &Arc<ConfigSnapshot>) -> OverrideHint {
        let state = super::lock(&self.state);
        let Some(scope) = state.scope.as_ref() else {
            return OverrideHint::Unknown;
        };
        if !scope.config_store().is_startup_frozen() {
            return OverrideHint::Unknown;
        }
        state
            .participation
            .as_ref()
            .map_or(OverrideHint::Unknown, |participation| {
                participation.hint_for(selected)
            })
    }

    /// Associates source evidence only with the private authority's exact successful receipt.
    #[cfg(test)]
    pub(super) async fn propose_attested(
        &self,
        scope: &Scope,
        candidate: ConfigDocument,
        provenance: CandidateProvenance,
    ) -> CoreResult<rcode_core::ConfigReloadOutcome> {
        self.propose_attested_with_reverted_paths(scope, candidate, provenance)
            .await
            .map(|(outcome, _)| outcome)
    }

    /// Associates source evidence with the authority receipt and forwards its exact pre-reversion
    /// comparator-difference paths to command-cache/runtime callers.
    #[cfg(test)]
    pub(super) async fn propose_attested_with_reverted_paths(
        &self,
        scope: &Scope,
        candidate: ConfigDocument,
        provenance: CandidateProvenance,
    ) -> CoreResult<(rcode_core::ConfigReloadOutcome, Vec<ConfigPath>)> {
        let raw_candidate = candidate.clone();
        self.propose_attested_with_raw_and_resolved(scope, raw_candidate, candidate, provenance)
            .await
    }

    /// Associates a resolved candidate with its pre-command-resolution raw document so save
    /// refresh can prove pending equivalence without re-executing commands.
    pub(super) async fn propose_attested_with_raw_and_resolved(
        &self,
        scope: &Scope,
        raw_candidate: ConfigDocument,
        candidate: ConfigDocument,
        mut provenance: CandidateProvenance,
    ) -> CoreResult<(rcode_core::ConfigReloadOutcome, Vec<ConfigPath>)> {
        let authority = self.source_authority()?;
        let store = scope.config_store();
        let active_snapshot = store.current();
        let desired_document = Arc::new(candidate.clone());
        let desired_raw_document = Arc::new(raw_candidate);
        let result = authority
            .propose_reload_with_snapshot(scope, candidate)
            .await;
        if let Ok((outcome, snapshot, reverted_paths)) = &result {
            let participation =
                SnapshotParticipation::from_provenance(Arc::clone(snapshot), &provenance);
            let desired = if outcome.pending_paths.is_empty() {
                None
            } else {
                Some(DesiredProof {
                    document: Arc::clone(&desired_document),
                    raw_document: Arc::clone(&desired_raw_document),
                    provenance: provenance.clone(),
                    pending_paths: outcome.pending_paths.clone(),
                })
            };
            let mut retained = Vec::new();
            let mut state = super::lock(&self.state);
            if !reverted_paths.is_empty() {
                let prior_matches = state.proof.as_ref().is_some_and(|proof| {
                    Arc::ptr_eq(&proof.snapshot, &active_snapshot) && proof.provenance.complete
                });
                if prior_matches {
                    let prior = state.proof.as_ref().expect("checked accepted proof");
                    for path in reverted_paths {
                        let segments = path.segments();
                        let layers = prior
                            .basis_layers_for(segments)
                            .map(|layers| layers.to_vec());
                        retained.push(RetainedLineage {
                            path: segments.to_vec(),
                            layers,
                        });
                    }
                    let active_provenance = &prior.provenance;
                    provenance.retain_pending_sources(active_provenance, reverted_paths);
                } else {
                    provenance.discard_pending_paths(reverted_paths);
                    provenance.withhold_pending_paths(reverted_paths);
                }
            }
            state.participation = Some(participation);
            state.proof = Some(SnapshotProof {
                snapshot: Arc::clone(snapshot),
                provenance,
                desired,
                pending_paths: outcome.pending_paths.clone(),
                reverted_paths: reverted_paths.clone(),
                retained,
            });
            state.virtual_files.advance_epoch();
        }
        result.map(|(outcome, _, reverted_paths)| (outcome, reverted_paths))
    }
}

fn path_is_within_pending(path: &[String], pending: &[ConfigPath]) -> bool {
    pending
        .iter()
        .any(|pending_path| path.starts_with(pending_path.segments()))
}

fn collect_document_mismatches(
    candidate: &ConfigDocument,
    selected: &ConfigDocument,
    path: &mut Vec<String>,
    skip_pending: &[ConfigPath],
    mismatches: &mut BTreeSet<Vec<String>>,
) {
    let keys: BTreeSet<String> = candidate
        .keys()
        .chain(selected.keys())
        .cloned()
        .collect();
    for key in keys {
        path.push(key.clone());
        match (candidate.get(&key), selected.get(&key)) {
            (Some(candidate_value), Some(selected_value)) => collect_value_mismatches(
                candidate_value,
                selected_value,
                path,
                skip_pending,
                mismatches,
            ),
            (None, None) => {}
            _ => {
                if !path_is_within_pending(path, skip_pending) {
                    mismatches.insert(path.clone());
                }
            }
        }
        path.pop();
    }
}

fn collect_value_mismatches(
    candidate: &Value,
    selected: &Value,
    path: &mut Vec<String>,
    skip_pending: &[ConfigPath],
    mismatches: &mut BTreeSet<Vec<String>>,
) {
    if path_is_within_pending(path, skip_pending) {
        return;
    }
    if candidate == selected {
        return;
    }
    match (candidate, selected) {
        (Value::Object(candidate), Value::Object(selected)) => {
            let keys: BTreeSet<String> = candidate
                .keys()
                .chain(selected.keys())
                .cloned()
                .collect();
            for key in keys {
                path.push(key.clone());
                match (candidate.get(&key), selected.get(&key)) {
                    (Some(candidate_value), Some(selected_value)) => collect_value_mismatches(
                        candidate_value,
                        selected_value,
                        path,
                        skip_pending,
                        mismatches,
                    ),
                    (None, None) => {}
                    _ => {
                        if !path_is_within_pending(path, skip_pending) {
                            mismatches.insert(path.clone());
                        }
                    }
                }
                path.pop();
            }
        }
        _ => {
            mismatches.insert(path.clone());
        }
    }
}

fn field_segments(field: &FieldPath) -> Vec<String> {
    field
        .segments()
        .iter()
        .map(|segment| (*segment).to_string())
        .collect()
}

fn same_field_segments(left: &FieldPath, right: &FieldPath) -> bool {
    left.segments() == right.segments()
}

fn field_source_for(
    provenance: &CandidateProvenance,
    metadata: &PresentationMetadata,
    path: &FieldPath,
) -> Option<SourceFlags> {
    let segments = field_segments(path);
    if same_field_segments(path, &metadata.key().path()) {
        if let Some(selection) = metadata.member_selection() {
            return provenance
                .selected_source_for_segments(&segments, selection)
                .map(|proof| proof.flags);
        }
    }
    provenance.source_for_segments(&segments)
}

fn member_auxiliary_input(
    snapshot: Arc<ConfigSnapshot>,
    metadata: &PresentationMetadata,
    projection: PresentationProjection,
    field_sources: Vec<FieldSourceEvidence>,
) -> AuxiliaryInput {
    if metadata.member_selection().is_some() {
        AuxiliaryInput::from_member_sources(
            snapshot,
            metadata,
            PresentationView::Effective,
            projection,
            field_sources,
        )
    } else {
        AuxiliaryInput::from_field_sources(snapshot, field_sources)
    }
}

fn field_closure_intersects_retained(
    metadata: &PresentationMetadata,
    retained_path: &[String],
) -> bool {
    let key = metadata.key().path();
    for field in metadata.field_closure() {
        let path = field_segments(field.path());
        if same_field_segments(field.path(), &key) {
            if let Some(selection) = metadata.member_selection() {
                if retained_path.starts_with(&path) {
                    let relative = &retained_path[path.len()..];
                    if selection_intersects_descendant(selection, relative) {
                        return true;
                    }
                } else if paths_intersect(&path, retained_path) {
                    return true;
                }
                continue;
            }
        }
        if paths_intersect(&path, retained_path) {
            return true;
        }
    }
    false
}

fn same_pending_paths(left: &[ConfigPath], right: &[ConfigPath]) -> bool {
    left.len() == right.len()
        && left.iter().all(|accepted| {
            right
                .iter()
                .any(|observed| accepted.segments() == observed.segments())
        })
        && right.iter().all(|observed| {
            left.iter()
                .any(|accepted| accepted.segments() == observed.segments())
        })
}

fn parse_conflict_path(rendered: &str) -> Option<Vec<String>> {
    let keys = toml_edit::Key::parse(rendered).ok()?;
    let segments: Vec<String> = keys.iter().map(|key| key.get().to_string()).collect();
    (!segments.is_empty()).then_some(segments)
}

fn highest_layer(flags: SourceFlags) -> Result<Option<SourceLayer>, ()> {
    if flags.temporary_overlay {
        Ok(Some(SourceLayer::TemporaryOverlay))
    } else if flags.project_local_temporary_overlay {
        Ok(Some(SourceLayer::ProjectLocalTemporaryOverlay))
    } else if flags.project_local_extension {
        Ok(Some(SourceLayer::ProjectLocalExtension))
    } else if flags.project_local_file {
        Ok(Some(SourceLayer::ProjectLocalFile))
    } else if flags.project_shared_temporary_overlay {
        Ok(Some(SourceLayer::ProjectSharedTemporaryOverlay))
    } else if flags.project_shared_extension {
        Ok(Some(SourceLayer::ProjectSharedExtension))
    } else if flags.project_shared_file {
        Ok(Some(SourceLayer::ProjectSharedFile))
    } else if flags.extension_override {
        Ok(Some(SourceLayer::ExtensionOverride))
    } else if flags.environment_override {
        Ok(Some(SourceLayer::Environment))
    } else if flags.preset_override {
        Ok(Some(SourceLayer::PresetOverride))
    } else if flags.file {
        Ok(Some(SourceLayer::File))
    } else if flags.preset_default {
        Ok(Some(SourceLayer::PresetDefault))
    } else {
        Ok(None)
    }
}

fn merge_object(
    target: &mut BTreeMap<String, SourceNode>,
    overlay: &Map<String, Value>,
    layer: SourceLayer,
) {
    for (key, value) in overlay {
        match target.get_mut(key) {
            Some(existing) => {
                let both_objects = matches!(&existing.kind, SourceKind::Object(_))
                    && value.is_object();
                if both_objects {
                    let SourceKind::Object(target) = &mut existing.kind else {
                        unreachable!();
                    };
                    merge_object(target, value.as_object().expect("checked object value"), layer);
                } else {
                    *existing = SourceNode::from_value_replacing(value, layer);
                }
            }
            None => {
                target.insert(key.clone(), SourceNode::from_value(value, layer));
            }
        }
    }
}

fn environment_assignments(variables: &[(String, String)], prefix: &str) -> Vec<Vec<String>> {
    if prefix.is_empty() {
        return Vec::new();
    }
    let mut assignments = Vec::new();
    for (name, _) in variables {
        let Some(remainder) = name.strip_prefix(prefix) else {
            continue;
        };
        if remainder.is_empty() {
            continue;
        }
        let segments: Vec<&str> = remainder.split("__").collect();
        if segments.len() < 2 || segments.iter().any(|segment| segment.is_empty()) {
            continue;
        }
        assignments.push(segments.iter().map(|segment| segment.to_ascii_lowercase()).collect());
    }
    assignments
}

fn lookup<'a>(root: &'a BTreeMap<String, SourceNode>, path: &[String]) -> Lookup<'a> {
    let Some((first, rest)) = path.split_first() else {
        return Lookup::Blocked;
    };
    let Some(mut node) = root.get(first) else {
        return Lookup::Missing;
    };
    for segment in rest {
        let SourceKind::Object(children) = &node.kind else {
            return Lookup::Blocked;
        };
        let Some(child) = children.get(segment) else {
            return Lookup::Missing;
        };
        node = child;
    }
    Lookup::Found(node)
}

enum Lookup<'a> {
    Found(&'a SourceNode),
    Missing,
    Blocked,
}

fn value_at_path<'a>(document: &'a ConfigDocument, path: &[String]) -> Option<&'a Value> {
    let (first, rest) = path.split_first()?;
    let mut value = document.get(first)?;
    for segment in rest {
        value = value.as_object()?.get(segment)?;
    }
    Some(value)
}

fn document_has_path(document: &ConfigDocument, path: &[String]) -> bool {
    let Some((first, rest)) = path.split_first() else {
        return true;
    };
    let Some(mut value) = document.get(first) else {
        return false;
    };
    for segment in rest {
        let Some(object) = value.as_object() else {
            return false;
        };
        let Some(next) = object.get(segment) else {
            return false;
        };
        value = next;
    }
    true
}

fn protected_path_starts_with(path: &ProtectedPath, unsafe_path: &[String]) -> bool {
    let mut segments = path.segments().iter();
    for unsafe_segment in unsafe_path {
        let Some(segment) = segments.next() else {
            return false;
        };
        match segment {
            ProtectedPathSegment::Key(key) if key == unsafe_segment => {}
            ProtectedPathSegment::Array if unsafe_segment.parse::<usize>().is_ok() => {}
            _ => return false,
        }
    }
    true
}

fn set_path(root: &mut BTreeMap<String, SourceNode>, path: &[String], value: SourceNode) {
    let Some((first, rest)) = path.split_first() else {
        return;
    };
    if rest.is_empty() {
        root.insert(first.clone(), value);
        return;
    }
    let node = root.entry(first.clone()).or_insert_with(SourceNode::empty_object);
    if !matches!(&node.kind, SourceKind::Object(_)) {
        *node = SourceNode::empty_object();
    }
    let SourceKind::Object(children) = &mut node.kind else {
        unreachable!();
    };
    set_path(children, rest, value);
}

fn remove_path(root: &mut BTreeMap<String, SourceNode>, path: &[&str]) {
    let Some((first, rest)) = path.split_first() else {
        return;
    };
    if rest.is_empty() {
        root.remove(*first);
        return;
    }
    let Some(SourceNode { kind: SourceKind::Object(children), .. }) = root.get_mut(*first) else {
        return;
    };
    remove_path(children, rest);
}

fn mark_command_values(
    value: &Value,
    path: &mut Vec<String>,
    tainted: &mut BTreeSet<Vec<String>>,
) {
    if path.len() == 2
        && path[0].as_str() == NAMESPACE
        && matches!(path[1].as_str(), "path" | "env_prefix")
    {
        return;
    }
    match value {
        Value::Object(object) => {
            for (key, value) in object {
                path.push(key.clone());
                mark_command_values(value, path, tainted);
                path.pop();
            }
        }
        Value::Array(array) => {
            for (index, value) in array.iter().enumerate() {
                path.push(index.to_string());
                mark_command_values(value, path, tainted);
                path.pop();
            }
        }
        Value::String(value) if value.starts_with('!') => {
            tainted.insert(path.clone());
        }
        _ => {}
    }
}

fn paths_intersect(left: &[String], right: &[String]) -> bool {
    left.starts_with(right) || right.starts_with(left)
}

fn combine_flags(target: &mut SourceFlags, source: SourceFlags) {
    *target = target.union(source);
}

fn has_any_flag(flags: SourceFlags) -> bool {
    flags.built_in_default
        || flags.preset_default
        || flags.file
        || flags.preset_override
        || flags.environment_override
        || flags.extension_override
        || flags.temporary_overlay
        || flags.project_shared_file
        || flags.project_shared_extension
        || flags.project_local_file
        || flags.project_local_extension
        || flags.project_shared_temporary_overlay
        || flags.project_local_temporary_overlay
}

fn apply_environment_source_tree(
    root: &mut BTreeMap<String, SourceNode>,
    document: &ConfigDocument,
    assignments: &[Vec<String>],
) {
    for path in assignments {
        for length in 1..path.len() {
            let ancestor = &path[..length];
            let blocked = match lookup(root, ancestor) {
                Lookup::Blocked => true,
                Lookup::Found(node) => !matches!(&node.kind, SourceKind::Object(_)),
                Lookup::Missing => false,
            };
            if blocked {
                if let Some(value) = value_at_path(document, ancestor) {
                    set_path(
                        root,
                        ancestor,
                        SourceNode::from_value_replacing(value, SourceLayer::Environment),
                    );
                }
                break;
            }
        }
        if let Some(value) = value_at_path(document, path) {
            set_path(
                root,
                path,
                SourceNode::from_value_replacing(value, SourceLayer::Environment),
            );
        }
    }
}

#[derive(Clone, Debug)]
pub(super) struct MemberProof {
    pub(super) flags: SourceFlags,
    pub(super) present: bool,
}

#[derive(Clone, Debug)]
struct DynamicSelectionScope {
    path: Vec<String>,
    present_keys: BTreeSet<String>,
}

struct SelectedNodeProof {
    flags: SourceFlags,
    members: BTreeSet<Vec<String>>,
    terminals: BTreeSet<Vec<String>>,
    dynamic_scopes: Vec<DynamicSelectionScope>,
}

fn locate_selected_root<'a>(
    root: &'a BTreeMap<String, SourceNode>,
    path: &[String],
) -> Result<(Option<&'a SourceNode>, SourceFlags), ()> {
    if path.is_empty() {
        return Err(());
    }
    let mut ancestors = SourceFlags::default();
    let mut current = root;
    for (index, segment) in path.iter().enumerate() {
        let Some(node) = current.get(segment) else {
            return Ok((None, ancestors));
        };
        if index + 1 == path.len() {
            return Ok((Some(node), ancestors));
        }
        combine_flags(&mut ancestors, node.flags);
        combine_flags(&mut ancestors, node.structural);
        match &node.kind {
            SourceKind::Object(children) => current = children,
            _ => return Err(()),
        }
    }
    Err(())
}

fn traverse_selected(
    node: &SourceNode,
    selection: &MemberSelection,
    path: &mut Vec<String>,
    proof: &mut SelectedNodeProof,
) -> Result<bool, ()> {
    if selection.is_hidden() {
        return Ok(false);
    }
    combine_flags(&mut proof.flags, node.flags);
    combine_flags(&mut proof.flags, node.structural);
    if node.null {
        proof.members.insert(path.clone());
        proof.terminals.insert(path.clone());
        return Ok(true);
    }
    match (selection, &node.kind) {
        (MemberSelection::Hidden, _) => Ok(false),
        (MemberSelection::Scalar, SourceKind::Scalar) => {
            proof.members.insert(path.clone());
            proof.terminals.insert(path.clone());
            Ok(true)
        }
        (MemberSelection::Scalar, _) => Err(()),
        (MemberSelection::Fields(entries), SourceKind::Object(children)) => {
            let mut present = false;
            for (name, child_selection) in *entries {
                if child_selection.is_hidden() {
                    continue;
                }
                path.push((*name).to_string());
                proof.members.insert(path.clone());
                if let Some(child) = children.get(*name) {
                    traverse_selected(child, child_selection, path, proof)?;
                    present = true;
                } else {
                    collect_static_selection_paths(
                        child_selection,
                        path,
                        &mut proof.members,
                        &mut proof.terminals,
                        &mut proof.dynamic_scopes,
                    );
                }
                path.pop();
            }
            Ok(present)
        }
        (MemberSelection::Fields(_), _) => Err(()),
        (MemberSelection::Map(inner), SourceKind::Object(children)) => {
            let mut present_keys = BTreeSet::new();
            for (key, child) in children {
                present_keys.insert(key.clone());
                path.push(key.clone());
                proof.members.insert(path.clone());
                traverse_selected(child, inner, path, proof)?;
                path.pop();
            }
            proof.dynamic_scopes.push(DynamicSelectionScope {
                path: path.clone(),
                present_keys,
            });
            Ok(true)
        }
        (MemberSelection::Map(_), _) => Err(()),
        (MemberSelection::Array(inner), SourceKind::Array(items)) => {
            let mut present_keys = BTreeSet::new();
            for (index, item) in items.iter().enumerate() {
                let key = index.to_string();
                present_keys.insert(key.clone());
                path.push(key);
                proof.members.insert(path.clone());
                traverse_selected(item, inner, path, proof)?;
                path.pop();
            }
            proof.dynamic_scopes.push(DynamicSelectionScope {
                path: path.clone(),
                present_keys,
            });
            Ok(true)
        }
        (MemberSelection::Array(_), _) => Err(()),
    }
}

fn collect_static_selection_paths(
    selection: &MemberSelection,
    path: &mut Vec<String>,
    members: &mut BTreeSet<Vec<String>>,
    terminals: &mut BTreeSet<Vec<String>>,
    dynamic: &mut Vec<DynamicSelectionScope>,
) {
    match selection {
        MemberSelection::Hidden => {}
        MemberSelection::Scalar => {
            members.insert(path.clone());
            terminals.insert(path.clone());
        }
        MemberSelection::Fields(entries) => {
            for (name, child_selection) in *entries {
                if child_selection.is_hidden() {
                    continue;
                }
                path.push((*name).to_string());
                members.insert(path.clone());
                collect_static_selection_paths(child_selection, path, members, terminals, dynamic);
                path.pop();
            }
        }
        MemberSelection::Map(inner) | MemberSelection::Array(inner) => {
            if inner.is_hidden() {
                return;
            }
            dynamic.push(DynamicSelectionScope {
                path: path.clone(),
                present_keys: BTreeSet::new(),
            });
        }
    }
}

fn selection_paths_unsafe(
    field_path: &[String],
    members: &BTreeSet<Vec<String>>,
    terminals: &BTreeSet<Vec<String>>,
    dynamic_scopes: &[DynamicSelectionScope],
    unsafe_sets: &[&BTreeSet<Vec<String>>],
) -> bool {
    for set in unsafe_sets {
        for unsafe_path in set.iter() {
            if field_path.starts_with(unsafe_path) {
                return true;
            }
            if members.iter().any(|member| member.starts_with(unsafe_path)) {
                return true;
            }
            if terminals.iter().any(|terminal| unsafe_path.starts_with(terminal)) {
                return true;
            }
            for scope in dynamic_scopes {
                if unsafe_path.starts_with(&scope.path) {
                    if unsafe_path.len() == scope.path.len() {
                        return true;
                    }
                    let next = &unsafe_path[scope.path.len()];
                    if !scope.present_keys.contains(next) {
                        return true;
                    }
                }
            }
        }
    }
    false
}

fn prove_selection(
    root: &BTreeMap<String, SourceNode>,
    field_path: &[String],
    selection: &MemberSelection,
    unsafe_sets: &[&BTreeSet<Vec<String>>],
) -> Option<MemberProof> {
    if selection.is_hidden() {
        return Some(MemberProof {
            flags: SourceLayer::BuiltInDefault.flags(),
            present: false,
        });
    }
    let (node, ancestor_flags) = locate_selected_root(root, field_path).ok()?;
    let Some(node) = node else {
        let mut members = BTreeSet::new();
        let mut terminals = BTreeSet::new();
        let mut dynamic_scopes = Vec::new();
        collect_static_selection_paths(
            selection,
            &mut field_path.to_vec(),
            &mut members,
            &mut terminals,
            &mut dynamic_scopes,
        );
        if selection_paths_unsafe(
            field_path,
            &members,
            &terminals,
            &dynamic_scopes,
            unsafe_sets,
        ) {
            return None;
        }
        let flags = if has_any_flag(ancestor_flags) {
            ancestor_flags
        } else {
            SourceLayer::BuiltInDefault.flags()
        };
        return Some(MemberProof { flags, present: false });
    };
    let mut proof = SelectedNodeProof {
        flags: ancestor_flags,
        members: BTreeSet::new(),
        terminals: BTreeSet::new(),
        dynamic_scopes: Vec::new(),
    };
    let mut path = field_path.to_vec();
    let present = traverse_selected(node, selection, &mut path, &mut proof).ok()?;
    if selection_paths_unsafe(
        field_path,
        &proof.members,
        &proof.terminals,
        &proof.dynamic_scopes,
        unsafe_sets,
    ) {
        return None;
    }
    let flags = if has_any_flag(proof.flags) {
        proof.flags
    } else {
        SourceLayer::BuiltInDefault.flags()
    };
    Some(MemberProof { flags, present })
}

fn selection_intersects_descendant(
    selection: &MemberSelection,
    relative: &[String],
) -> bool {
    match selection {
        MemberSelection::Hidden => false,
        MemberSelection::Scalar => false,
        MemberSelection::Fields(entries) => {
            let Some((first, rest)) = relative.split_first() else {
                return true;
            };
            let child = entries
                .iter()
                .find_map(|(name, child)| (*name == first.as_str()).then_some(child));
            let Some(child_selection) = child else {
                return false;
            };
            if child_selection.is_hidden() {
                return false;
            }
            rest.is_empty() || selection_intersects_descendant(child_selection, rest)
        }
        MemberSelection::Map(inner) | MemberSelection::Array(inner) => {
            let Some((_, rest)) = relative.split_first() else {
                return true;
            };
            if inner.is_hidden() {
                return false;
            }
            rest.is_empty() || selection_intersects_descendant(inner, rest)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AcceptedProof, CandidateProvenance, LoaderCore, Lookup, RetainedLineage,
        SnapshotParticipation, SnapshotProof, SourceLayer, SourceNode, combine_flags, has_any_flag,
    };
    use rcode_config_contract::{
        ApplyTiming, AuxiliaryInput, BindingRegistry, DisclosurePolicy, FactDeclaration, FactKey,
        FieldAbsent, FieldDeclaration, FieldKey, FieldNull, MemberSelection, OwnerDeclaration,
        PartialSection, PersistenceSensitivity, PresentationDeclaration, PresentationKey,
        PresentationMetadata, ProtectedPath, ProtectedPathSegment, RestartDeclaration,
        SectionAbsent, SectionNull, SourceFlags, UnknownFields,
    };
    use rcode_core::{
        ConfigDocument, ConfigPath, ConfigResolutionContext, ConfigSnapshot, ConfigStore,
        CoreResult, Scope,
    };
    use serde_json::{json, Value};
    use std::sync::Arc;

    fn bind_authority(
        core: &LoaderCore,
        authority: rcode_core::ConfigSourceAuthority,
    ) {
        core.bind_source_authority(authority)
            .expect("bind test source authority");
    }

    fn exact_restart(
        _active: &ConfigDocument,
        _desired: &ConfigDocument,
        _path: &ConfigPath,
    ) -> CoreResult<bool> {
        Ok(true)
    }

    fn parent_a_equals_b(
        active: &ConfigDocument,
        desired: &ConfigDocument,
        _path: &ConfigPath,
    ) -> CoreResult<bool> {
        let holds = |document: &ConfigDocument| {
            document
                .get("demo")
                .and_then(Value::as_object)
                .is_some_and(|object| object.get("a") == object.get("b"))
        };
        Ok(holds(active) && holds(desired))
    }

    fn constant_fact(
        _candidate: &rcode_config_contract::Candidate<'_>,
        _inputs: &rcode_config_contract::DeclaredInputs<'_>,
    ) -> CoreResult<u32> {
        Ok(7)
    }

    const SELECTED_SCALAR: MemberSelection = MemberSelection::Scalar;
    const SELECTED_ONLY: MemberSelection =
        MemberSelection::Fields(&[("selected", SELECTED_SCALAR)]);
    const NESTED_SHOWN: MemberSelection = MemberSelection::Array(&SELECTED_SCALAR);
    const NESTED_ENTRY: MemberSelection =
        MemberSelection::Fields(&[("shown", NESTED_SHOWN)]);
    const NESTED_SELECTION: MemberSelection = MemberSelection::Map(&NESTED_ENTRY);
    const PROMPT_CACHE_SELECTION: MemberSelection = MemberSelection::Fields(&[(
        "prompt_cache",
        MemberSelection::Fields(&[("explicit_writes", SELECTED_SCALAR)]),
    )]);

    fn single_field_metadata(
        field_key: &'static str,
        presentation_name: &'static str,
        fact_name: &'static str,
        segments: &'static [&'static str],
        restart: bool,
    ) -> PresentationMetadata {
        let path = rcode_config_contract::FieldPath::new(segments);
        let field_key = FieldKey::new(field_key);
        let fact_key = FactKey::<u32>::new(fact_name);
        let registry = BindingRegistry::new();
        let owner = registry.register_owner(OwnerDeclaration::new(
            "demo",
            "demo",
            "demo.validate",
            SectionAbsent::Reject,
            SectionNull::Reject,
            PartialSection::RequireComplete,
            UnknownFields::Reject,
            vec![FieldDeclaration::new(
                field_key,
                path,
                fact_key.id(),
                None,
                FieldAbsent::Required,
                FieldNull::Reject,
                if restart {
                    ApplyTiming::Restart
                } else {
                    ApplyTiming::Immediate
                },
                restart.then(|| RestartDeclaration {
                    path,
                    comparator_id: "provenance_test.exact",
                    comparator: exact_restart,
                }),
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            )],
        ));
        owner
            .register_fact(FactDeclaration::new(
                fact_key,
                ConfigResolutionContext::new(None),
                [field_key],
                [],
                constant_fact,
            ))
            .expect("register test fact");
        let key = PresentationKey::new(presentation_name, path);
        owner
            .register_presentation(PresentationDeclaration::new(
                key,
                "focused provenance test field",
                [fact_key.id()],
                [field_key],
            ))
            .expect("register test presentation");
        let graph = registry.verify().expect("verify test graph");
        let metadata = graph
            .presentation_metadata_iter()
            .find(|metadata| {
                metadata.key().name() == presentation_name
                    && metadata.key().path().segments() == segments
            })
            .expect("presentation metadata")
            .clone();
        metadata
    }

    fn member_metadata(
        field_key: &'static str,
        presentation_name: &'static str,
        fact_name: &'static str,
        segments: &'static [&'static str],
        selection: MemberSelection,
        restart: bool,
    ) -> PresentationMetadata {
        let path = rcode_config_contract::FieldPath::new(segments);
        let field_key = FieldKey::new(field_key);
        let fact_key = FactKey::<u32>::new(fact_name);
        let registry = BindingRegistry::new();
        let owner = registry.register_owner(OwnerDeclaration::new(
            "demo",
            "demo",
            "demo.validate",
            SectionAbsent::Reject,
            SectionNull::Reject,
            PartialSection::RequireComplete,
            UnknownFields::Reject,
            vec![FieldDeclaration::new(
                field_key,
                path,
                fact_key.id(),
                None,
                FieldAbsent::Required,
                FieldNull::Reject,
                if restart {
                    ApplyTiming::Restart
                } else {
                    ApplyTiming::Immediate
                },
                restart.then(|| RestartDeclaration {
                    path,
                    comparator_id: "provenance_test.exact",
                    comparator: exact_restart,
                }),
                DisclosurePolicy::OwnerSafeProjection,
                PersistenceSensitivity::Ordinary,
            )],
        ));
        owner
            .register_fact(FactDeclaration::new(
                fact_key,
                ConfigResolutionContext::new(None),
                [],
                [],
                constant_fact,
            ))
            .expect("register member test fact");
        let key = PresentationKey::new(presentation_name, path);
        owner
            .register_presentation(
                PresentationDeclaration::new(
                    key,
                    "focused member provenance test field",
                    [],
                    [field_key],
                )
                .with_member_selection(selection),
            )
            .expect("register member test presentation");
        let graph = registry.verify().expect("verify member test graph");
        let metadata = graph
            .presentation_metadata_iter()
            .find(|metadata| {
                metadata.key().name() == presentation_name
                    && metadata.key().path().segments() == segments
            })
            .expect("member presentation metadata")
            .clone();
        metadata
    }

    fn two_field_metadata() -> PresentationMetadata {
        let other_path = rcode_config_contract::FieldPath::new(&["demo", "sub", "other"]);
        let value_path = rcode_config_contract::FieldPath::new(&["demo", "sub", "value"]);
        let other_key = FieldKey::new("other");
        let value_key = FieldKey::new("value");
        let fact_key = FactKey::<u32>::new("demo.sub.masked");
        let registry = BindingRegistry::new();
        let owner = registry.register_owner(OwnerDeclaration::new(
            "demo",
            "demo",
            "demo.validate",
            SectionAbsent::Reject,
            SectionNull::Reject,
            PartialSection::RequireComplete,
            UnknownFields::Reject,
            vec![
                FieldDeclaration::new(
                    other_key,
                    other_path,
                    fact_key.id(),
                    None,
                    FieldAbsent::Required,
                    FieldNull::Reject,
                    ApplyTiming::Immediate,
                    None,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                ),
                FieldDeclaration::new(
                    value_key,
                    value_path,
                    fact_key.id(),
                    None,
                    FieldAbsent::Required,
                    FieldNull::Reject,
                    ApplyTiming::Immediate,
                    None,
                    DisclosurePolicy::OwnerSafeProjection,
                    PersistenceSensitivity::Ordinary,
                ),
            ],
        ));
        owner
            .register_fact(FactDeclaration::new(
                fact_key,
                ConfigResolutionContext::new(None),
                [other_key, value_key],
                [],
                constant_fact,
            ))
            .expect("register masked fact");
        let key = PresentationKey::new("demo.sub.other", other_path);
        owner
            .register_presentation(PresentationDeclaration::new(
                key,
                "masked lower leaf test presentation",
                [fact_key.id()],
                [other_key, value_key],
            ))
            .expect("register masked presentation");
        let graph = registry.verify().expect("verify masked graph");
        let metadata = graph
            .presentation_metadata_iter()
            .find(|metadata| metadata.key().name() == "demo.sub.other")
            .expect("masked presentation metadata")
            .clone();
        metadata
    }

    fn document(value: Value) -> ConfigDocument {
        value.as_object().cloned().expect("test document is an object")
    }

    fn source(
        provenance: &CandidateProvenance,
        path: &[&str],
    ) -> Option<rcode_config_contract::SourceFlags> {
        provenance.source_for_segments(
            &path.iter().map(|part| (*part).to_string()).collect::<Vec<_>>(),
        )
    }

    #[test]
    fn workspace_provenance_flags_stay_distinct_and_union_all_layers() {
        for project_flags in [
            SourceFlags { project_shared_file: true, ..SourceFlags::default() },
            SourceFlags { project_shared_extension: true, ..SourceFlags::default() },
            SourceFlags { project_local_file: true, ..SourceFlags::default() },
            SourceFlags { project_local_extension: true, ..SourceFlags::default() },
        ] {
            assert!(has_any_flag(project_flags));
            assert!(!project_flags.file && !project_flags.extension_override);
            assert_eq!(
                project_flags.effective_origin(),
                rcode_config_contract::EffectiveOrigin::Workspace,
            );
        }

        let mut combined = SourceFlags {
            built_in_default: true,
            project_shared_file: true,
            ..SourceFlags::default()
        };
        combine_flags(
            &mut combined,
            SourceFlags {
                project_shared_extension: true,
                project_local_file: true,
                project_local_extension: true,
                file: true,
                ..SourceFlags::default()
            },
        );
        assert!(combined.built_in_default
            && combined.project_shared_file
            && combined.project_shared_extension
            && combined.project_local_file
            && combined.project_local_extension
            && combined.file);
        assert!(!combined.extension_override);
        assert_eq!(
            combined.effective_origin(),
            rcode_config_contract::EffectiveOrigin::Mixed,
        );
    }

    #[test]
    fn records_actual_layer_precedence_and_missing_defaults() {
        let defaults = document(json!({"demo": {"value": "default", "default_only": true}}));
        let file = document(json!({"demo": {"value": "file", "file_only": true}}));
        let preset = document(json!({"demo": {"value": "preset", "preset_only": true}}));
        let variables = vec![("RCODE__DEMO__VALUE".to_string(), "\"environment\"".to_string())];
        let mut merged = ConfigDocument::new();
        crate::merge::merge_document(&mut merged, defaults.clone());
        crate::merge::merge_document(&mut merged, file.clone());
        crate::merge::merge_document(&mut merged, preset.clone());
        let _ = crate::merge::apply_env_overrides_with_assignments(&mut merged, &variables, "RCODE__");

        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&defaults, SourceLayer::PresetDefault);
        provenance.merge_layer(&file, SourceLayer::File);
        provenance.merge_layer(&preset, SourceLayer::PresetOverride);
        provenance.apply_environment(&variables, "RCODE__", &merged);
        let overlay = document(json!({"demo": {"value": "overlay"}}));
        crate::merge::merge_document(&mut merged, overlay.clone());
        provenance.merge_layer(&overlay, SourceLayer::TemporaryOverlay);
        provenance.matches_document(&merged);

        let value = source(&provenance, &["demo", "value"]).expect("known final source");
        assert!(value.temporary_overlay);
        assert!(!value.environment_override);
        assert!(!value.preset_override);
        assert!(!value.file);
        assert!(!value.preset_default);
        let default_only = source(&provenance, &["demo", "default_only"])
            .expect("lower source remains");
        assert!(default_only.preset_default);
        let file_only = source(&provenance, &["demo", "file_only"]).expect("file source remains");
        assert!(file_only.file);
        let preset_only = source(&provenance, &["demo", "preset_only"])
            .expect("preset source remains");
        assert!(preset_only.preset_override);
        let missing = source(&provenance, &["demo", "missing"]).expect("missing field default");
        assert!(missing.built_in_default);
        assert!(!missing.file && !missing.environment_override);
        assert!(provenance.override_present().unwrap_or(false));
    }

    #[test]
    fn environment_override_replaces_a_scalar_ancestor_in_source_proof() {
        let base = document(json!({"demo": "scalar"}));
        let variables = vec![(
            "RCODE__DEMO__CHILD".to_string(),
            "\"value\"".to_string(),
        )];
        let mut merged = base.clone();
        let _ = crate::merge::apply_env_overrides_with_assignments(&mut merged, &variables, "RCODE__");

        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&base, SourceLayer::File);
        provenance.apply_environment(&variables, "RCODE__", &merged);
        provenance.matches_document(&merged);

        let child = source(&provenance, &["demo", "child"]).expect("environment child");
        assert!(child.environment_override);
        assert!(!child.file);
        let parent = source(&provenance, &["demo"]).expect("environment-created parent");
        assert!(parent.environment_override);
        assert!(!parent.file);
    }

    #[test]
    fn command_taint_is_nested_and_respects_escaped_literals_and_exclusions() {
        let raw = document(json!({
            "demo": {
                "safe": "literal",
                "nested": {"command": "!run", "escaped": r"\!literal"},
                "items": ["!first", {"command": "!second"}]
            },
            "config_loader": {"path": "!not-executed", "env_prefix": "!also-not-executed"},
            "config_loader.path": "!literal-key-command",
            "config_loader.env_prefix": "!literal-key-prefix"
        }));
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&raw, SourceLayer::File);
        provenance.mark_commands(&raw);
        provenance.matches_document(&raw);

        assert!(source(&provenance, &["demo", "safe"]).is_some());
        assert!(source(&provenance, &["demo", "nested", "escaped"]).is_some());
        assert!(source(&provenance, &["demo", "nested"]).is_none());
        assert!(source(&provenance, &["demo", "nested", "command"]).is_none());
        assert!(source(&provenance, &["demo", "items"]).is_none());
        assert!(source(&provenance, &["demo", "items", "0"]).is_none());
        assert!(source(&provenance, &["config_loader", "path"]).is_some());
        assert!(source(&provenance, &["config_loader", "env_prefix"]).is_some());
        assert!(source(&provenance, &["config_loader.path"]).is_none());
        assert!(source(&provenance, &["config_loader.env_prefix"]).is_none());
    }

    fn install_proof(
        core: &LoaderCore,
        scope: &Scope,
        provenance: CandidateProvenance,
    ) -> Arc<ConfigSnapshot> {
        let snapshot = scope.config_store().current();
        let participation =
            SnapshotParticipation::from_provenance(Arc::clone(&snapshot), &provenance);
        let mut state = super::super::lock(&core.state);
        state.scope = Some(scope.clone());
        state.proof = Some(SnapshotProof::new(Arc::clone(&snapshot), provenance));
        state.participation = Some(participation);
        snapshot
    }

    #[tokio::test]
    async fn unchanged_receipt_replaces_proof_and_preserves_command_taint() {
        let initial = document(json!({"demo": {"value": "same"}}));
        let (scope, authority) = Scope::new_root_with_config_source(initial.clone());
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let mut active = CandidateProvenance::default();
        active.merge_layer(&initial, SourceLayer::TemporaryOverlay);
        active.matches_document(&initial);
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        let initial_snapshot = install_proof(&core, &scope, active);

        let raw = document(json!({"demo": {"value": "!command"}}));
        let resolved = document(json!({"demo": {"value": "same"}}));
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&raw, SourceLayer::File);
        provenance.mark_commands(&raw);
        provenance.matches_document(&resolved);

        let outcome = core
            .propose_attested(&scope, resolved, provenance)
            .await
            .expect("unchanged proposal succeeds");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Unchanged);
        let current = scope.config_store().current();
        assert!(Arc::ptr_eq(&initial_snapshot, &current));
        let state = super::super::lock(&core.state);
        let proof = state.proof.as_ref().expect("receipt replaces proof");
        assert!(Arc::ptr_eq(&proof.snapshot, &current));
        let Lookup::Found(node) =
            super::lookup(&proof.provenance.root, &["demo".into(), "value".into()])
        else {
            panic!("updated file source is retained");
        };
        let flags = node.aggregate_flags();
        assert!(flags.file);
        assert!(!flags.temporary_overlay);
        assert!(source(&proof.provenance, &["demo", "value"]).is_none());
    }

    #[tokio::test]
    async fn pending_only_receipt_retains_active_source_and_exposes_pending_auxiliary() {
        let initial = document(json!({"demo": {"restart": "active"}}));
        let (scope, authority) = Scope::new_root_with_config_source(initial.clone());
        let restart_path =
            ConfigPath::new(vec!["demo".to_owned(), "restart".to_owned()]).unwrap();
        scope
            .config_store()
            .declare_restart_required(restart_path.clone())
            .expect("declare restart path");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let mut active = CandidateProvenance::default();
        active.merge_layer(&initial, SourceLayer::File);
        active.matches_document(&initial);
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        let initial_snapshot = install_proof(&core, &scope, active);

        let desired = document(json!({"demo": {"restart": "pending"}}));
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&desired, SourceLayer::PresetOverride);
        provenance.matches_document(&desired);
        let outcome = core
            .propose_attested(&scope, desired, provenance)
            .await
            .expect("pending-only proposal succeeds");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Partial);
        assert_eq!(outcome.version, initial_snapshot.version);
        let current = scope.config_store().current();
        assert!(Arc::ptr_eq(&initial_snapshot, &current));

        let state = super::super::lock(&core.state);
        let proof = state.proof.as_ref().expect("receipt retains proof");
        let segments = restart_path.segments();
        let Lookup::Found(node) = super::lookup(&proof.provenance.root, segments) else {
            panic!("active source remains in the proof");
        };
        let flags = node.aggregate_flags();
        assert!(flags.file);
        assert!(!flags.preset_override);
        let source = source(&proof.provenance, &["demo", "restart"])
            .expect("effective active source is visible independently of pending");
        assert!(source.file);
        assert_eq!(
            state
                .participation
                .as_ref()
                .expect("participation remains separate from field proof")
                .hint_for(&current),
            rcode_config_contract::OverrideHint::Present
        );
        drop(state);
        let metadata = single_field_metadata(
            "restart",
            "demo.restart",
            "demo.restart",
            &["demo", "restart"],
            true,
        );
        let pending = core
            .pending_auxiliary(&current, &metadata, &outcome.pending_paths)
            .expect("exact pending auxiliary view");
        let AuxiliaryInput::Proven { snapshot, .. } = pending else {
            panic!("pending difference must be proven");
        };
        assert_eq!(snapshot.document()["demo"]["restart"], "pending");
    }

    #[tokio::test]
    async fn partial_receipt_updates_unpending_sources_and_retains_restart_active_source() {
        let initial = document(json!({"demo": {"restart": "active", "hot": "before"}}));
        let (scope, authority) = Scope::new_root_with_config_source(initial.clone());
        let restart_path =
            ConfigPath::new(vec!["demo".to_owned(), "restart".to_owned()]).unwrap();
        scope
            .config_store()
            .declare_restart_required(restart_path.clone())
            .expect("declare restart path");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let mut active = CandidateProvenance::default();
        active.merge_layer(&initial, SourceLayer::File);
        active.matches_document(&initial);
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, active);

        let lower = document(json!({"demo": {"restart": "pending", "hot": "before"}}));
        let overlay = document(json!({"demo": {"hot": "after"}}));
        let desired = document(json!({"demo": {"restart": "pending", "hot": "after"}}));
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&lower, SourceLayer::Environment);
        provenance.merge_layer(&overlay, SourceLayer::TemporaryOverlay);
        provenance.matches_document(&desired);
        let outcome = core
            .propose_attested(&scope, desired, provenance)
            .await
            .expect("partial proposal succeeds");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Partial);
        assert_eq!(outcome.version, 2);
        let current = scope.config_store().current();
        assert_eq!(current.document()["demo"]["restart"], "active");
        assert_eq!(current.document()["demo"]["hot"], "after");

        let state = super::super::lock(&core.state);
        let proof = state.proof.as_ref().expect("receipt updates proof");
        assert!(Arc::ptr_eq(&proof.snapshot, &current));
        let restart_source = source(&proof.provenance, &["demo", "restart"])
            .expect("effective restart source is the proven active file");
        assert!(restart_source.file);
        assert!(!restart_source.environment_override);
        let Lookup::Found(node) =
            super::lookup(&proof.provenance.root, restart_path.segments())
        else {
            panic!("pending source comes from the proven active snapshot");
        };
        let restart = node.aggregate_flags();
        assert!(restart.file);
        assert!(!restart.environment_override);
        let hot = source(&proof.provenance, &["demo", "hot"]).expect("hot source is proven");
        assert!(hot.temporary_overlay);
        assert!(!hot.environment_override);
    }
    #[tokio::test]
    async fn partial_after_unattributed_commit_discards_unproven_pending_source() {
        let initial = document(json!({"demo": {"restart": "active", "hot": "before"}}));
        let (scope, authority) = Scope::new_root_with_config_source(initial.clone());
        let restart_path =
            ConfigPath::new(vec!["demo".to_owned(), "restart".to_owned()]).unwrap();
        scope
            .config_store()
            .declare_restart_required(restart_path.clone())
            .expect("declare restart path");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let mut active = CandidateProvenance::default();
        active.merge_layer(&initial, SourceLayer::File);
        active.matches_document(&initial);
        let core = LoaderCore::new();
        bind_authority(&core, authority.clone());
        let prior_snapshot = install_proof(&core, &scope, active);

        let external = document(json!({"demo": {"restart": "active", "hot": "external"}}));
        let external_outcome = authority
            .propose_reload(&scope, external.clone())
            .await
            .expect("unattributed authority proposal succeeds");
        assert_eq!(
            external_outcome.status,
            rcode_core::ConfigReloadStatus::Applied
        );
        let external_snapshot = scope.config_store().current();
        assert!(!Arc::ptr_eq(&prior_snapshot, &external_snapshot));

        let desired = document(json!({"demo": {"restart": "pending", "hot": "external"}}));
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&desired, SourceLayer::Environment);
        provenance.matches_document(&desired);
        let outcome = core
            .propose_attested(&scope, desired, provenance)
            .await
            .expect("pending-only loader proposal succeeds");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Partial);

        let current = scope.config_store().current();
        assert!(Arc::ptr_eq(&external_snapshot, &current));
        let state = super::super::lock(&core.state);
        let proof = state.proof.as_ref().expect("receipt updates proof");
        assert!(source(&proof.provenance, &["demo", "restart"]).is_none());
        assert!(matches!(
            super::lookup(&proof.provenance.root, restart_path.segments()),
            Lookup::Missing
        ));
    }


    #[tokio::test]
    async fn origin_auxiliary_uses_next_lower_supplier_and_omits_implicit_defaults() {
        let defaults = document(json!({"demo": {"value": "default"}}));
        let file = document(json!({"demo": {"value": "file"}}));
        let overlay = document(json!({"demo": {"value": "overlay"}}));
        let variables = vec![("RCODE__DEMO__VALUE".to_string(), "\"env\"".to_string())];
        let mut merged = ConfigDocument::new();
        crate::merge::merge_document(&mut merged, defaults.clone());
        crate::merge::merge_document(&mut merged, file.clone());
        let _ = crate::merge::apply_env_overrides_with_assignments(
            &mut merged,
            &variables,
            "RCODE__",
        );
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&defaults, SourceLayer::PresetDefault);
        provenance.merge_layer(&file, SourceLayer::File);
        provenance.apply_environment(&variables, "RCODE__", &merged);
        crate::merge::merge_document(&mut merged, overlay.clone());
        provenance.merge_layer(&overlay, SourceLayer::TemporaryOverlay);
        provenance.mark_commands(&merged);
        provenance.matches_document(&merged);

        let (scope, authority) = Scope::new_root_with_config_source(merged.clone());
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, provenance);
        let selected = scope.config_store().current();
        let metadata = single_field_metadata(
            "value",
            "demo.value",
            "demo.value",
            &["demo", "value"],
            false,
        );
        let origin = core
            .origin_auxiliary(&selected, &metadata)
            .expect("origin known");
        let AuxiliaryInput::Proven { snapshot, .. } = origin else {
            panic!("next lower supplying layer must be proven");
        };
        assert_eq!(snapshot.document()["demo"]["value"], "env");

        let only_default = document(json!({"demo": {"value": "default"}}));
        let mut default_provenance = CandidateProvenance::default();
        default_provenance.merge_layer(&only_default, SourceLayer::PresetDefault);
        default_provenance.matches_document(&only_default);
        let (scope, authority) = Scope::new_root_with_config_source(only_default.clone());
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, default_provenance);
        let selected = scope.config_store().current();
        let origin = core
            .origin_auxiliary(&selected, &metadata)
            .expect("origin known");
        assert!(
            matches!(origin, AuxiliaryInput::Absent),
            "implicit built-in defaults are not an origin layer"
        );
    }

    #[tokio::test]
    async fn pending_auxiliary_requires_exact_set_and_tainted_desired_withholds_only_auxiliary() {
        let initial = document(json!({"demo": {"restart": "active", "hot": "before"}}));
        let (scope, authority) = Scope::new_root_with_config_source(initial.clone());
        let restart_path =
            ConfigPath::new(vec!["demo".to_owned(), "restart".to_owned()]).unwrap();
        scope
            .config_store()
            .declare_restart_required(restart_path.clone())
            .expect("declare restart path");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let mut active = CandidateProvenance::default();
        active.merge_layer(&initial, SourceLayer::File);
        active.matches_document(&initial);
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, active);

        let raw = document(json!({"demo": {"restart": "!command", "hot": "after"}}));
        let desired = document(json!({"demo": {"restart": "pending", "hot": "after"}}));
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&raw, SourceLayer::Environment);
        provenance.mark_commands(&raw);
        provenance.matches_document(&desired);
        let outcome = core
            .propose_attested(&scope, desired, provenance)
            .await
            .expect("partial proposal succeeds");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Partial);
        let current = scope.config_store().current();
        let restart_metadata = single_field_metadata(
            "restart",
            "demo.restart",
            "demo.restart",
            &["demo", "restart"],
            true,
        );
        let hot_metadata = single_field_metadata(
            "hot",
            "demo.hot",
            "demo.hot",
            &["demo", "hot"],
            false,
        );
        let evidence = core
            .evidence_for(&current, &restart_metadata, &outcome.pending_paths)
            .expect("effective source is independent of pending auxiliary");
        assert_eq!(evidence.len(), 1);
        assert!(evidence[0].source.file);
        assert!(!evidence[0].source.environment_override);
        assert!(
            core.pending_auxiliary(&current, &restart_metadata, &outcome.pending_paths)
                .is_none(),
            "tainted pending desired view is withheld"
        );
        assert!(matches!(
            core.pending_auxiliary(&current, &hot_metadata, &outcome.pending_paths),
            Some(AuxiliaryInput::Absent)
        ));
        assert!(core
            .pending_auxiliary(&current, &restart_metadata, &[])
            .is_none());
    }

    #[tokio::test]
    async fn pending_auxiliary_is_refreshed_and_preserved_across_unrelated_partial_update() {
        let initial = document(json!({"demo": {"restart": "active", "hot": "before"}}));
        let (scope, authority) = Scope::new_root_with_config_source(initial.clone());
        let restart_path =
            ConfigPath::new(vec!["demo".to_owned(), "restart".to_owned()]).unwrap();
        scope
            .config_store()
            .declare_restart_required(restart_path.clone())
            .expect("declare restart path");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let mut active = CandidateProvenance::default();
        active.merge_layer(&initial, SourceLayer::File);
        active.matches_document(&initial);
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, active);

        let first = document(json!({"demo": {"restart": "pending", "hot": "before"}}));
        let mut first_provenance = CandidateProvenance::default();
        first_provenance.merge_layer(&first, SourceLayer::Environment);
        first_provenance.matches_document(&first);
        let first_outcome = core
            .propose_attested(&scope, first, first_provenance)
            .await
            .expect("first partial proposal succeeds");
        assert_eq!(first_outcome.status, rcode_core::ConfigReloadStatus::Partial);

        let second = document(json!({"demo": {"restart": "pending", "hot": "after"}}));
        let restart_layer = document(json!({"demo": {"restart": "pending"}}));
        let hot_layer = document(json!({"demo": {"hot": "after"}}));
        let mut second_provenance = CandidateProvenance::default();
        second_provenance.merge_layer(&restart_layer, SourceLayer::Environment);
        second_provenance.merge_layer(&hot_layer, SourceLayer::TemporaryOverlay);
        second_provenance.matches_document(&second);
        let second_outcome = core
            .propose_attested(&scope, second, second_provenance)
            .await
            .expect("second partial proposal succeeds");
        assert_eq!(second_outcome.status, rcode_core::ConfigReloadStatus::Partial);
        let current = scope.config_store().current();
        assert_eq!(current.document()["demo"]["hot"], "after");
        assert_eq!(current.document()["demo"]["restart"], "active");
        let restart_metadata = single_field_metadata(
            "restart",
            "demo.restart",
            "demo.restart",
            &["demo", "restart"],
            true,
        );
        let evidence = core
            .evidence_for(&current, &restart_metadata, &second_outcome.pending_paths)
            .expect("retained active source remains proven");
        assert!(evidence[0].source.file);
        assert!(!evidence[0].source.environment_override);
        let pending = core
            .pending_auxiliary(&current, &restart_metadata, &second_outcome.pending_paths)
            .expect("pending auxiliary remains proven across the unrelated update");
        let AuxiliaryInput::Proven { snapshot, .. } = pending else {
            panic!("pending desired view must be proven");
        };
        assert_eq!(snapshot.document()["demo"]["restart"], "pending");
    }

    #[tokio::test]
    async fn unattributed_authority_proposal_preserves_pending_and_suppresses_stale_proof_auxiliary() {
        let initial = document(json!({"demo": {"restart": "active", "hot": "before"}}));
        let (scope, authority) = Scope::new_root_with_config_source(initial.clone());
        let restart_path =
            ConfigPath::new(vec!["demo".to_owned(), "restart".to_owned()]).unwrap();
        scope
            .config_store()
            .declare_restart_required(restart_path.clone())
            .expect("declare restart path");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let mut active = CandidateProvenance::default();
        active.merge_layer(&initial, SourceLayer::File);
        active.matches_document(&initial);
        let core = LoaderCore::new();
        bind_authority(&core, authority.clone());
        install_proof(&core, &scope, active);

        let desired = document(json!({"demo": {"restart": "pending", "hot": "before"}}));
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&desired, SourceLayer::Environment);
        provenance.matches_document(&desired);
        let outcome = core
            .propose_attested(&scope, desired, provenance)
            .await
            .expect("pending proposal succeeds");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Partial);
        let pending_snapshot = scope.config_store().current();

        let external = document(json!({"demo": {"restart": "pending", "hot": "external"}}));
        let external_outcome = authority
            .propose_reload(&scope, external)
            .await
            .expect("unattributed authority proposal succeeds");
        assert_eq!(
            external_outcome.status,
            rcode_core::ConfigReloadStatus::Partial
        );
        let current = scope.config_store().current();
        assert!(!Arc::ptr_eq(&pending_snapshot, &current));
        assert_eq!(current.document()["demo"]["hot"], "external");
        assert_eq!(current.document()["demo"]["restart"], "active");
        assert!(scope
            .config_store()
            .pending_restart_paths()
            .iter()
            .any(|path| path.segments() == restart_path.segments()));

        let metadata = single_field_metadata(
            "restart",
            "demo.restart",
            "demo.restart",
            &["demo", "restart"],
            true,
        );
        assert!(core
            .evidence_for(&current, &metadata, &outcome.pending_paths)
            .is_none());
        assert!(core
            .pending_auxiliary(&current, &metadata, &outcome.pending_paths)
            .is_none());
        assert!(core.origin_auxiliary(&current, &metadata).is_none());
    }

    #[tokio::test]
    async fn origin_fails_closed_on_masked_tainted_lower_supplier_and_conflicts() {
        let defaults = document(json!({"demo": {"value": "!run"}}));
        let file = document(json!({"demo": {"value": "safe"}}));
        let mut merged = ConfigDocument::new();
        crate::merge::merge_document(&mut merged, defaults.clone());
        crate::merge::merge_document(&mut merged, file.clone());
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&defaults, SourceLayer::PresetDefault);
        provenance.merge_layer(&file, SourceLayer::File);
        provenance.mark_commands(&merged);
        provenance.matches_document(&merged);

        let (scope, authority) = Scope::new_root_with_config_source(merged.clone());
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, provenance);
        let selected = scope.config_store().current();
        let metadata = single_field_metadata(
            "value",
            "demo.value",
            "demo.value",
            &["demo", "value"],
            false,
        );
        assert!(
            core.origin_auxiliary(&selected, &metadata).is_none(),
            "tainted next lower supplier is never skipped"
        );

        let mut conflicted = CandidateProvenance::default();
        conflicted.merge_layer(&file, SourceLayer::File);
        conflicted.record_extension_conflicts(&["demo.value".to_string()]);
        conflicted.matches_document(&file);
        let (scope, authority) = Scope::new_root_with_config_source(file.clone());
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, conflicted);
        let selected = scope.config_store().current();
        assert!(core.evidence_for(&selected, &metadata, &[]).is_none());
        assert!(core.origin_auxiliary(&selected, &metadata).is_none());

        let mut malformed = CandidateProvenance::default();
        malformed.merge_layer(&file, SourceLayer::File);
        malformed.record_extension_conflicts(&["unterminated [".to_string()]);
        malformed.matches_document(&file);
        assert!(source(&malformed, &["demo", "value"]).is_none());
    }

    #[tokio::test]
    async fn cold_reversion_retains_previous_active_lower_lineage_for_origin() {
        let defaults = document(json!({"demo": {"restart": "default"}}));
        let file = document(json!({"demo": {"restart": "active"}}));
        let mut merged = ConfigDocument::new();
        crate::merge::merge_document(&mut merged, defaults.clone());
        crate::merge::merge_document(&mut merged, file.clone());
        let (scope, authority) = Scope::new_root_with_config_source(merged.clone());
        let restart_path =
            ConfigPath::new(vec!["demo".to_owned(), "restart".to_owned()]).unwrap();
        scope
            .config_store()
            .declare_restart_required(restart_path)
            .expect("declare restart path");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let mut active = CandidateProvenance::default();
        active.merge_layer(&defaults, SourceLayer::PresetDefault);
        active.merge_layer(&file, SourceLayer::File);
        active.mark_commands(&merged);
        active.matches_document(&merged);
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, active);

        let desired = document(json!({"demo": {"restart": "pending"}}));
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&desired, SourceLayer::Environment);
        provenance.matches_document(&desired);
        let outcome = core
            .propose_attested(&scope, desired, provenance)
            .await
            .expect("pending proposal succeeds");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Partial);

        let current = scope.config_store().current();
        assert_eq!(current.document()["demo"]["restart"], "active");
        let metadata = single_field_metadata(
            "restart",
            "demo.restart",
            "demo.restart",
            &["demo", "restart"],
            true,
        );
        let origin = core
            .origin_auxiliary(&current, &metadata)
            .expect("previous active lower lineage remains available");
        let AuxiliaryInput::Proven { snapshot, .. } = origin else {
            panic!("previous active preset lower value must be proven");
        };
        assert_eq!(snapshot.document()["demo"]["restart"], "default");

        let ancestor_metadata = single_field_metadata(
            "demo",
            "demo",
            "demo.fact",
            &["demo"],
            false,
        );
        assert!(
            core.origin_auxiliary(&current, &ancestor_metadata).is_none(),
            "an origin path ancestor of retained pending lineage is ambiguous"
        );
    }

    #[test]
    fn accepted_participation_requires_exact_snapshot_identity() {
        let document = document(json!({"demo": {"value": "same"}}));
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&document, SourceLayer::PresetOverride);
        provenance.matches_document(&document);

        let selected = ConfigStore::new(document.clone()).current();
        let same_bytes = ConfigStore::new(document).current();
        let participation =
            SnapshotParticipation::from_provenance(Arc::clone(&selected), &provenance);

        assert_eq!(
            participation.hint_for(&selected),
            rcode_config_contract::OverrideHint::Present
        );
        assert_eq!(
            participation.hint_for(&same_bytes),
            rcode_config_contract::OverrideHint::Unknown
        );
    }

    #[test]
    fn source_nodes_reject_shape_mismatches() {
        let node = SourceNode::from_value(&json!({"item": [true]}), SourceLayer::File);
        assert!(node.matches_value_shape(&json!({"item": [false]})));
        assert!(!node.matches_value_shape(&json!({"item": true})));
    }

    #[tokio::test]
    async fn origin_auxiliary_accepts_alternate_toml_integer_masked_by_string() {
        let defaults = document(json!({"demo": {"value": 7}}));
        let file = document(json!({"demo": {"value": "safe"}}));
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&defaults, SourceLayer::PresetDefault);
        provenance.merge_layer(&file, SourceLayer::File);
        provenance.mark_commands(&file);
        provenance.matches_document(&file);
        let (scope, authority) = Scope::new_root_with_config_source(file.clone());
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, provenance);
        let selected = scope.config_store().current();
        let metadata = single_field_metadata(
            "value",
            "demo.value",
            "demo.value",
            &["demo", "value"],
            false,
        );
        let origin = core
            .origin_auxiliary(&selected, &metadata)
            .expect("alternate TOML integer remains a known lower value");
        let AuxiliaryInput::Proven { snapshot, .. } = origin else {
            panic!("masked alternate TOML integer lower supplier must be proven");
        };
        assert_eq!(snapshot.document()["demo"]["value"], 7);
    }

    #[tokio::test]
    async fn origin_auxiliary_reports_ancestor_replaced_lower_leaf_as_default_absent() {
        let defaults = document(json!({"demo": {"sub": {"value": "stale", "other": 0}}}));
        let variables = vec![(
            "RCODE__DEMO__SUB".to_string(),
            "{\"other\":3}".to_string(),
        )];
        let mut merged = defaults.clone();
        let _ = crate::merge::apply_env_overrides_with_assignments(
            &mut merged,
            &variables,
            "RCODE__",
        );
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&defaults, SourceLayer::PresetDefault);
        provenance.apply_environment(&variables, "RCODE__", &merged);
        let overlay = document(json!({"demo": {"sub": {"other": 4, "value": "overlay"}}}));
        crate::merge::merge_document(&mut merged, overlay.clone());
        provenance.merge_layer(&overlay, SourceLayer::TemporaryOverlay);
        provenance.mark_commands(&merged);
        provenance.matches_document(&merged);

        let metadata = two_field_metadata();
        let replay =
            super::lineage::replay_lower(&provenance.layers, SourceLayer::TemporaryOverlay);
        let lower_evidence = replay
            .field_sources(metadata.field_closure())
            .expect("replayed lower closure evidence");
        let replaced = lower_evidence
            .iter()
            .find(|evidence| evidence.path.segments() == &["demo", "sub", "value"][..])
            .expect("removed leaf closure evidence");
        assert!(replaced.source.built_in_default);
        assert!(!replaced.source.preset_default);
        let supplied = lower_evidence
            .iter()
            .find(|evidence| evidence.path.segments() == &["demo", "sub", "other"][..])
            .expect("environment supplied closure evidence");
        assert!(supplied.source.environment_override);

        let (scope, authority) = Scope::new_root_with_config_source(merged.clone());
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, provenance);
        let selected = scope.config_store().current();
        let origin = core
            .origin_auxiliary(&selected, &metadata)
            .expect("lower replay remains known");
        let AuxiliaryInput::Proven { snapshot, .. } = origin else {
            panic!("lower environment object replacement must remain proven");
        };
        assert_eq!(snapshot.document()["demo"]["sub"]["other"], 3);
        assert!(snapshot.document()["demo"]["sub"].get("value").is_none());
    }

    #[tokio::test]
    async fn save_refresh_promotes_overlay_source_without_stale_origin() {
        let selected_document = document(json!({"demo": {"value": "saved"}}));
        let file_before = document(json!({"demo": {"value": "before"}}));
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&file_before, SourceLayer::File);
        provenance.merge_layer(&selected_document, SourceLayer::TemporaryOverlay);
        provenance.mark_commands(&selected_document);
        provenance.matches_document(&selected_document);
        let (scope, authority) =
            Scope::new_root_with_config_source(selected_document.clone());
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        let selected = install_proof(&core, &scope, provenance);
        let metadata = single_field_metadata(
            "value",
            "demo.value",
            "demo.value",
            &["demo", "value"],
            false,
        );
        let before = core
            .evidence_for(&selected, &metadata, &[])
            .expect("pre-save source proven");
        assert!(before[0].source.temporary_overlay);
        assert!(!before[0].source.file);
        assert_eq!(
            core.override_hint(&selected),
            rcode_config_contract::OverrideHint::Present
        );

        let final_document = selected_document;
        let mut final_provenance = CandidateProvenance::default();
        final_provenance.merge_layer(&final_document, SourceLayer::File);
        final_provenance.mark_commands(&final_document);
        final_provenance.matches_document(&final_document);
        core.update_proof_after_save(&selected, &final_document, final_provenance);

        let after = core
            .evidence_for(&selected, &metadata, &[])
            .expect("saved source proven");
        assert!(after[0].source.file);
        assert!(!after[0].source.temporary_overlay);
        assert!(
            matches!(
                core.origin_auxiliary(&selected, &metadata)
                    .expect("origin known"),
                AuxiliaryInput::Absent
            ),
            "promoted file has no stale lower overlay origin"
        );
        assert_eq!(
            core.override_hint(&selected),
            rcode_config_contract::OverrideHint::None
        );
        assert!(core.capture_proof(&selected).is_some());
    }

    #[tokio::test]
    async fn save_refresh_preserves_pending_sources_and_withholds_unproven_paths() {
        let initial = document(json!({"demo": {"restart": "active", "hot": "old"}}));
        let (scope, authority) = Scope::new_root_with_config_source(initial.clone());
        let restart_path =
            ConfigPath::new(vec!["demo".to_owned(), "restart".to_owned()]).unwrap();
        scope
            .config_store()
            .declare_restart_required(restart_path)
            .expect("declare restart path");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let mut active = CandidateProvenance::default();
        active.merge_layer(&initial, SourceLayer::File);
        active.matches_document(&initial);
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, active);

        let desired = document(json!({"demo": {"restart": "pending", "hot": "overlay"}}));
        let mut desired_provenance = CandidateProvenance::default();
        desired_provenance.merge_layer(&initial, SourceLayer::File);
        desired_provenance.merge_layer(&desired, SourceLayer::TemporaryOverlay);
        desired_provenance.mark_commands(&desired);
        desired_provenance.matches_document(&desired);
        let outcome = core
            .propose_attested(&scope, desired.clone(), desired_provenance)
            .await
            .expect("pending proposal succeeds");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Partial);
        let selected = scope.config_store().current();

        let final_document = desired;
        let mut final_provenance = CandidateProvenance::default();
        final_provenance.merge_layer(&final_document, SourceLayer::File);
        final_provenance.mark_commands(&final_document);
        final_provenance.matches_document(&final_document);
        core.update_proof_after_save(&selected, &final_document, final_provenance);

        let restart_metadata = single_field_metadata(
            "restart",
            "demo.restart",
            "demo.restart",
            &["demo", "restart"],
            true,
        );
        let hot_metadata = single_field_metadata(
            "hot",
            "demo.hot",
            "demo.hot",
            &["demo", "hot"],
            false,
        );
        let restart_evidence = core
            .evidence_for(&selected, &restart_metadata, &outcome.pending_paths)
            .expect("pending active source retained");
        assert!(restart_evidence[0].source.file);
        let hot_evidence = core
            .evidence_for(&selected, &hot_metadata, &outcome.pending_paths)
            .expect("promoted hot source proven");
        assert!(hot_evidence[0].source.file);
        assert!(!hot_evidence[0].source.temporary_overlay);
        let pending = core
            .pending_auxiliary(&selected, &restart_metadata, &outcome.pending_paths)
            .expect("pending desired equivalent to accepted desired");
        let AuxiliaryInput::Proven { snapshot, .. } = pending else {
            panic!("pending desired remains proven after save");
        };
        assert_eq!(snapshot.document()["demo"]["restart"], "pending");
        assert!(matches!(
            core.origin_auxiliary(&selected, &hot_metadata)
                .expect("hot origin known"),
            AuxiliaryInput::Absent
        ));

        let unproven_document =
            document(json!({"demo": {"restart": "pending", "hot": "unproven"}}));
        let mut unproven_provenance = CandidateProvenance::default();
        unproven_provenance.merge_layer(&unproven_document, SourceLayer::File);
        unproven_provenance.mark_commands(&unproven_document);
        unproven_provenance.matches_document(&unproven_document);
        core.update_proof_after_save(&selected, &unproven_document, unproven_provenance);

        assert!(core
            .evidence_for(&selected, &hot_metadata, &outcome.pending_paths)
            .is_none());
        assert!(core
            .pending_auxiliary(&selected, &restart_metadata, &outcome.pending_paths)
            .is_none());
        assert!(core
            .evidence_for(&selected, &restart_metadata, &outcome.pending_paths)
            .is_some());
    }

    #[tokio::test]
    async fn exact_pre_reversion_paths_keep_non_reverted_command_taint_when_parent_is_pending() {
        let initial = document(json!({"demo": {"a": "old", "b": "old"}}));
        let (scope, authority) = Scope::new_root_with_config_source(initial.clone());
        let parent_path = ConfigPath::new(["demo"]).unwrap();
        let child_path =
            ConfigPath::new(["demo", "a"]).unwrap();
        scope
            .config_store()
            .declare_restart_required_with_comparator(
                parent_path.clone(),
                "provenance_test.parent_a_equals_b",
                parent_a_equals_b,
            )
            .expect("declare parent comparator");
        scope
            .config_store()
            .declare_restart_required(child_path.clone())
            .expect("declare exact child comparator");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let mut active = CandidateProvenance::default();
        active.merge_layer(&initial, SourceLayer::File);
        active.matches_document(&initial);
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, active);

        let raw_desired = document(json!({"demo": {"a": "new", "b": "!command"}}));
        let resolved_desired = document(json!({"demo": {"a": "new", "b": "new"}}));
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&raw_desired, SourceLayer::File);
        provenance.mark_commands(&raw_desired);
        provenance.matches_document(&raw_desired);
        let (outcome, reverted_paths) = core
            .propose_attested_with_reverted_paths(
                &scope,
                resolved_desired.clone(),
                provenance,
            )
            .await
            .expect("pending proposal succeeds");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Partial);
        assert_eq!(reverted_paths, vec![child_path.clone()]);
        assert!(outcome.pending_paths.contains(&parent_path));

        let current = scope.config_store().current();
        assert_eq!(current.document()["demo"]["a"], "old");
        assert_eq!(current.document()["demo"]["b"], "new");
        {
            let state = super::super::lock(&core.state);
            let proof = state.proof.as_ref().expect("accepted proof exists");
            assert_eq!(proof.reverted_paths, vec![child_path.clone()]);
            assert_eq!(proof.pending_paths, outcome.pending_paths);
            assert!(source(&proof.provenance, &["demo", "a"])
                .expect("exact child active source retained")
                .file);
            assert!(
                source(&proof.provenance, &["demo", "b"]).is_none(),
                "non-reverted parent child command taint must remain withheld"
            );
        }
        let a_metadata = single_field_metadata(
            "a",
            "demo.a",
            "demo.a",
            &["demo", "a"],
            false,
        );
        let b_metadata = single_field_metadata(
            "b",
            "demo.b",
            "demo.b",
            &["demo", "b"],
            false,
        );
        assert!(core
            .evidence_for(&current, &a_metadata, &outcome.pending_paths)
            .is_some());
        assert!(core
            .evidence_for(&current, &b_metadata, &outcome.pending_paths)
            .is_none());
        assert!(core.origin_auxiliary(&current, &b_metadata).is_none());

        let mut final_provenance = CandidateProvenance::default();
        final_provenance.merge_layer(&raw_desired, SourceLayer::File);
        final_provenance.mark_commands(&raw_desired);
        final_provenance.matches_document(&raw_desired);
        core.update_proof_after_save(&current, &raw_desired, final_provenance);
        assert!(core
            .evidence_for(&current, &a_metadata, &outcome.pending_paths)
            .is_some());
        assert!(core
            .evidence_for(&current, &b_metadata, &outcome.pending_paths)
            .is_none());
        let state = super::super::lock(&core.state);
        let proof = state.proof.as_ref().expect("save refreshed proof");
        assert_eq!(proof.reverted_paths, vec![child_path]);
        assert_eq!(proof.pending_paths, outcome.pending_paths);
        assert!(source(&proof.provenance, &["demo", "b"]).is_none());
    }

    #[tokio::test]
    async fn captured_accepted_proof_is_immutable_across_state_changes() {
        let document = document(json!({"demo": {"value": "same"}}));
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&document, SourceLayer::File);
        provenance.matches_document(&document);
        let (scope, authority) = Scope::new_root_with_config_source(document.clone());
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        let selected = install_proof(&core, &scope, provenance);
        let metadata = single_field_metadata(
            "value",
            "demo.value",
            "demo.value",
            &["demo", "value"],
            false,
        );
        let captured = core
            .capture_proof(&selected)
            .expect("capture immutable proof");
        {
            let mut state = super::super::lock(&core.state);
            state.proof = None;
            state.participation = None;
        }
        let evidence = captured
            .evidence_for(&selected, &metadata, &[])
            .expect("captured proof is independent of later state");
        assert!(evidence[0].source.file);
        assert!(core.capture_proof(&selected).is_none());
        assert!(core.evidence_for(&selected, &metadata, &[]).is_none());
        let same_bytes = ConfigStore::new(document).current();
        assert!(!Arc::ptr_eq(&selected, &same_bytes));
        assert!(captured.evidence_for(&same_bytes, &metadata, &[]).is_none());
    }

    #[test]
    fn selected_member_ignores_unselected_tainted_siblings_and_their_sources() {
        let defaults = document(json!({
            "demo": {
                "value": {
                    "selected": "default",
                    "excluded_default": "default-only"
                }
            }
        }));
        let file = document(json!({"demo": {"value": {"selected": "file"}}}));
        let overlay = document(json!({
            "demo": {"value": {"excluded_taint": "!secret"}}
        }));
        let mut merged = ConfigDocument::new();
        crate::merge::merge_document(&mut merged, defaults.clone());
        crate::merge::merge_document(&mut merged, file.clone());
        crate::merge::merge_document(&mut merged, overlay.clone());
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&defaults, SourceLayer::PresetDefault);
        provenance.merge_layer(&file, SourceLayer::File);
        provenance.merge_layer(&overlay, SourceLayer::TemporaryOverlay);
        provenance.mark_commands(&merged);
        provenance.matches_document(&merged);

        let selection =
            SELECTED_ONLY;
        let path = vec!["demo".to_string(), "value".to_string()];
        assert!(
            source(&provenance, &["demo", "value"]).is_none(),
            "whole-field taint proof is unchanged"
        );
        let selected = provenance
            .selected_source_for_segments(&path, &selection)
            .expect("selected member proof excludes unselected taint");
        assert!(selected.flags.file);
        assert!(!selected.flags.preset_default);
        assert!(!selected.flags.temporary_overlay);
        assert!(selected.present);

        let nested = document(json!({
            "demo": {
                "nested": {
                    "entries": {
                        "one": {"shown": ["a"], "hidden": "!secret"},
                        "two": {"shown": [], "hidden": "!other"}
                    }
                }
            }
        }));
        let mut nested_provenance = CandidateProvenance::default();
        nested_provenance.merge_layer(&nested, SourceLayer::File);
        nested_provenance.mark_commands(&nested);
        nested_provenance.matches_document(&nested);
        let nested_path = vec![
            "demo".to_string(),
            "nested".to_string(),
            "entries".to_string(),
        ];
        let nested_proof = nested_provenance
            .selected_source_for_segments(&nested_path, &NESTED_SELECTION)
            .expect("nested selected map/array excludes sibling taint");
        assert!(nested_proof.flags.file);
        assert!(nested_proof.present);

        let selected_taint = document(json!({
            "demo": {
                "nested": {
                    "entries": {
                        "one": {"shown": ["!secret"], "hidden": "safe"}
                    }
                }
            }
        }));
        let mut selected_taint_provenance = CandidateProvenance::default();
        selected_taint_provenance.merge_layer(&selected_taint, SourceLayer::File);
        selected_taint_provenance.mark_commands(&selected_taint);
        selected_taint_provenance.matches_document(&selected_taint);
        assert!(
            selected_taint_provenance
                .selected_source_for_segments(&nested_path, &NESTED_SELECTION)
                .is_none(),
            "taint inside a selected array item is withheld"
        );

        let wrong_shape = document(json!({
            "demo": {
                "nested": {
                    "entries": {
                        "one": {"shown": "not-an-array", "hidden": "safe"}
                    }
                }
            }
        }));
        let mut wrong_shape_provenance = CandidateProvenance::default();
        wrong_shape_provenance.merge_layer(&wrong_shape, SourceLayer::File);
        wrong_shape_provenance.matches_document(&wrong_shape);
        assert!(
            wrong_shape_provenance
                .selected_source_for_segments(&nested_path, &NESTED_SELECTION)
                .is_none(),
            "wrong non-null selected container shape is withheld"
        );

        let null_doc = document(json!({"demo": {"value": null}}));
        let mut null_provenance = CandidateProvenance::default();
        null_provenance.merge_layer(&null_doc, SourceLayer::File);
        null_provenance.mark_commands(&null_doc);
        null_provenance.matches_document(&null_doc);
        let null_proof = null_provenance
            .selected_source_for_segments(&path, &selection)
            .expect("explicit null is a nullable selected terminal");
        assert!(null_proof.flags.file);
        assert!(null_proof.present);
    }

    #[test]
    fn inventory_names_withhold_tainted_and_environment_derived_paths() {
        let path = |segments: &[&str]| {
            segments.iter().map(|segment| segment.to_string()).collect::<Vec<_>>()
        };
        let file = document(json!({
            "unknown_root": {
                "file_child": "safe",
                "cmd": "!secret"
            }
        }));
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&file, SourceLayer::File);
        provenance.mark_commands(&file);
        provenance.matches_document(&file);
        assert!(provenance.inventory_path_allowed(&path(&["unknown_root"])));
        assert!(provenance
            .inventory_path_allowed(&path(&["unknown_root", "file_child"])));
        assert!(!provenance.inventory_path_allowed(&path(&["unknown_root", "cmd"])));

        let array_file = document(json!({
            "unknown_root": {
                "items": [{"cmd": "!secret"}]
            }
        }));
        let mut array_provenance = CandidateProvenance::default();
        array_provenance.merge_layer(&array_file, SourceLayer::File);
        array_provenance.mark_commands(&array_file);
        array_provenance.matches_document(&array_file);
        let array_path = ProtectedPath::new([
            ProtectedPathSegment::Key("unknown_root".to_string()),
            ProtectedPathSegment::Key("items".to_string()),
            ProtectedPathSegment::Array,
            ProtectedPathSegment::Key("cmd".to_string()),
        ]);
        assert!(!array_provenance.inventory_protected_path_allowed(&array_path));

        let env_doc = document(json!({
            "unknown_root": {
                "file_child": "safe",
                "env_table": {"secret_inside": "value"}
            }
        }));
        provenance.apply_environment(
            &[(
                "RCODE__UNKNOWN_ROOT__ENV_TABLE".to_string(),
                "{\"secret_inside\":\"value\"}".to_string(),
            )],
            "RCODE__",
            &env_doc,
        );
        assert!(!provenance
            .inventory_path_allowed(&path(&["unknown_root", "env_table"])));
        assert!(!provenance.inventory_path_allowed(&path(&[
            "unknown_root",
            "env_table",
            "secret_inside"
        ])));
        assert!(provenance
            .inventory_path_allowed(&path(&["unknown_root", "file_child"])));

        let mut env_only = CandidateProvenance::default();
        let env_only_doc = document(json!({"env_root": {"child": "x"}}));
        env_only.apply_environment(
            &[("RCODE__ENV_ROOT__CHILD".to_string(), "\"x\"".to_string())],
            "RCODE__",
            &env_only_doc,
        );
        env_only.matches_document(&env_only_doc);
        assert!(!env_only.inventory_path_allowed(&path(&["env_root"])));
        assert!(!env_only.inventory_path_allowed(&path(&["env_root", "child"])));
    }

    #[test]
    fn restart_reverted_inventory_uses_retained_effective_source_basis() {
        let protected_path = |segments: &[&str]| {
            ProtectedPath::new(
                segments
                    .iter()
                    .map(|segment| ProtectedPathSegment::Key((*segment).to_string())),
            )
        };
        let active_document = document(json!({
            "unknown_root": {"env_table": {"secret_inside": "value"}}
        }));
        let mut active = CandidateProvenance::default();
        active.apply_environment(
            &[(
                "RCODE__UNKNOWN_ROOT__ENV_TABLE".to_string(),
                "{\"secret_inside\":\"value\"}".to_string(),
            )],
            "RCODE__",
            &active_document,
        );
        active.matches_document(&active_document);
        let retained_layers = active.layers.clone();

        let selected_document = document(json!({
            "unknown_root": {
                "file_child": "safe",
                "env_table": {"secret_inside": "value"}
            }
        }));
        let new_file = document(json!({"unknown_root": {"file_child": "safe"}}));
        let mut candidate = CandidateProvenance::default();
        candidate.merge_layer(&new_file, SourceLayer::File);
        let reverted = ConfigPath::new(vec![
            "unknown_root".to_string(),
            "env_table".to_string(),
        ])
        .unwrap();
        candidate.retain_pending_sources(&active, std::slice::from_ref(&reverted));
        candidate.matches_document(&selected_document);

        let selected = ConfigStore::new(selected_document).current();
        let proof = AcceptedProof {
            proof: SnapshotProof {
                snapshot: Arc::clone(&selected),
                provenance: candidate,
                desired: None,
                pending_paths: Vec::new(),
                reverted_paths: vec![reverted],
                retained: vec![RetainedLineage {
                    path: vec!["unknown_root".to_string(), "env_table".to_string()],
                    layers: Some(retained_layers),
                }],
            },
        };
        assert!(!proof.inventory_path_allowed(&protected_path(&[
            "unknown_root",
            "env_table",
            "secret_inside"
        ])));
        assert!(!proof
            .inventory_path_allowed(&protected_path(&["unknown_root", "env_table"])));
        assert!(proof.inventory_path_allowed(&protected_path(&["unknown_root", "file_child"])));

        let mut unavailable = AcceptedProof {
            proof: proof.proof.clone(),
        };
        unavailable.proof.retained = vec![RetainedLineage {
            path: vec!["unknown_root".to_string(), "env_table".to_string()],
            layers: None,
        }];
        assert!(!unavailable.inventory_path_allowed(&protected_path(&[
            "unknown_root",
            "env_table",
            "secret_inside"
        ])));
    }

    #[test]
    fn hidden_member_selection_contributes_no_taint_or_presence() {
        let raw = document(json!({
            "demo": {
                "value": {
                    "public": "safe",
                    "secret": "!secret",
                    "hidden_map": {"entry": "!secret"},
                    "hidden_array": ["!secret"]
                }
            }
        }));
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&raw, SourceLayer::File);
        provenance.mark_commands(&raw);
        provenance.matches_document(&raw);
        let selection = MemberSelection::Fields(&[
            ("public", MemberSelection::Scalar),
            ("secret", MemberSelection::Hidden),
            ("hidden_map", MemberSelection::Map(&MemberSelection::Hidden)),
            ("hidden_array", MemberSelection::Array(&MemberSelection::Hidden)),
        ]);
        let path = vec!["demo".to_string(), "value".to_string()];
        let proof = provenance
            .selected_source_for_segments(&path, &selection)
            .expect("hidden taint is excluded from selected evidence");
        assert!(proof.flags.file);
        assert!(!proof.flags.temporary_overlay);
        assert!(proof.present);

        let hidden_only =
            provenance
                .selected_source_for_segments(&path, &MemberSelection::Hidden)
                .expect("root hidden terminal has source-free evidence");
        assert!(!hidden_only.flags.file);
        assert!(!hidden_only.flags.temporary_overlay);
        assert!(!hidden_only.present);
    }

    #[tokio::test]
    async fn selected_member_effective_and_pending_scope_taint_proof() {
        let resolved = document(json!({
            "demo": {"value": {"selected": "active", "excluded": "hidden-output"}}
        }));
        let raw = document(json!({
            "demo": {"value": {"selected": "active", "excluded": "!hidden"}}
        }));
        let (scope, authority) = Scope::new_root_with_config_source(resolved.clone());
        let restart_path =
            ConfigPath::new(vec!["demo".to_owned(), "value".to_owned()]).unwrap();
        scope
            .config_store()
            .declare_restart_required(restart_path)
            .expect("declare restart path");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let mut active = CandidateProvenance::default();
        active.merge_layer(&raw, SourceLayer::File);
        active.mark_commands(&raw);
        active.matches_document(&resolved);
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, active);
        let metadata = member_metadata(
            "value",
            "demo.value",
            "demo.value",
            &["demo", "value"],
            SELECTED_ONLY,
            true,
        );
        let selected = scope.config_store().current();
        let evidence = core
            .evidence_for(&selected, &metadata, &[])
            .expect("effective selected proof ignores excluded taint");
        assert!(evidence[0].source.file);

        let desired_raw = document(json!({
            "demo": {"value": {"selected": "pending", "excluded": "!hidden"}}
        }));
        let desired_resolved = document(json!({
            "demo": {"value": {"selected": "pending", "excluded": "computed"}}
        }));
        let mut desired_provenance = CandidateProvenance::default();
        desired_provenance.merge_layer(&desired_raw, SourceLayer::TemporaryOverlay);
        desired_provenance.mark_commands(&desired_raw);
        desired_provenance.matches_document(&desired_resolved);
        let outcome = core
            .propose_attested(&scope, desired_resolved, desired_provenance)
            .await
            .expect("pending proposal succeeds");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Partial);
        let current = scope.config_store().current();
        let pending = core
            .pending_auxiliary(&current, &metadata, &outcome.pending_paths)
            .expect("pending selected proof ignores excluded taint");
        let AuxiliaryInput::Proven { snapshot, .. } = pending else {
            panic!("pending selected view must be proven");
        };
        assert_eq!(snapshot.document()["demo"]["value"]["selected"], "pending");

        let tainted_raw = document(json!({
            "demo": {"value": {"selected": "!command", "excluded": "safe"}}
        }));
        let tainted_resolved = document(json!({
            "demo": {"value": {"selected": "computed", "excluded": "safe"}}
        }));
        let mut tainted_provenance = CandidateProvenance::default();
        tainted_provenance.merge_layer(&tainted_raw, SourceLayer::TemporaryOverlay);
        tainted_provenance.mark_commands(&tainted_raw);
        tainted_provenance.matches_document(&tainted_resolved);
        let outcome = core
            .propose_attested(&scope, tainted_resolved, tainted_provenance)
            .await
            .expect("tainted pending proposal succeeds");
        let current = scope.config_store().current();
        assert!(
            core.pending_auxiliary(&current, &metadata, &outcome.pending_paths)
                .is_none(),
            "taint in a selected pending member is withheld"
        );
        assert!(
            core.evidence_for(&current, &metadata, &outcome.pending_paths)
                .is_some(),
            "effective proof stays independent of pending taint"
        );
    }

    #[tokio::test]
    async fn selected_member_origin_ignores_unselected_lower_taint_but_withholds_selected_taint() {
        let defaults_raw = document(json!({
            "demo": {
                "value": {"selected": "lower-default", "excluded": "!lower-secret"}
            }
        }));
        let file_raw = document(json!({
            "demo": {"value": {"selected": "file-selected"}}
        }));
        let mut merged_raw = ConfigDocument::new();
        crate::merge::merge_document(&mut merged_raw, defaults_raw.clone());
        crate::merge::merge_document(&mut merged_raw, file_raw.clone());
        let resolved = document(json!({
            "demo": {
                "value": {"selected": "file-selected", "excluded": "lower-output"}
            }
        }));
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&defaults_raw, SourceLayer::PresetDefault);
        provenance.merge_layer(&file_raw, SourceLayer::File);
        provenance.mark_commands(&merged_raw);
        provenance.matches_document(&resolved);
        let (scope, authority) = Scope::new_root_with_config_source(resolved);
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, provenance);
        let metadata = member_metadata(
            "value",
            "demo.value",
            "demo.value",
            &["demo", "value"],
            SELECTED_ONLY,
            false,
        );
        let selected = scope.config_store().current();
        let evidence = core
            .evidence_for(&selected, &metadata, &[])
            .expect("selected effective proof excludes lower excluded source");
        assert!(evidence[0].source.file);
        assert!(!evidence[0].source.preset_default);
        let origin = core
            .origin_auxiliary(&selected, &metadata)
            .expect("lower selected supplier ignores excluded taint");
        let AuxiliaryInput::Proven { snapshot, .. } = origin else {
            panic!("lower selected value must be proven");
        };
        assert_eq!(
            snapshot.document()["demo"]["value"]["selected"],
            "lower-default"
        );
        assert!(snapshot.document()["demo"]["value"]["excluded"].is_null());

        let tainted_defaults = document(json!({
            "demo": {
                "value": {"selected": "!lower-secret", "excluded": "safe"}
            }
        }));
        let tainted_file = document(json!({
            "demo": {"value": {"selected": "file-selected"}}
        }));
        let mut tainted_merged = ConfigDocument::new();
        crate::merge::merge_document(&mut tainted_merged, tainted_defaults.clone());
        crate::merge::merge_document(&mut tainted_merged, tainted_file.clone());
        let resolved = document(json!({
            "demo": {"value": {"selected": "file-selected", "excluded": "safe"}}
        }));
        let mut tainted_provenance = CandidateProvenance::default();
        tainted_provenance.merge_layer(&tainted_defaults, SourceLayer::PresetDefault);
        tainted_provenance.merge_layer(&tainted_file, SourceLayer::File);
        tainted_provenance.mark_commands(&tainted_merged);
        tainted_provenance.matches_document(&resolved);
        let (scope, authority) = Scope::new_root_with_config_source(resolved);
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, tainted_provenance);
        let selected = scope.config_store().current();
        assert!(
            core.origin_auxiliary(&selected, &metadata).is_none(),
            "tainted selected lower supplier is never skipped"
        );
    }

    #[test]
    fn missing_selected_container_withholds_descendant_conflicts_only() {
        let document = document(json!({
            "llm_providers": {"providers": {"one": {"model": "m"}}}
        }));
        let provider_path = vec![
            "llm_providers".to_string(),
            "providers".to_string(),
            "one".to_string(),
        ];
        let mut conflicted = CandidateProvenance::default();
        conflicted.merge_layer(&document, SourceLayer::File);
        conflicted.record_extension_conflicts(&[
            "llm_providers.providers.one.prompt_cache.explicit_writes".to_string(),
        ]);
        conflicted.matches_document(&document);
        assert!(
            conflicted
                .selected_source_for_segments(&provider_path, &PROMPT_CACHE_SELECTION)
                .is_none(),
            "a conflict on an omitted selected branch must not read as a safe default"
        );

        let mut excluded_conflict = CandidateProvenance::default();
        excluded_conflict.merge_layer(&document, SourceLayer::File);
        excluded_conflict.record_extension_conflicts(&[
            "llm_providers.providers.one.prompt_cache.scope".to_string(),
        ]);
        excluded_conflict.matches_document(&document);
        let proof = excluded_conflict
            .selected_source_for_segments(&provider_path, &PROMPT_CACHE_SELECTION)
            .expect("conflict on an excluded sibling does not affect selected proof");
        assert!(!proof.present);
    }

    #[tokio::test]
    async fn save_refresh_keeps_pending_with_unrelated_unresolved_command() {
        let initial = document(json!({
            "demo": {
                "restart": "active",
                "provider": {"api_key": "resolved-existing"}
            }
        }));
        let (scope, authority) = Scope::new_root_with_config_source(initial.clone());
        let restart_path =
            ConfigPath::new(vec!["demo".to_owned(), "restart".to_owned()]).unwrap();
        scope
            .config_store()
            .declare_restart_required(restart_path)
            .expect("declare restart path");
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let mut active = CandidateProvenance::default();
        active.merge_layer(&initial, SourceLayer::File);
        active.matches_document(&initial);
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, active);

        infer_save_raw_desired_unresolved_command(&core, &scope).await;
    }

    async fn infer_save_raw_desired_unresolved_command(core: &LoaderCore, scope: &Scope) {
        let raw_desired = document(json!({
            "demo": {
                "restart": "pending",
                "provider": {"api_key": "!unrelated-provider-command"}
            }
        }));
        let resolved_desired = document(json!({
            "demo": {
                "restart": "pending",
                "provider": {"api_key": "resolved-existing"}
            }
        }));
        let mut desired_provenance = CandidateProvenance::default();
        desired_provenance.merge_layer(&raw_desired, SourceLayer::File);
        desired_provenance.mark_commands(&raw_desired);
        desired_provenance.matches_document(&raw_desired);
        let outcome = core
            .propose_attested_with_raw_and_resolved(
                scope,
                raw_desired.clone(),
                resolved_desired.clone(),
                desired_provenance,
            )
            .await
            .expect("pending proposal with unrelated command succeeds")
            .0;
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Partial);
        let selected = scope.config_store().current();

        let mut final_provenance = CandidateProvenance::default();
        final_provenance.merge_layer(&raw_desired, SourceLayer::File);
        final_provenance.mark_commands(&raw_desired);
        final_provenance.matches_document(&raw_desired);
        core.update_proof_after_save(&selected, &raw_desired, final_provenance);

        let metadata = single_field_metadata(
            "restart",
            "demo.restart",
            "demo.restart",
            &["demo", "restart"],
            true,
        );
        let pending = core
            .pending_auxiliary(&selected, &metadata, &outcome.pending_paths)
            .expect("unrelated raw command must not discard proven pending");
        let AuxiliaryInput::Proven { snapshot, .. } = pending else {
            panic!("pending desired remains proven after save");
        };
        assert_eq!(snapshot.document()["demo"]["restart"], "pending");
    }

    #[tokio::test]
    async fn origin_selected_path_skips_null_preset_initial_and_uses_preset_defaults() {
        let defaults = document(json!({
            "config_loader": {"path": "preset-defaults.toml"},
            "demo": {"value": "default"}
        }));
        let preset_initial = document(json!({"config_loader": {"path": null}}));
        let selected_path_document = document(json!({
            "config_loader": {"path": "preset-defaults.toml"},
            "demo": {"value": "default"}
        }));
        let overlay = document(json!({"config_loader": {"path": "overlay.toml"}}));
        let mut merged = defaults.clone();
        crate::merge::merge_document(&mut merged, preset_initial.clone());
        crate::merge::merge_document(&mut merged, selected_path_document.clone());
        crate::merge::merge_document(&mut merged, overlay.clone());
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&defaults, SourceLayer::PresetDefault);
        provenance.merge_layer(&preset_initial, SourceLayer::PresetOverride);
        provenance.set_selected_path_source(&selected_path_document, SourceLayer::PresetDefault);
        provenance.merge_layer(&overlay, SourceLayer::TemporaryOverlay);
        provenance.matches_document(&merged);
        let (scope, authority) = Scope::new_root_with_config_source(merged);
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, provenance);
        let registry = BindingRegistry::new();
        crate::bindings::register(&registry, &ConfigResolutionContext::new(None))
            .expect("register config loader owner bindings");
        let graph = registry.verify().expect("verify config loader graph");
        let metadata = graph
            .presentation_metadata_iter()
            .find(|metadata| metadata.key().name() == "config_loader.path")
            .expect("config_loader.path metadata")
            .clone();
        let selected = scope.config_store().current();
        let origin = core
            .origin_auxiliary(&selected, &metadata)
            .expect("lower origin remains proven");
        let AuxiliaryInput::Proven { snapshot, .. } = origin else {
            panic!("lower selected path must be proven");
        };
        assert_eq!(
            snapshot.document()["config_loader"]["path"],
            "preset-defaults.toml"
        );
    }

    #[tokio::test]
    async fn selected_member_ancestor_replacement_supplies_structure_source_and_lower_origin() {
        let defaults = document(json!({
            "demo": {
                "value": {"selected": "lower-selected", "excluded": "lower-excluded"}
            }
        }));
        let variables = vec![(
            "RCODE__DEMO__VALUE".to_string(),
            "{\"excluded\":\"env-excluded\"}".to_string(),
        )];
        let mut merged = defaults.clone();
        let _ = crate::merge::apply_env_overrides_with_assignments(
            &mut merged,
            &variables,
            "RCODE__",
        );
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&defaults, SourceLayer::PresetDefault);
        provenance.apply_environment(&variables, "RCODE__", &merged);
        provenance.mark_commands(&merged);
        provenance.matches_document(&merged);
        let (scope, authority) = Scope::new_root_with_config_source(merged);
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, provenance);
        let metadata = member_metadata(
            "value",
            "demo.value",
            "demo.value",
            &["demo", "value"],
            SELECTED_ONLY,
            false,
        );
        let selected = scope.config_store().current();
        let evidence = core
            .evidence_for(&selected, &metadata, &[])
            .expect("ancestor replacement source is proven for the selected field");
        assert!(evidence[0].source.environment_override);
        assert!(!evidence[0].source.preset_default);
        let origin = core
            .origin_auxiliary(&selected, &metadata)
            .expect("lower selected supplier below ancestor replacement is proven");
        let AuxiliaryInput::Proven { snapshot, .. } = origin else {
            panic!("lower selected value must be proven");
        };
        assert_eq!(
            snapshot.document()["demo"]["value"]["selected"],
            "lower-selected"
        );
    }

    #[tokio::test]
    async fn virtual_files_epoch_advances_on_accepted_unchanged_proposal() {
        use crate::virtual_files::{VirtualFileRouteKind, VirtualFileTokenKind};
        let initial = document(json!({"demo": {"value": "same"}}));
        let (scope, authority) = Scope::new_root_with_config_source(initial.clone());
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let mut active = CandidateProvenance::default();
        active.merge_layer(&initial, SourceLayer::TemporaryOverlay);
        active.matches_document(&initial);
        let core = LoaderCore::new();
        bind_authority(&core, authority);
        install_proof(&core, &scope, active);
        let token = core.virtual_file_token(
            VirtualFileRouteKind::Values,
            "demo.value",
            VirtualFileTokenKind::Readable,
        );
        let mut provenance = CandidateProvenance::default();
        provenance.merge_layer(&initial, SourceLayer::File);
        provenance.matches_document(&initial);
        let outcome = core
            .propose_attested(&scope, initial, provenance)
            .await
            .expect("unchanged proposal succeeds");
        assert_eq!(outcome.status, rcode_core::ConfigReloadStatus::Unchanged);
        let state = super::super::lock(&core.state);
        assert!(!state.virtual_files.verify(
            &crate::virtual_files::VirtualFileTargetKey::Global,
            &token,
            VirtualFileRouteKind::Values,
            "demo.value",
            VirtualFileTokenKind::Readable,
        ));
    }
}
