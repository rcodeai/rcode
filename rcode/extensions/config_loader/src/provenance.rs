use super::{LoaderCore, NAMESPACE};
use rcode_config_contract::{
    FieldSourceEvidence, OverrideHint, PresentationMetadata, SourceFlags,
};
use rcode_core::{ConfigDocument, ConfigPath, ConfigSnapshot, CoreResult, Scope};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

const PROVENANCE_OBSERVER_ID: &str = "config_loader.provenance";

tokio::task_local! {
    static PROPOSAL_RECEIPT: Arc<Mutex<ReceiptSlot>>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SourceLayer {
    BuiltInDefault,
    PresetDefault,
    File,
    PresetOverride,
    Environment,
    TemporaryOverlay,
}

impl SourceLayer {
    fn flags(self) -> SourceFlags {
        let mut flags = SourceFlags::default();
        match self {
            Self::BuiltInDefault => flags.built_in_default = true,
            Self::PresetDefault => flags.preset_default = true,
            Self::File => flags.file = true,
            Self::PresetOverride => flags.preset_override = true,
            Self::Environment => flags.environment_override = true,
            Self::TemporaryOverlay => flags.temporary_overlay = true,
        }
        flags
    }
}

#[derive(Clone)]
struct SourceNode {
    flags: SourceFlags,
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
        Self { flags: SourceFlags::default(), kind: SourceKind::Object(BTreeMap::new()) }
    }

    fn from_value(value: &Value, layer: SourceLayer) -> Self {
        match value {
            Value::Object(object) if object.is_empty() => {
                Self { flags: layer.flags(), kind: SourceKind::Object(BTreeMap::new()) }
            }
            Value::Object(object) => Self {
                flags: SourceFlags::default(),
                kind: SourceKind::Object(
                    object
                        .iter()
                        .map(|(key, value)| (key.clone(), Self::from_value(value, layer)))
                        .collect(),
                ),
            },
            Value::Array(array) => Self {
                flags: layer.flags(),
                kind: SourceKind::Array(
                    array.iter().map(|value| Self::from_value(value, layer)).collect(),
                ),
            },
            _ => Self { flags: layer.flags(), kind: SourceKind::Scalar },
        }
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
pub(super) struct CandidateProvenance {
    root: BTreeMap<String, SourceNode>,
    tainted: BTreeSet<Vec<String>>,
    withheld: BTreeSet<Vec<String>>,
    complete: bool,
}

impl Default for CandidateProvenance {
    fn default() -> Self {
        Self {
            root: BTreeMap::new(),
            tainted: BTreeSet::new(),
            withheld: BTreeSet::new(),
            complete: true,
        }
    }
}

impl CandidateProvenance {
    /// Deep-merges one object layer using `merge::merge_document` precedence (`CFG-API-02`).
    pub(super) fn merge_layer(&mut self, document: &ConfigDocument, layer: SourceLayer) {
        merge_object(&mut self.root, document, layer);
    }

    /// Labels environment assignments on the exact already-merged document shape.
    pub(super) fn apply_environment(
        &mut self,
        variables: &[(String, String)],
        prefix: &str,
        document: &ConfigDocument,
    ) {
        let mut assignments = environment_assignments(variables, prefix);
        assignments.sort();
        assignments.dedup();
        for path in assignments {
            for length in 1..path.len() {
                let ancestor = &path[..length];
                let blocked = match lookup(&self.root, ancestor) {
                    Lookup::Blocked => true,
                    Lookup::Found(node) => !matches!(&node.kind, SourceKind::Object(_)),
                    Lookup::Missing => false,
                };
                if blocked {
                    if let Some(value) = value_at_path(document, ancestor) {
                        set_path(
                            &mut self.root,
                            ancestor,
                            SourceNode::from_value(value, SourceLayer::Environment),
                        );
                    }
                    break;
                }
            }
            if let Some(value) = value_at_path(document, &path) {
                set_path(
                    &mut self.root,
                    &path,
                    SourceNode::from_value(value, SourceLayer::Environment),
                );
            }
        }
    }

    /// Mirrors `write_selected_path` after the write without retaining the selected path text.
    pub(super) fn set_selected_path_source(
        &mut self,
        document: &ConfigDocument,
        layer: SourceLayer,
    ) {
        let Some(section) = document.get("config_loader") else {
            return;
        };
        let Some(section) = section.as_object() else {
            return;
        };
        let Some(path_value) = section.get("path") else {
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
                SourceNode { flags: SourceFlags::default(), kind: SourceKind::Object(children) },
            );
            return;
        };
        section.insert("path".to_string(), SourceNode::from_value(path_value, layer));
    }

    /// Marks the strings the existing resolver executes before substitution (`CFG-ACC-16`).
    pub(super) fn mark_commands(&mut self, document: &ConfigDocument) {
        let mut path = Vec::new();
        let mut rendered = String::new();
        for (key, value) in document {
            path.push(key.clone());
            rendered.push_str(key);
            mark_command_values(value, &mut path, &mut rendered, &mut self.tainted);
            rendered.clear();
            path.clear();
        }
    }

    pub(super) fn withhold_pending_paths(&mut self, paths: &[ConfigPath]) {
        self.withheld
            .extend(paths.iter().map(|path| path.segments().to_vec()));
    }

    pub(super) fn matches_document(&mut self, document: &ConfigDocument) {
        self.complete = self.root.len() == document.len()
            && self.root.iter().all(|(key, node)| {
                document
                    .get(key)
                    .is_some_and(|value| node.matches_value_shape(value))
            });
    }

    fn source_for_segments(&self, path: &[String]) -> Option<SourceFlags> {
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

    fn path_is_unsafe(&self, path: &[String]) -> bool {
        self.tainted
            .iter()
            .chain(&self.withheld)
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
        Some(flags.preset_override || flags.environment_override || flags.temporary_overlay)
    }
}

pub(super) struct SnapshotProof {
    snapshot: Arc<ConfigSnapshot>,
    provenance: CandidateProvenance,
}

impl SnapshotProof {
    pub(super) fn new(snapshot: Arc<ConfigSnapshot>, provenance: CandidateProvenance) -> Self {
        Self { snapshot, provenance }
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

struct ReceiptSlot {
    identity: Arc<()>,
    snapshot: Option<Arc<ConfigSnapshot>>,
}

impl ReceiptSlot {
    fn new(identity: Arc<()>) -> Self {
        Self { identity, snapshot: None }
    }
}

fn stage_receipt(
    identity: &Arc<()>,
    current: Arc<ConfigSnapshot>,
    effective: &ConfigSnapshot,
) {
    if !std::ptr::eq(current.as_ref(), effective) {
        return;
    }
    let _ = PROPOSAL_RECEIPT.try_with(|slot| {
        let mut slot = super::lock(slot);
        if Arc::ptr_eq(&slot.identity, identity) {
            slot.snapshot = Some(current);
        }
    });
}

impl LoaderCore {
    pub(super) fn register_receipt_observer(&self, scope: &Scope) -> CoreResult<()> {
        let active = scope.config_store().subscribe();
        let identity = Arc::clone(&self.provenance_receipt);
        scope.config_store().register_observer(PROVENANCE_OBSERVER_ID, move |_current, effective| {
            let current = {
                let snapshot = active.borrow();
                Arc::clone(&*snapshot)
            };
            stage_receipt(&identity, current, effective);
        })
    }

    /// Uses only exact frozen snapshot identity and the complete requested closure (`CQC-API-02`).
    pub(super) fn evidence_for(
        &self,
        selected: &Arc<ConfigSnapshot>,
        metadata: &PresentationMetadata,
    ) -> Option<Vec<FieldSourceEvidence>> {
        let state = super::lock(&self.state);
        if !state.scope.as_ref()?.config_store().is_startup_frozen() {
            return None;
        }
        let proof = state.proof.as_ref()?;
        if !Arc::ptr_eq(&proof.snapshot, selected) {
            return None;
        }
        let mut evidence = Vec::with_capacity(metadata.field_closure().len());
        for field in metadata.field_closure() {
            let path = field.path().segments().iter().map(|part| (*part).to_string()).collect::<Vec<_>>();
            let source = proof.provenance.source_for_segments(&path)?;
            evidence.push(FieldSourceEvidence { path: *field.path(), source });
        }
        Some(evidence)
    }

    pub(super) fn update_participation_after_save(
        &self,
        selected: &Arc<ConfigSnapshot>,
        provenance: &CandidateProvenance,
    ) {
        let mut state = super::lock(&self.state);
        if !state
            .scope
            .as_ref()
            .is_some_and(|scope| scope.config_store().is_startup_frozen())
        {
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
        if known_identity {
            state.participation = Some(SnapshotParticipation::from_provenance(
                Arc::clone(selected),
                provenance,
            ));
        }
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

    /// Promotes only an inline observer receipt staged for this exact successful proposal.
    pub(super) async fn propose_attested(
        &self,
        scope: &Scope,
        candidate: ConfigDocument,
        mut provenance: CandidateProvenance,
    ) -> CoreResult<rcode_core::ConfigReloadOutcome> {
        let slot = Arc::new(Mutex::new(ReceiptSlot::new(Arc::clone(
            &self.provenance_receipt,
        ))));
        let result = PROPOSAL_RECEIPT
            .scope(
                Arc::clone(&slot),
                scope.config_store().propose_reload(scope, candidate),
            )
            .await;
        if let Ok(outcome) = &result {
            let receipt = super::lock(&slot).snapshot.take();
            if let Some(snapshot) = receipt {
                provenance.withhold_pending_paths(&outcome.pending_paths);
                let participation = SnapshotParticipation::from_provenance(
                    Arc::clone(&snapshot),
                    &provenance,
                );
                let mut state = super::lock(&self.state);
                state.proof = Some(SnapshotProof::new(snapshot, provenance));
                state.participation = Some(participation);
            } else {
                let current = scope.config_store().current();
                let mut state = super::lock(&self.state);
                let known_identity = state
                    .participation
                    .as_ref()
                    .is_some_and(|participation| {
                        Arc::ptr_eq(&participation.snapshot, &current)
                    })
                    || state
                        .proof
                        .as_ref()
                        .is_some_and(|proof| Arc::ptr_eq(&proof.snapshot, &current));
                if known_identity {
                    provenance.withhold_pending_paths(&outcome.pending_paths);
                    state.participation = Some(SnapshotParticipation::from_provenance(
                        Arc::clone(&current),
                        &provenance,
                    ));
                }
                if state
                    .proof
                    .as_ref()
                    .is_some_and(|proof| !Arc::ptr_eq(&proof.snapshot, &current))
                {
                    state.proof = None;
                }
            }
        }
        result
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
                    *existing = SourceNode::from_value(value, layer);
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
    rendered: &mut String,
    tainted: &mut BTreeSet<Vec<String>>,
) {
    if matches!(rendered.as_str(), "config_loader.path" | "config_loader.env_prefix") {
        return;
    }
    match value {
        Value::Object(object) => {
            for (key, value) in object {
                let rendered_length = rendered.len();
                rendered.push('.');
                rendered.push_str(key);
                path.push(key.clone());
                mark_command_values(value, path, rendered, tainted);
                path.pop();
                rendered.truncate(rendered_length);
            }
        }
        Value::Array(array) => {
            for (index, value) in array.iter().enumerate() {
                let rendered_length = rendered.len();
                rendered.push_str(&format!("[{index}]"));
                path.push(index.to_string());
                mark_command_values(value, path, rendered, tainted);
                path.pop();
                rendered.truncate(rendered_length);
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
    target.built_in_default |= source.built_in_default;
    target.preset_default |= source.preset_default;
    target.file |= source.file;
    target.preset_override |= source.preset_override;
    target.environment_override |= source.environment_override;
    target.temporary_overlay |= source.temporary_overlay;
    target.session_override |= source.session_override;
    target.agent_override |= source.agent_override;
}

fn has_any_flag(flags: SourceFlags) -> bool {
    flags.built_in_default
        || flags.preset_default
        || flags.file
        || flags.preset_override
        || flags.environment_override
        || flags.temporary_overlay
        || flags.session_override
        || flags.agent_override
}

#[cfg(test)]
mod tests {
    use super::{
        CandidateProvenance, ReceiptSlot, SnapshotParticipation, SourceLayer, SourceNode,
        PROPOSAL_RECEIPT,
    };
    use rcode_core::{ConfigDocument, ConfigStore};
    use serde_json::{json, Value};
    use std::sync::{Arc, Mutex};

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
    fn records_actual_layer_precedence_and_missing_defaults() {
        let defaults = document(json!({"demo": {"value": "default", "default_only": true}}));
        let file = document(json!({"demo": {"value": "file", "file_only": true}}));
        let preset = document(json!({"demo": {"value": "preset", "preset_only": true}}));
        let variables = vec![("RCODE__DEMO__VALUE".to_string(), "\"environment\"".to_string())];
        let mut merged = ConfigDocument::new();
        crate::merge::merge_document(&mut merged, defaults.clone());
        crate::merge::merge_document(&mut merged, file.clone());
        crate::merge::merge_document(&mut merged, preset.clone());
        crate::merge::apply_env_overrides(&mut merged, &variables, "RCODE__");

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
        crate::merge::apply_env_overrides(&mut merged, &variables, "RCODE__");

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
            "config_loader": {"path": "!not-executed", "env_prefix": "!also-not-executed"}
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
    }

    #[tokio::test]
    async fn receipt_requires_matching_invocation_and_snapshot_identity() {
        let store = ConfigStore::new(ConfigDocument::new());
        let other_store = ConfigStore::new(ConfigDocument::new());
        let current = store.current();
        let same_version_and_document = other_store.current();
        let identity = Arc::new(());
        let wrong_identity = Arc::new(());
        let slot = Arc::new(Mutex::new(ReceiptSlot::new(Arc::clone(&wrong_identity))));

        PROPOSAL_RECEIPT
            .scope(Arc::clone(&slot), async {
                super::stage_receipt(&identity, Arc::clone(&current), current.as_ref());
            })
            .await;
        assert!(slot.lock().unwrap().snapshot.is_none());

        let slot = Arc::new(Mutex::new(ReceiptSlot::new(Arc::clone(&identity))));
        PROPOSAL_RECEIPT
            .scope(Arc::clone(&slot), async {
                super::stage_receipt(
                    &identity,
                    Arc::clone(&current),
                    same_version_and_document.as_ref(),
                );
            })
            .await;
        assert!(slot.lock().unwrap().snapshot.is_none());

        let slot = Arc::new(Mutex::new(ReceiptSlot::new(Arc::clone(&identity))));
        PROPOSAL_RECEIPT
            .scope(Arc::clone(&slot), async {
                super::stage_receipt(&identity, Arc::clone(&current), current.as_ref());
            })
            .await;
        let receipt = slot.lock().unwrap().snapshot.take().expect("exact snapshot receipt");
        assert!(Arc::ptr_eq(&receipt, &current));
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
}
