use super::{LoaderCore, NAMESPACE};
use rcode_config_contract::{
    FieldSourceEvidence, OverrideHint, PresentationMetadata, SourceFlags,
};
use rcode_core::{ConfigDocument, ConfigPath, ConfigSnapshot, CoreResult, Scope};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;


#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SourceLayer {
    BuiltInDefault,
    PresetDefault,
    File,
    PresetOverride,
    Environment,
    ExtensionOverride,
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
            Self::ExtensionOverride => flags.extension_override = true,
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
#[derive(Clone)]
pub(super) struct CandidateProvenance {
    root: BTreeMap<String, SourceNode>,
    tainted: BTreeSet<Vec<String>>,
    withheld: BTreeSet<Vec<String>>,
    extension_override_present: bool,
    complete: bool,
}

impl Default for CandidateProvenance {
    fn default() -> Self {
        Self {
            root: BTreeMap::new(),
            tainted: BTreeSet::new(),
            withheld: BTreeSet::new(),
            extension_override_present: false,
            complete: true,
        }
    }
}

impl CandidateProvenance {
    /// Deep-merges one object layer using `merge::merge_document` precedence (`CFG-API-02`).
    pub(super) fn merge_layer(&mut self, document: &ConfigDocument, layer: SourceLayer) {
        merge_object(&mut self.root, document, layer);
    }
    pub(super) fn mark_extension_override_present(&mut self) {
        self.extension_override_present = true;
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
        for (key, value) in document {
            path.push(key.clone());
            mark_command_values(value, &mut path, &mut self.tainted);
            path.clear();
        }
    }

    pub(super) fn withhold_pending_paths(&mut self, paths: &[ConfigPath]) {
        self.withheld
            .extend(paths.iter().map(|path| path.segments().to_vec()));
    }
    /// Carries the proven active source tree into restart-reverted paths when the receipt
    /// identifies the same active snapshot. These paths remain withheld from presentation.
    fn retain_pending_sources(&mut self, active: &Self, paths: &[ConfigPath]) {
        if !self.complete || !active.complete {
            return;
        }
        for path in paths {
            let segments = path.segments();
            self.tainted
                .retain(|tainted| !paths_intersect(tainted, segments));
            self.tainted.extend(
                active
                    .tainted
                    .iter()
                    .filter(|tainted| paths_intersect(tainted, segments))
                    .cloned(),
            );
            match lookup(&active.root, segments) {
                Lookup::Found(node) => set_path(&mut self.root, segments, node.clone()),
                Lookup::Missing => remove_path(
                    &mut self.root,
                    &segments.iter().map(String::as_str).collect::<Vec<_>>(),
                ),
                Lookup::Blocked => {}
            }
        }
    }
    /// Removes unproven desired-source nodes from paths reverted by Core.
    fn discard_pending_paths(&mut self, paths: &[ConfigPath]) {
        for path in paths {
            let segments = path.segments();
            self.tainted
                .retain(|tainted| !paths_intersect(tainted, segments));
            remove_path(
                &mut self.root,
                &segments.iter().map(String::as_str).collect::<Vec<_>>(),
            );
        }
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
        Some(
            self.extension_override_present
                || flags.preset_override
                || flags.environment_override
                || flags.extension_override
                || flags.temporary_overlay,
        )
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


impl LoaderCore {

    /// Uses exact snapshot identity and rejects evidence intersecting Core's admitted pending set.
    pub(super) fn evidence_for(
        &self,
        selected: &Arc<ConfigSnapshot>,
        metadata: &PresentationMetadata,
        pending_paths: &[ConfigPath],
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
            if pending_paths
                .iter()
                .any(|pending| paths_intersect(&path, pending.segments()))
            {
                return None;
            }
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

    /// Associates source evidence only with Core's exact successful proposal receipt.
    pub(super) async fn propose_attested(
        &self,
        scope: &Scope,
        candidate: ConfigDocument,
        mut provenance: CandidateProvenance,
    ) -> CoreResult<rcode_core::ConfigReloadOutcome> {
        let store = scope.config_store();
        let active_snapshot = store.current();
        let result = store
            .propose_reload_with_snapshot(scope, candidate)
            .await;
        if let Ok((outcome, snapshot)) = &result {
            let participation =
                SnapshotParticipation::from_provenance(Arc::clone(snapshot), &provenance);
            let mut state = super::lock(&self.state);
            if !outcome.pending_paths.is_empty() {
                if let Some(active) = state
                    .proof
                    .as_ref()
                    .filter(|proof| Arc::ptr_eq(&proof.snapshot, &active_snapshot))
                {
                    provenance.retain_pending_sources(
                        &active.provenance,
                        &outcome.pending_paths,
                    );
                } else {
                    provenance.discard_pending_paths(&outcome.pending_paths);
                }
                provenance.withhold_pending_paths(&outcome.pending_paths);
            }
            state.participation = Some(participation);
            state.proof = Some(SnapshotProof::new(Arc::clone(snapshot), provenance));
        }
        result.map(|(outcome, _)| outcome)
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
    target.built_in_default |= source.built_in_default;
    target.preset_default |= source.preset_default;
    target.file |= source.file;
    target.preset_override |= source.preset_override;
    target.environment_override |= source.environment_override;
    target.extension_override |= source.extension_override;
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
        || flags.extension_override
        || flags.temporary_overlay
        || flags.session_override
        || flags.agent_override
}

#[cfg(test)]
mod tests {
    use super::{
        CandidateProvenance, LoaderCore, Lookup, SnapshotParticipation, SnapshotProof, SourceLayer,
        SourceNode,
    };
    use rcode_core::{ConfigDocument, ConfigPath, ConfigSnapshot, ConfigStore, Scope};
    use serde_json::{json, Value};
    use std::sync::Arc;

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
        let scope = Scope::new_root(initial.clone());
        scope
            .config_store()
            .freeze_startup()
            .expect("freeze test config store");
        let mut active = CandidateProvenance::default();
        active.merge_layer(&initial, SourceLayer::TemporaryOverlay);
        active.matches_document(&initial);
        let core = LoaderCore::new();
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
    async fn pending_only_receipt_retains_active_source_but_withholds_pending_path() {
        let initial = document(json!({"demo": {"restart": "active"}}));
        let scope = Scope::new_root(initial.clone());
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
        assert!(source(&proof.provenance, &["demo", "restart"]).is_none());
        assert_eq!(
            state
                .participation
                .as_ref()
                .expect("participation remains separate from field proof")
                .hint_for(&current),
            rcode_config_contract::OverrideHint::Present
        );
    }

    #[tokio::test]
    async fn partial_receipt_updates_unpending_sources_and_withholds_restart_path() {
        let initial = document(json!({"demo": {"restart": "active", "hot": "before"}}));
        let scope = Scope::new_root(initial.clone());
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
        assert!(source(&proof.provenance, &["demo", "restart"]).is_none());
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
        let scope = Scope::new_root(initial.clone());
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
        let prior_snapshot = install_proof(&core, &scope, active);

        let external = document(json!({"demo": {"restart": "active", "hot": "external"}}));
        let external_outcome = scope
            .config_store()
            .propose_reload(&scope, external.clone())
            .await
            .expect("unattributed Core proposal succeeds");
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
