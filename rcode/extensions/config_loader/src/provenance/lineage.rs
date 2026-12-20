//! Private raw-layer lineage for accepted presentation provenance.
//!
//! Layer documents are captured during candidate assembly (pre-command resolution) and replayed
//! on demand to construct the next-lower supplying view for `origin`. Inspection never reads
//! sources or executes commands.

use super::{
    has_any_flag, lookup, mark_command_values, merge_object, remove_path, set_path,
    FieldSourceEvidence, Lookup, SourceFlags, SourceKind, SourceLayer, SourceNode, NAMESPACE,
};
use rcode_config_contract::DeclaredField;
use rcode_core::ConfigDocument;
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[derive(Clone)]
pub(super) struct LayerRecord {
    pub(super) layer: SourceLayer,
    pub(super) document: Arc<ConfigDocument>,
    pub(super) mode: LayerMode,
}

#[derive(Clone)]
pub(super) enum LayerMode {
    DeepMerge,
    Environment { assignments: Arc<[Vec<String>]> },
    SelectedPath { present: bool },
}

impl LayerRecord {
    pub(super) fn deep_merge(layer: SourceLayer, document: &ConfigDocument) -> Self {
        Self {
            layer,
            document: Arc::new(document.clone()),
            mode: LayerMode::DeepMerge,
        }
    }

    pub(super) fn environment(
        layer: SourceLayer,
        document: ConfigDocument,
        assignments: Vec<Vec<String>>,
    ) -> Self {
        Self {
            layer,
            document: Arc::new(document),
            mode: LayerMode::Environment {
                assignments: Arc::from(assignments),
            },
        }
    }

    pub(super) fn selected_path(layer: SourceLayer, document: ConfigDocument, present: bool) -> Self {
        Self {
            layer,
            document: Arc::new(document),
            mode: LayerMode::SelectedPath { present },
        }
    }
}

/// One reconstructed lower view: its candidate document and the exact source tree from the same
/// replay, including environment ancestor replacement removing lower leaves.
pub(super) struct LowerReplay {
    pub(super) document: ConfigDocument,
    root: BTreeMap<String, SourceNode>,
}

impl LowerReplay {
    /// Builds complete closure evidence from the reconstructed replay tree.
    pub(super) fn field_sources(
        &self,
        fields: &[DeclaredField],
    ) -> Option<Vec<FieldSourceEvidence>> {
        let mut evidence = Vec::with_capacity(fields.len());
        for field in fields {
            let segments: Vec<String> = field
                .path()
                .segments()
                .iter()
                .map(|segment| (*segment).to_string())
                .collect();
            let source = self.source_for_segments(&segments)?;
            evidence.push(FieldSourceEvidence {
                path: *field.path(),
                source,
            });
        }
        Some(evidence)
    }

    fn source_for_segments(&self, segments: &[String]) -> Option<SourceFlags> {
        match lookup(&self.root, segments) {
            Lookup::Found(node) => {
                let flags = node.aggregate_flags();
                has_any_flag(flags).then_some(flags)
            }
            Lookup::Missing => Some(SourceFlags {
                built_in_default: true,
                ..SourceFlags::default()
            }),
            Lookup::Blocked => None,
        }
    }
}

/// Replays strictly lower layers and reconstructs their source tree with exact assembly semantics.
pub(super) fn replay_lower(layers: &[LayerRecord], cutoff: SourceLayer) -> LowerReplay {
    let mut records: Vec<&LayerRecord> = layers
        .iter()
        .filter(|record| record.layer.rank() < cutoff.rank())
        .collect();
    records.sort_by_key(|record| record.layer.rank());
    let mut document = ConfigDocument::new();
    let mut root = BTreeMap::new();
    for record in records {
        match &record.mode {
            LayerMode::DeepMerge => {
                merge_document_ref(&mut document, &record.document);
                merge_object(&mut root, record.document.as_ref(), record.layer);
            }
            LayerMode::Environment { assignments } => {
                for assignment in assignments.iter() {
                    if let Some(value) = value_at_path(&record.document, assignment) {
                        set_value_replacing(&mut document, assignment, value);
                    }
                }
                for path in assignments.iter() {
                    for length in 1..path.len() {
                        let ancestor = &path[..length];
                        let blocked = match lookup(&root, ancestor) {
                            Lookup::Blocked => true,
                            Lookup::Found(node) => {
                                !matches!(&node.kind, SourceKind::Object(_))
                            }
                            Lookup::Missing => false,
                        };
                        if blocked {
                            if let Some(value) = value_at_path(&document, ancestor) {
                                set_path(
                                    &mut root,
                                    ancestor,
                                    SourceNode::from_value(value, SourceLayer::Environment),
                                );
                            }
                            break;
                        }
                    }
                    if let Some(value) = value_at_path(&document, path) {
                        set_path(
                            &mut root,
                            path,
                            SourceNode::from_value(value, SourceLayer::Environment),
                        );
                    }
                }
            }
            LayerMode::SelectedPath { present } => {
                let value = if *present {
                    value_at_path(&record.document, &selectors_path())
                } else {
                    None
                };
                write_selected_path_value(&mut document, value);
                sync_selected_path_source(&mut root, &document, record.layer);
            }
        }
    }
    LowerReplay { document, root }
}

fn sync_selected_path_source(
    root: &mut BTreeMap<String, SourceNode>,
    document: &ConfigDocument,
    layer: SourceLayer,
) {
    let Some(section) = document.get(NAMESPACE).and_then(Value::as_object) else {
        return;
    };
    match section.get("path") {
        Some(path_value) => {
            let path = vec![NAMESPACE.to_string(), "path".to_string()];
            set_path(root, &path, SourceNode::from_value(path_value, layer));
        }
        None => remove_path(root, &[NAMESPACE, "path"]),
    }
}

/// Returns the union of raw executable string paths in one document (pure scan, no execution).
pub(super) fn collect_taint(document: &ConfigDocument) -> BTreeSet<Vec<String>> {
    let mut tainted = BTreeSet::new();
    for (key, value) in document {
        let mut path = vec![key.clone()];
        mark_command_values(value, &mut path, &mut tainted);
        path.clear();
    }
    tainted
}

/// Replaces exact raw command paths in a resolved desired document with a non-disclosable marker.
pub(super) fn sanitize_tainted_document(
    document: &mut ConfigDocument,
    tainted: &BTreeSet<Vec<String>>,
) {
    for (key, value) in document.iter_mut() {
        let mut path = vec![key.clone()];
        sanitize_tainted_value(value, &mut path, tainted);
    }
}

fn sanitize_tainted_value(
    value: &mut Value,
    path: &mut Vec<String>,
    tainted: &BTreeSet<Vec<String>>,
) {
    if tainted.contains(path.as_slice()) {
        *value = Value::Null;
        return;
    }
    match value {
        Value::Object(object) => {
            for (key, value) in object.iter_mut() {
                path.push(key.clone());
                sanitize_tainted_value(value, path, tainted);
                path.pop();
            }
        }
        Value::Array(array) => {
            for (index, value) in array.iter_mut().enumerate() {
                path.push(index.to_string());
                sanitize_tainted_value(value, path, tainted);
                path.pop();
            }
        }
        _ => {}
    }
}

/// Sanitizes a replayed lower view: replaces raw command leaves and resolves escaped literals.
pub(super) fn sanitize_lower_document(
    document: &mut ConfigDocument,
    tainted: &BTreeSet<Vec<String>>,
) {
    for (key, value) in document.iter_mut() {
        let mut path = vec![key.clone()];
        sanitize_lower_value(value, &mut path, tainted);
    }
}

fn sanitize_lower_value(
    value: &mut Value,
    path: &mut Vec<String>,
    tainted: &BTreeSet<Vec<String>>,
) {
    if tainted.contains(path.as_slice()) {
        *value = Value::Null;
        return;
    }
    match value {
        Value::Object(object) => {
            for (key, value) in object.iter_mut() {
                path.push(key.clone());
                sanitize_lower_value(value, path, tainted);
                path.pop();
            }
        }
        Value::Array(array) => {
            for (index, value) in array.iter_mut().enumerate() {
                path.push(index.to_string());
                sanitize_lower_value(value, path, tainted);
                path.pop();
            }
        }
        Value::String(text) => {
            if !is_selector_path(path) && text.starts_with("\\!") {
                text.remove(0);
            }
        }
        _ => {}
    }
}

fn is_selector_path(path: &[String]) -> bool {
    path.len() == 2
        && path[0] == NAMESPACE
        && matches!(path[1].as_str(), "path" | "env_prefix")
}

pub(super) fn value_at_path<'a>(
    document: &'a ConfigDocument,
    segments: &[String],
) -> Option<&'a Value> {
    let (first, rest) = segments.split_first()?;
    let mut value = document.get(first)?;
    for segment in rest {
        value = value.as_object()?.get(segment)?;
    }
    Some(value)
}

fn selectors_path() -> Vec<String> {
    vec![NAMESPACE.to_string(), "path".to_string()]
}

fn merge_document_ref(target: &mut ConfigDocument, overlay: &ConfigDocument) {
    for (key, overlay_value) in overlay {
        match target.get_mut(key) {
            Some(target_value) => merge_value_ref(target_value, overlay_value),
            None => {
                target.insert(key.clone(), overlay_value.clone());
            }
        }
    }
}

fn merge_value_ref(target: &mut Value, overlay: &Value) {
    match (target, overlay) {
        (Value::Object(target), Value::Object(overlay)) => {
            for (key, value) in overlay {
                match target.get_mut(key) {
                    Some(target_value) => merge_value_ref(target_value, value),
                    None => {
                        target.insert(key.clone(), value.clone());
                    }
                }
            }
        }
        (target, overlay) => *target = overlay.clone(),
    }
}

fn set_value_replacing(
    document: &mut ConfigDocument,
    segments: &[String],
    value: &Value,
) {
    let Some((segment, rest)) = segments.split_first() else {
        return;
    };
    if rest.is_empty() {
        document.insert(segment.clone(), value.clone());
        return;
    }
    let child = document
        .entry(segment.clone())
        .or_insert_with(|| Value::Object(Map::new()));
    if !child.is_object() {
        *child = Value::Object(Map::new());
    }
    if let Some(object) = child.as_object_mut() {
        set_value_replacing(object, rest, value);
    }
}

fn write_selected_path_value(document: &mut ConfigDocument, value: Option<&Value>) {
    let section = match document.get_mut(NAMESPACE) {
        Some(Value::Object(section)) => section,
        Some(_) => return,
        None => {
            let Some(value) = value else {
                return;
            };
            let mut section = ConfigDocument::new();
            section.insert("path".to_string(), value.clone());
            document.insert(NAMESPACE.to_string(), Value::Object(section));
            return;
        }
    };
    match value {
        Some(value) => {
            section.insert("path".to_string(), value.clone());
        }
        None => {
            section.remove("path");
        }
    }
}
