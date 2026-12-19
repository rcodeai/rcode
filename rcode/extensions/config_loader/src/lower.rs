//! Loader-side projection of raw lower configuration sources (`CQC-API-04`).
//!
//! This module only projects already-captured documents and environment inputs. It performs no
//! I/O, schema resolution, or command evaluation.

use super::{merge, SelectedPath, BOOTSTRAP_PATH_ENV, NAMESPACE};
use super::merge::EnvironmentSample;
use rcode_config_contract::{ConfigLayer, LowerConfig, LowerSource};
use rcode_core::{ConfigDocument, ConfigPath, ConfigValue};
use serde_json::{Map, Value};
use std::collections::BTreeMap;
use std::sync::Arc;

type Provenance = BTreeMap<ConfigPath, LowerSource>;

/// Builds the immutable raw view shared with source writers and retained for accepted reads.
pub(super) fn project(
    preset_defaults: Option<Arc<ConfigDocument>>,
    toml: Option<Arc<ConfigDocument>>,
    preset_initial: Option<Arc<ConfigDocument>>,
    environment: Option<&EnvironmentLayer>,
    selected_path: Option<&SelectedPath>,
) -> Arc<LowerConfig> {
    let mut merged = ConfigDocument::new();
    let mut origins = OriginTree::new();

    if let Some(document) = preset_defaults.as_deref() {
        merge_layer(&mut merged, document, ConfigLayer::PresetDefaults, &mut origins);
    }
    if let Some(document) = toml.as_deref() {
        merge_layer(&mut merged, document, ConfigLayer::Toml, &mut origins);
    }
    if let Some(document) = preset_initial.as_deref() {
        merge_layer(&mut merged, document, ConfigLayer::PresetInitial, &mut origins);
    }
    if let Some(environment) = environment {
        apply_environment(&mut merged, environment, &mut origins);
    }
    write_selected_path(&mut merged, selected_path, &mut origins);

    let mut provenance = Provenance::new();
    collect_provenance(&merged, &origins, &mut Vec::new(), &mut provenance);

    Arc::new(LowerConfig::new(
        preset_defaults,
        toml,
        preset_initial,
        environment.map(|layer| Arc::clone(&layer.document)),
        Arc::new(merged),
        Arc::new(provenance),
    ))
}

/// One parsed structured environment layer, shared by candidate assembly and lower projection.
#[derive(Clone)]
pub(super) struct EnvironmentLayer {
    document: Arc<ConfigDocument>,
    assignments: Arc<[Vec<String>]>,
}

impl EnvironmentLayer {
    pub(super) fn from_sample(sample: &EnvironmentSample, env_prefix: &str) -> Self {
        let variables: Vec<_> = sample
            .variables()
            .iter()
            .filter(|(name, _)| name != BOOTSTRAP_PATH_ENV)
            .cloned()
            .collect();
        let mut document = ConfigDocument::new();
        let assignments = merge::apply_env_overrides_with_assignments(
            &mut document,
            &variables,
            env_prefix,
        );
        Self {
            document: Arc::new(document),
            assignments: Arc::from(assignments),
        }
    }

    pub(super) fn document(&self) -> &ConfigDocument {
        &self.document
    }

    pub(super) fn assignments(&self) -> &[Vec<String>] {
        &self.assignments
    }

    pub(super) fn apply_to(&self, candidate: &mut ConfigDocument) {
        apply_environment_values(candidate, &self.document, &self.assignments);
    }
}

#[derive(Clone)]
struct OriginNode {
    /// Source declarations are used only if the final object is empty.
    source: LowerSource,
    children: BTreeMap<String, OriginNode>,
}

impl OriginNode {
    fn from_value(value: &ConfigValue, source: LowerSource) -> Self {
        let children = match value {
            Value::Object(object) => object
                .iter()
                .map(|(key, value)| (key.clone(), Self::from_value(value, source)))
                .collect(),
            _ => BTreeMap::new(),
        };
        Self { source, children }
    }
}

type OriginTree = BTreeMap<String, OriginNode>;

fn merge_layer(
    target: &mut ConfigDocument,
    overlay: &ConfigDocument,
    layer: ConfigLayer,
    origins: &mut OriginTree,
) {
    let source = LowerSource::Layer(layer);
    for (key, overlay_value) in overlay {
        if let Some(target_value) = target.get_mut(key) {
            let target_origin = origins.get_mut(key).expect("origin tree matches document");
            merge_value(target_value, target_origin, overlay_value, source);
        } else {
            target.insert(key.clone(), overlay_value.clone());
            origins.insert(key.clone(), OriginNode::from_value(overlay_value, source));
        }
    }
}

fn merge_value(
    target: &mut ConfigValue,
    target_origin: &mut OriginNode,
    overlay: &ConfigValue,
    source: LowerSource,
) {
    match (target, overlay) {
        (Value::Object(target_object), Value::Object(overlay_object)) => {
            target_origin.source = combine_sources(target_origin.source, source);
            merge_layer(
                target_object,
                overlay_object,
                match source {
                    LowerSource::Layer(layer) => layer,
                    _ => unreachable!("source layers use Layer provenance"),
                },
                &mut target_origin.children,
            );
        }
        (target, overlay) => {
            *target = overlay.clone();
            *target_origin = OriginNode::from_value(overlay, source);
        }
    }
}

fn apply_environment(
    target: &mut ConfigDocument,
    environment: &EnvironmentLayer,
    origins: &mut OriginTree,
) {
    let source = LowerSource::Layer(ConfigLayer::Environment);
    for assignment in environment.assignments() {
        let Some(value) = value_at_path(environment.document(), assignment) else {
            continue;
        };
        set_environment_value(target, origins, assignment, value, source);
    }
}

fn apply_environment_values(
    target: &mut ConfigDocument,
    environment: &ConfigDocument,
    assignments: &[Vec<String>],
) {
    for assignment in assignments {
        let Some(value) = value_at_path(environment, assignment) else {
            continue;
        };
        set_document_value(target, assignment, value);
    }
}

fn set_document_value(
    target: &mut ConfigDocument,
    segments: &[String],
    value: &ConfigValue,
) {
    let Some((segment, rest)) = segments.split_first() else {
        return;
    };
    if rest.is_empty() {
        target.insert(segment.clone(), value.clone());
        return;
    }
    let child = target
        .entry(segment.clone())
        .or_insert_with(|| Value::Object(Map::new()));
    if !child.is_object() {
        *child = Value::Object(Map::new());
    }
    if let Some(object) = child.as_object_mut() {
        set_document_value(object, rest, value);
    }
}

fn set_environment_value(
    target: &mut ConfigDocument,
    origins: &mut OriginTree,
    segments: &[String],
    value: &ConfigValue,
    source: LowerSource,
) {
    let Some((segment, rest)) = segments.split_first() else {
        return;
    };
    if rest.is_empty() {
        target.insert(segment.clone(), value.clone());
        origins.insert(segment.clone(), OriginNode::from_value(value, source));
        return;
    }

    let child = target
        .entry(segment.clone())
        .or_insert_with(|| Value::Object(Map::new()));
    let child_origin = origins
        .entry(segment.clone())
        .or_insert_with(|| OriginNode::from_value(child, source));
    if !child.is_object() {
        *child = Value::Object(Map::new());
        *child_origin = OriginNode::from_value(child, source);
    } else {
        child_origin.source = combine_sources(child_origin.source, source);
    }
    let object = child.as_object_mut().expect("environment parent is an object");
    set_environment_value(
        object,
        &mut child_origin.children,
        rest,
        value,
        source,
    );
}

fn write_selected_path(
    document: &mut ConfigDocument,
    selected_path: Option<&SelectedPath>,
    origins: &mut OriginTree,
) {
    match selected_path {
        Some(selected_path) => {
            let value = Value::String(super::path_string(selected_path.raw.as_path()));
            match document.get_mut(NAMESPACE) {
                Some(Value::Object(section)) => {
                    section.insert("path".to_string(), value.clone());
                    let section_origin = origins
                        .get_mut(NAMESPACE)
                        .expect("origin tree matches document");
                    section_origin.source =
                        combine_sources(section_origin.source, LowerSource::Bootstrap);
                    section_origin.children.insert(
                        "path".to_string(),
                        OriginNode::from_value(&value, LowerSource::Bootstrap),
                    );
                }
                Some(_) => {}
                None => {
                    let mut section = ConfigDocument::new();
                    section.insert("path".to_string(), value);
                    let section_value = Value::Object(section);
                    origins.insert(
                        NAMESPACE.to_string(),
                        OriginNode::from_value(&section_value, LowerSource::Bootstrap),
                    );
                    document.insert(NAMESPACE.to_string(), section_value);
                }
            }
        }
        None => {
            if let Some(Value::Object(section)) = document.get_mut(NAMESPACE) {
                section.remove("path");
                if let Some(origin) = origins.get_mut(NAMESPACE) {
                    origin.children.remove("path");
                }
            }
        }
    }
}

fn value_at_path<'a>(document: &'a ConfigDocument, segments: &[String]) -> Option<&'a ConfigValue> {
    let (first, rest) = segments.split_first()?;
    let mut value = document.get(first)?;
    for segment in rest {
        value = value.as_object()?.get(segment)?;
    }
    Some(value)
}

fn collect_provenance(
    document: &ConfigDocument,
    origins: &OriginTree,
    path: &mut Vec<String>,
    provenance: &mut Provenance,
) {
    for (key, value) in document {
        path.push(key.clone());
        let origin = origins.get(key).expect("origin tree matches document");
        collect_value_origin(value, origin, path, provenance);
        path.pop();
    }
}

fn collect_value_origin(
    value: &ConfigValue,
    origin: &OriginNode,
    path: &mut Vec<String>,
    provenance: &mut Provenance,
) -> LowerSource {
    let source = match value {
        Value::Object(object) if !object.is_empty() => {
            let mut source = None;
            for (key, child_value) in object {
                path.push(key.clone());
                let child_origin = origin
                    .children
                    .get(key)
                    .expect("origin tree matches document");
                let child_source =
                    collect_value_origin(child_value, child_origin, path, provenance);
                path.pop();
                source = Some(source.map_or(child_source, |source| {
                    combine_sources(source, child_source)
                }));
            }
            source.unwrap_or(origin.source)
        }
        Value::Object(_) => origin.source,
        _ => origin.source,
    };
    insert_origin(provenance, path, source);
    source
}

fn insert_origin(provenance: &mut Provenance, path: &[String], source: LowerSource) {
    if let Some(path) = config_path(path) {
        provenance.insert(path, source);
    }
}

fn config_path(path: &[String]) -> Option<ConfigPath> {
    ConfigPath::new(path.iter().map(String::as_str)).ok()
}

fn combine_sources(left: LowerSource, right: LowerSource) -> LowerSource {
    if left == right {
        left
    } else {
        LowerSource::Mixed
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn document(value: Value) -> ConfigDocument {
        value.as_object().expect("test document is an object").clone()
    }

    fn path(segments: &[&str]) -> ConfigPath {
        ConfigPath::new(segments.iter().copied()).expect("valid test path")
    }

    #[test]
    fn merges_objects_replaces_subtrees_and_keeps_empty_table_origins() {
        let defaults = Arc::new(document(json!({
            "app": {
                "kept": 1,
                "replaced": { "old": true },
                "items": [1, 2],
                "empty": { "preserved": true },
                "command": "!echo raw"
            },
            "empty_default": {},
            "empty_mixed": {}
        })));
        let toml = Arc::new(document(json!({
            "app": {
                "replaced": "new",
                "items": [3],
                "empty": {}
            },
            "empty_mixed": {}
        })));

        let lower = project(
            Some(Arc::clone(&defaults)),
            Some(Arc::clone(&toml)),
            None,
            None,
            None,
        );

        assert_eq!(
            lower.merged(&path(&["app", "kept"])),
            Some((&json!(1), LowerSource::Layer(ConfigLayer::PresetDefaults)))
        );
        assert_eq!(
            lower.merged(&path(&["app", "replaced"])),
            Some((&json!("new"), LowerSource::Layer(ConfigLayer::Toml)))
        );
        assert_eq!(lower.merged(&path(&["app", "replaced", "old"])), None);
        assert_eq!(
            lower.merged(&path(&["app", "items"])),
            Some((&json!([3]), LowerSource::Layer(ConfigLayer::Toml)))
        );
        assert_eq!(
            lower.merged(&path(&["app", "empty"])),
            Some((
                &json!({ "preserved": true }),
                LowerSource::Layer(ConfigLayer::PresetDefaults)
            ))
        );
        assert_eq!(
            lower.merged(&path(&["app"])).map(|(_, source)| source),
            Some(LowerSource::Mixed)
        );
        assert_eq!(
            lower.merged(&path(&["empty_default"])).map(|(_, source)| source),
            Some(LowerSource::Layer(ConfigLayer::PresetDefaults))
        );
        assert_eq!(
            lower.merged(&path(&["empty_mixed"])).map(|(_, source)| source),
            Some(LowerSource::Mixed)
        );
        assert_eq!(
            lower.merged(&path(&["app", "command"])),
            Some((
                &json!("!echo raw"),
                LowerSource::Layer(ConfigLayer::PresetDefaults)
            ))
        );
        assert_eq!(
            lower.layer(ConfigLayer::Toml, &path(&["app", "empty"])),
            Some(&json!({}))
        );
    }

    #[test]
    fn container_provenance_uses_only_surviving_children() {
        let defaults = Arc::new(document(json!({ "app": { "value": 1 } })));
        let toml = Arc::new(document(json!({ "app": { "value": 2 } })));
        let lower = project(Some(defaults), Some(toml), None, None, None);

        assert_eq!(
            lower.merged(&path(&["app", "value"])),
            Some((&json!(2), LowerSource::Layer(ConfigLayer::Toml)))
        );
        assert_eq!(
            lower.merged(&path(&["app"])).map(|(_, source)| source),
            Some(LowerSource::Layer(ConfigLayer::Toml))
        );
    }

    #[test]
    fn environment_assignments_replace_subtrees_and_selected_path_is_bootstrap() {
        let preset_initial = Arc::new(document(json!({
            "config_loader": { "path": "preset.toml" },
            "service": {
                "object": { "old": true },
                "array": [1],
                "retained": 7
            }
        })));
        let environment_sample = EnvironmentSample::new(
            vec![
                ("RCODE__CONFIG_LOADER__PATH".to_string(), "\"ignored.toml\"".to_string()),
                ("RCODE__SERVICE__OBJECT".to_string(), "{\"new\":true}".to_string()),
                ("RCODE__SERVICE__ARRAY".to_string(), "[2]".to_string()),
                ("RCODE__SERVICE__EMPTY".to_string(), "{}".to_string()),
            ],
            Vec::new(),
        );
        let environment = EnvironmentLayer::from_sample(&environment_sample, "RCODE__");
        let selected_path = SelectedPath {
            raw: std::path::Path::new("selected.toml").to_path_buf(),
            resolved: std::path::Path::new("/resolved/selected.toml").to_path_buf(),
        };

        let lower = project(
            None,
            None,
            Some(Arc::clone(&preset_initial)),
            Some(&environment),
            Some(&selected_path),
        );
        let mut candidate = (*preset_initial).clone();
        environment.apply_to(&mut candidate);

        assert_eq!(candidate["service"]["object"], json!({ "new": true }));
        assert_eq!(candidate["service"]["array"], json!([2]));
        assert_eq!(
            lower.layer(ConfigLayer::PresetInitial, &path(&["config_loader", "path"])),
            Some(&json!("preset.toml"))
        );
        assert_eq!(
            lower.layer(ConfigLayer::Environment, &path(&["config_loader", "path"])),
            None
        );
        assert_eq!(
            lower.merged(&path(&["config_loader", "path"])),
            Some((&json!("selected.toml"), LowerSource::Bootstrap))
        );
        assert_eq!(
            lower.merged(&path(&["service", "object"])),
            Some((
                &json!({ "new": true }),
                LowerSource::Layer(ConfigLayer::Environment)
            ))
        );
        assert_eq!(lower.merged(&path(&["service", "object", "old"])), None);
        assert_eq!(
            lower.merged(&path(&["service", "array"])),
            Some((&json!([2]), LowerSource::Layer(ConfigLayer::Environment)))
        );
        assert_eq!(
            lower.merged(&path(&["service", "retained"])),
            Some((&json!(7), LowerSource::Layer(ConfigLayer::PresetInitial)))
        );
        assert_eq!(
            lower.merged(&path(&["service"])).map(|(_, source)| source),
            Some(LowerSource::Mixed)
        );
    }

    #[test]
    fn absent_selected_path_removes_raw_path_but_retains_empty_table() {
        let preset_initial = Arc::new(document(json!({
            "config_loader": { "path": "preset.toml" }
        })));
        let lower = project(None, None, Some(preset_initial), None, None);

        assert_eq!(lower.merged(&path(&["config_loader", "path"])), None);
        assert_eq!(
            lower.merged(&path(&["config_loader"])),
            Some((&json!({}), LowerSource::Layer(ConfigLayer::PresetInitial)))
        );
    }
}

