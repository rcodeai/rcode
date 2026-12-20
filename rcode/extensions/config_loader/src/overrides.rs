//! Owner-scoped extension overrides (`CFG-API-10`, `CQC-API-04`).

use rcode_config_contract::OverrideOp;
use rcode_core::{ConfigDocument, ConfigPath, CoreError, CoreResult};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};

const MAX_PUBLIC_PATH_BYTES: usize = 64 * 1024;
const PUBLIC_PATH_DELIMITER_BYTES: usize = 2;
const PATH_SELECTOR: &[&str] = &["config_loader", "path"];
const ENV_PREFIX_SELECTOR: &[&str] = &["config_loader", "env_prefix"];

#[derive(Clone, Default, PartialEq)]
pub(crate) struct Overrides {
    owners: BTreeMap<String, ConfigDocument>,
}

impl Overrides {
    pub(crate) fn apply(&mut self, owner: &str, ops: Vec<OverrideOp>) -> CoreResult<()> {
        let candidate = self.build_candidate(owner, std::slice::from_ref(&ops))?;
        self.commit_candidate(owner, candidate);
        Ok(())
    }

    /// Applies all staged batches for one owner during a full reload pass. When the owner's
    /// final raw restart subtrees differ from its accepted contribution, the owner's entire
    /// contribution is discarded for this pass and its prior contribution is kept.
    pub(crate) fn apply_repeat_batches(
        &mut self,
        owner: &str,
        batches: &[Vec<OverrideOp>],
        restart_paths: &[ConfigPath],
    ) -> CoreResult<bool> {
        let candidate = self.build_candidate(owner, batches)?;
        if contribution_changes_restart(self.owners.get(owner), &candidate, restart_paths) {
            return Ok(false);
        }
        self.commit_candidate(owner, candidate);
        Ok(true)
    }

    /// Applies one runtime batch atomically; a change at a frozen restart path rejects the
    /// batch without changing the accepted contribution.
    pub(crate) fn apply_runtime(
        &mut self,
        owner: &str,
        ops: Vec<OverrideOp>,
        restart_paths: &[ConfigPath],
    ) -> CoreResult<()> {
        let candidate = self.build_candidate(owner, std::slice::from_ref(&ops))?;
        if contribution_changes_restart(self.owners.get(owner), &candidate, restart_paths) {
            return Err(restart_override_error());
        }
        self.commit_candidate(owner, candidate);
        Ok(())
    }

    fn build_candidate(
        &self,
        owner: &str,
        batches: &[Vec<OverrideOp>],
    ) -> CoreResult<ConfigDocument> {
        let mut candidate = self.owners.get(owner).cloned().unwrap_or_default();
        for ops in batches {
            for op in ops {
                match op {
                    OverrideOp::Set(path, value) => {
                        validate_path(path)?;
                        validate_selector_path(path, Some(value))?;
                        validate_override_value(value)?;
                        set_value_at(&mut candidate, path.segments(), value.clone())?;
                    }
                    OverrideOp::Remove(path) => {
                        validate_path(path)?;
                        validate_selector_path(path, None)?;
                        remove_value_at(&mut candidate, path.segments())?;
                    }
                    OverrideOp::Clear => candidate.clear(),
                }
            }
        }
        Ok(candidate)
    }

    fn commit_candidate(&mut self, owner: &str, candidate: ConfigDocument) {
        if candidate.is_empty() {
            self.owners.remove(owner);
        } else {
            self.owners.insert(owner.to_owned(), candidate);
        }
    }

    pub(crate) fn merge(&self) -> CoreResult<(ConfigDocument, Vec<String>)> {
        let mut usage = PathUsage::default();
        for document in self.owners.values() {
            count_document_paths(document, &mut usage)?;
        }

        let sources = self.owners.values().collect::<Vec<_>>();
        let mut conflicts = BTreeSet::new();
        let document = merge_maps(&sources, &mut Vec::new(), &mut conflicts)?;
        Ok((document, conflicts.into_iter().collect()))
    }
}

#[derive(PartialEq)]
enum RestartSubtree<'a> {
    Absent,
    Blocked { depth: usize, value: &'a Value },
    Value(&'a Value),
}

fn contribution_changes_restart(
    accepted: Option<&ConfigDocument>,
    candidate: &ConfigDocument,
    restart_paths: &[ConfigPath],
) -> bool {
    restart_paths.iter().any(|path| {
        let segments = path.segments();
        let before = restart_subtree_at_path(accepted, segments);
        let after = restart_subtree_at_path(Some(candidate), segments);
        before != after
    })
}

fn restart_subtree_at_path<'a>(
    document: Option<&'a ConfigDocument>,
    segments: &[String],
) -> RestartSubtree<'a> {
    let Some(document) = document else {
        return RestartSubtree::Absent;
    };
    let Some((first, rest)) = segments.split_first() else {
        return RestartSubtree::Absent;
    };
    let Some(mut value) = document.get(first) else {
        return RestartSubtree::Absent;
    };
    for (index, segment) in rest.iter().enumerate() {
        let Some(object) = value.as_object() else {
            return RestartSubtree::Blocked {
                depth: index + 1,
                value,
            };
        };
        let Some(next) = object.get(segment) else {
            return RestartSubtree::Absent;
        };
        value = next;
    }
    RestartSubtree::Value(value)
}

fn restart_override_error() -> CoreError {
    CoreError::Config(
        "extension overrides cannot modify restart-required configuration fields after startup"
            .to_owned(),
    )
}

fn validate_path(path: &ConfigPath) -> CoreResult<()> {
    let segments = path.segments();
    if segments.is_empty() {
        return Err(invalid_override_path());
    }
    for segment in segments {
        key_repr(segment)?;
    }
    Ok(())
}

fn validate_selector_path(path: &ConfigPath, replacement: Option<&Value>) -> CoreResult<()> {
    let segments = path.segments();
    for selector in [PATH_SELECTOR, ENV_PREFIX_SELECTOR] {
        if segments.len() >= selector.len() && path_has_prefix(segments, selector) {
            return Err(reserved_selector_error(selector));
        }
    }

    for selector in [PATH_SELECTOR, ENV_PREFIX_SELECTOR] {
        if segments.len() < selector.len() && path_has_prefix(segments, selector) {
            let Some(replacement) = replacement else {
                return Err(reserved_selector_error(selector));
            };
            let Some(object) = replacement.as_object() else {
                return Err(reserved_ancestor_error());
            };
            if object.contains_key(selector[segments.len()]) {
                return Err(reserved_selector_error(selector));
            }
        }
    }
    Ok(())
}

fn path_has_prefix(segments: &[String], prefix: &[&str]) -> bool {
    segments
        .iter()
        .zip(prefix)
        .all(|(segment, expected)| segment.as_str() == *expected)
}


fn validate_override_value(value: &Value) -> CoreResult<()> {
    match value {
        Value::String(value) if value.starts_with('!') => Err(invalid_override()),
        Value::String(_) | Value::Null | Value::Bool(_) | Value::Number(_) => Ok(()),
        Value::Array(values) => values.iter().try_for_each(validate_data_value),
        Value::Object(values) => {
            for (key, value) in values {
                key_repr(key)?;
                validate_override_value(value)?;
            }
            Ok(())
        }
    }
}

fn validate_data_value(value: &Value) -> CoreResult<()> {
    match value {
        Value::String(value) if value.starts_with('!') => Err(invalid_override()),
        Value::Array(values) => values.iter().try_for_each(validate_data_value),
        Value::Object(values) => values.values().try_for_each(validate_data_value),
        Value::String(_) | Value::Null | Value::Bool(_) | Value::Number(_) => Ok(()),
    }
}

fn set_value_at(
    document: &mut ConfigDocument,
    segments: &[String],
    value: Value,
) -> CoreResult<()> {
    let Some((segment, rest)) = segments.split_first() else {
        return Err(invalid_override());
    };
    if rest.is_empty() {
        document.insert(segment.clone(), value);
        return Ok(());
    }

    let child = document
        .entry(segment.clone())
        .or_insert_with(|| Value::Object(Map::new()));
    let Some(child) = child.as_object_mut() else {
        return Err(invalid_override());
    };
    set_value_at(child, rest, value)
}

fn remove_value_at(document: &mut ConfigDocument, segments: &[String]) -> CoreResult<bool> {
    let Some((segment, rest)) = segments.split_first() else {
        return Err(invalid_override());
    };
    if rest.is_empty() {
        return Ok(document.remove(segment).is_some());
    }

    let Some(child) = document.get_mut(segment) else {
        return Ok(false);
    };
    let Some(child) = child.as_object_mut() else {
        return Err(invalid_override());
    };
    let removed = remove_value_at(child, rest)?;
    let is_empty = child.is_empty();
    if removed && is_empty {
        document.remove(segment);
    }
    Ok(removed)
}

#[derive(Default)]
struct PathUsage {
    bytes: usize,
    paths: usize,
}

impl PathUsage {
    fn add(&mut self, path: &[String]) -> CoreResult<()> {
        let path_bytes = rendered_path_bytes(path)?;
        let delimiter_bytes = if self.paths == 0 {
            0
        } else {
            PUBLIC_PATH_DELIMITER_BYTES
        };
        self.bytes = self
            .bytes
            .checked_add(delimiter_bytes)
            .and_then(|bytes| bytes.checked_add(path_bytes))
            .filter(|bytes| *bytes <= MAX_PUBLIC_PATH_BYTES)
            .ok_or_else(path_limit_error)?;
        self.paths += 1;
        Ok(())
    }
}

fn count_document_paths(document: &ConfigDocument, usage: &mut PathUsage) -> CoreResult<()> {
    fn visit_value(
        value: &Value,
        path: &mut Vec<String>,
        usage: &mut PathUsage,
    ) -> CoreResult<()> {
        let Value::Object(object) = value else {
            return Ok(());
        };
        for (key, value) in object {
            key_repr(key)?;
            path.push(key.clone());
            usage.add(path)?;
            visit_value(value, path, usage)?;
            path.pop();
        }
        Ok(())
    }

    let mut path = Vec::new();
    for (key, value) in document {
        key_repr(key)?;
        path.push(key.clone());
        usage.add(&path)?;
        visit_value(value, &mut path, usage)?;
        path.pop();
    }
    Ok(())
}

fn rendered_path_bytes(path: &[String]) -> CoreResult<usize> {
    let mut bytes = path.len().saturating_sub(1);
    for segment in path {
        bytes = bytes
            .checked_add(key_repr(segment)?.len())
            .ok_or_else(path_limit_error)?;
    }
    Ok(bytes)
}

fn rendered_path(path: &[String]) -> CoreResult<String> {
    let mut rendered = String::new();
    for (index, segment) in path.iter().enumerate() {
        if index > 0 {
            rendered.push('.');
        }
        rendered.push_str(&key_repr(segment)?);
    }
    Ok(rendered)
}

fn key_repr(segment: &str) -> CoreResult<String> {
    if segment.trim().is_empty() || segment.chars().any(char::is_control) {
        return Err(invalid_override_path());
    }
    let representation = toml_edit::Key::new(segment.to_owned()).to_string();
    let parsed = toml_edit::Key::parse(&representation).map_err(|_| invalid_override_path())?;
    let mut parsed = parsed.iter();
    if parsed.next().map(|key| key.get()) != Some(segment) || parsed.next().is_some() {
        return Err(invalid_override_path());
    }
    Ok(representation)
}

fn merge_maps(
    sources: &[&ConfigDocument],
    path: &mut Vec<String>,
    conflicts: &mut BTreeSet<String>,
) -> CoreResult<ConfigDocument> {
    let mut keys = BTreeSet::new();
    for source in sources {
        keys.extend(source.keys().map(String::as_str));
    }

    let mut merged = ConfigDocument::new();
    for key in keys {
        let values = sources
            .iter()
            .filter_map(|source| source.get(key))
            .collect::<Vec<_>>();
        path.push(key.to_owned());
        let value = merge_values(&values, path, conflicts)?;
        path.pop();
        if let Some(value) = value {
            merged.insert(key.to_owned(), value);
        }
    }
    Ok(merged)
}

fn merge_values(
    values: &[&Value],
    path: &mut Vec<String>,
    conflicts: &mut BTreeSet<String>,
) -> CoreResult<Option<Value>> {
    if values.iter().all(|value| value.is_object()) {
        let objects = values
            .iter()
            .map(|value| value.as_object().expect("all values are objects"))
            .collect::<Vec<_>>();
        let has_children = objects.iter().any(|object| !object.is_empty());
        let merged = merge_maps(&objects, path, conflicts)?;
        if has_children && merged.is_empty() {
            return Ok(None);
        }
        return Ok(Some(Value::Object(merged)));
    }

    if values.iter().skip(1).all(|value| *value == values[0]) {
        return Ok(Some(values[0].clone()));
    }

    conflicts.insert(rendered_path(path)?);
    Ok(None)
}

fn invalid_override() -> CoreError {
    CoreError::Config("invalid extension override".to_owned())
}

fn invalid_override_path() -> CoreError {
    CoreError::Config(
        "invalid extension override path: use non-empty public key segments without blank or control characters"
            .to_owned(),
    )
}

fn reserved_selector_error(selector: &[&str]) -> CoreError {
    let message = if selector == PATH_SELECTOR {
        "extension overrides cannot modify config_loader.path; use an approved config path selector"
    } else if selector == ENV_PREFIX_SELECTOR {
        "extension overrides cannot modify config_loader.env_prefix; configure it in TOML or preset configuration"
    } else {
        "invalid extension override path"
    };
    CoreError::Config(message.to_owned())
}

fn reserved_ancestor_error() -> CoreError {
    CoreError::Config(
        "extension overrides cannot replace config_loader with a non-object value; set ordinary child fields and leave config_loader.path and config_loader.env_prefix to their supported sources"
            .to_owned(),
    )
}


fn path_limit_error() -> CoreError {
    CoreError::LimitExceeded {
        resource: "extension override paths".to_owned(),
        limit: MAX_PUBLIC_PATH_BYTES,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn path(segments: &[&str]) -> ConfigPath {
        ConfigPath::new(segments.iter().copied()).expect("valid test path")
    }

    fn set(segments: &[&str], value: Value) -> OverrideOp {
        OverrideOp::Set(path(segments), value)
    }

    #[test]
    fn applies_owner_local_set_remove_and_clear_operations() {
        let mut overrides = Overrides::default();
        overrides
            .apply(
                "first",
                vec![
                    set(&["app", "left"], json!(1)),
                    set(&["app", "right"], json!(2)),
                ],
            )
            .expect("apply first owner");
        overrides
            .apply("second", vec![set(&["app", "other"], json!(3))])
            .expect("apply second owner");

        overrides
            .apply(
                "first",
                vec![
                    OverrideOp::Remove(path(&["app", "left"])),
                    OverrideOp::Remove(path(&["app", "missing"])),
                ],
            )
            .expect("remove first owner path");
        assert_eq!(
            overrides.merge().expect("merge after remove").0,
            json!({"app": {"other": 3, "right": 2}})
                .as_object()
                .expect("object")
                .clone()
        );

        overrides
            .apply("first", vec![OverrideOp::Clear])
            .expect("clear first owner");
        assert_eq!(
            overrides.merge().expect("merge after clear").0,
            json!({"app": {"other": 3}})
                .as_object()
                .expect("object")
                .clone()
        );
    }

    #[test]
    fn merges_independent_siblings_and_reports_sorted_conflicts() {
        let mut overrides = Overrides::default();
        overrides
            .apply(
                "a",
                vec![set(
                    &["app"],
                    json!({
                        "shared": 7,
                        "disagree": 1,
                        "branch": {"left": true},
                        "shape": {"child": 1},
                        "array": [1, 2]
                    }),
                )],
            )
            .expect("apply owner a");
        overrides
            .apply(
                "b",
                vec![set(
                    &["app"],
                    json!({
                        "shared": 7,
                        "disagree": 2,
                        "branch": {"right": true},
                        "shape": 9,
                        "array": [2, 1]
                    }),
                )],
            )
            .expect("apply owner b");
        overrides
            .apply("c", vec![set(&["app", "disagree"], json!(1))])
            .expect("apply owner c");

        let (document, conflicts) = overrides.merge().expect("merge overrides");
        assert_eq!(conflicts, ["app.array", "app.disagree", "app.shape"]);
        assert_eq!(
            document,
            json!({
                "app": {
                    "shared": 7,
                    "branch": {"left": true, "right": true}
                }
            })
            .as_object()
            .expect("object")
            .clone()
        );
    }

    #[test]
    fn withdrawing_an_owner_restores_another_contribution() {
        let mut overrides = Overrides::default();
        overrides
            .apply("a", vec![set(&["app", "value"], json!(1))])
            .expect("apply owner a");
        overrides
            .apply("b", vec![set(&["app", "value"], json!(2))])
            .expect("apply owner b");
        assert_eq!(
            overrides.merge().expect("conflicting merge").1,
            ["app.value"]
        );

        overrides
            .apply("b", vec![OverrideOp::Clear])
            .expect("withdraw owner b");
        let (document, conflicts) = overrides.merge().expect("merge after withdrawal");
        assert!(conflicts.is_empty());
        assert_eq!(
            document,
            json!({"app": {"value": 1}})
                .as_object()
                .expect("object")
                .clone()
        );
    }

    #[test]
    fn failed_batches_leave_the_candidate_unchanged() {
        let mut overrides = Overrides::default();
        overrides
            .apply("owner", vec![set(&["app"], json!(1))])
            .expect("apply initial value");
        let before = overrides.merge().expect("initial merge");

        assert!(overrides
            .apply(
                "owner",
                vec![
                    set(&["new", "value"], json!(2)),
                    set(&["app", "child"], json!(3)),
                ],
            )
            .is_err());
        assert_eq!(overrides.merge().expect("merge after rejection"), before);

        assert!(overrides
            .apply(
                "owner",
                vec![
                    set(&["new", "value"], json!(2)),
                    set(&["config_loader", "path"], json!("other.toml")),
                ],
            )
            .is_err());
        assert_eq!(overrides.merge().expect("merge after selector rejection"), before);
    }

    #[test]
    fn rejects_executable_values_and_malformed_public_keys() {
        let mut overrides = Overrides::default();
        assert!(overrides
            .apply(
                "owner",
                vec![set(
                    &["app"],
                    json!({"nested": ["safe", {"command": "!execute"}]}),
                )],
            )
            .is_err());
        assert!(overrides
            .apply("owner", vec![set(&["app", "\n"], json!(1))])
            .is_err());
        assert!(overrides
            .apply("owner", vec![set(&["app", "   "], json!(1))])
            .is_err());
        assert_eq!(overrides.merge().expect("empty merge"), (ConfigDocument::new(), Vec::new()));
    }

    #[test]
    fn protects_reserved_selector_keys_but_allows_safe_config_loader_children() {
        let mut overrides = Overrides::default();
        overrides
            .apply(
                "owner",
                vec![
                    set(
                        &["config_loader"],
                        json!({
                            "watch_enabled": false,
                            "extension_setting": {"path": "ordinary"}
                        }),
                    ),
                    set(&["config_loader", "extension_setting", "path"], json!("nested")),
                ],
            )
            .expect("ordinary config_loader children are allowed");
        let before = overrides.merge().expect("merge safe children");

        let path_error = overrides
            .apply(
                "owner",
                vec![set(&["config_loader", "path"], json!("private-path-value"))],
            )
            .expect_err("the selected file path is reserved")
            .to_string();
        assert!(path_error.contains("config_loader.path"));
        assert!(path_error.contains("selector"));
        assert!(!path_error.contains("private-path-value"));

        let prefix_error = overrides
            .apply(
                "owner",
                vec![set(
                    &["config_loader", "env_prefix"],
                    json!("private-prefix-value"),
                )],
            )
            .expect_err("the environment prefix is reserved")
            .to_string();
        assert!(prefix_error.contains("config_loader.env_prefix"));
        assert!(prefix_error.contains("TOML or preset configuration"));
        assert!(!prefix_error.contains("private-prefix-value"));

        for operation in [
            set(&["config_loader"], json!(false)),
            set(
                &["config_loader"],
                json!({"watch_enabled": true, "path": "private-path-value"}),
            ),
            set(
                &["config_loader"],
                json!({"env_prefix": "private-prefix-value"}),
            ),
            set(&["config_loader", "env_prefix", "nested"], json!(1)),
            OverrideOp::Remove(path(&["config_loader"])),
            OverrideOp::Remove(path(&["config_loader", "path"])),
        ] {
            assert!(overrides.apply("owner", vec![operation]).is_err());
        }

        assert_eq!(overrides.merge().expect("merge after rejected writes"), before);
    }

    #[test]
    fn rejects_invalid_paths_without_rendering_path_or_value() {
        let mut overrides = Overrides::default();
        let error = overrides
            .apply(
                "owner",
                vec![set(
                    &["app", "\nprivate-path"],
                    json!("private-value"),
                )],
            )
            .expect_err("control characters are not public path segments")
            .to_string();
        assert!(error.contains("invalid extension override path"));
        assert!(error.contains("public key segments"));
        assert!(!error.contains("private-path"));
        assert!(!error.contains("private-value"));
    }

    #[test]
    fn rejects_an_invalid_operation_even_when_later_cleared() {
        let mut overrides = Overrides::default();
        assert!(overrides
            .apply(
                "owner",
                vec![
                    set(&["config_loader", "env_prefix"], json!("private-value")),
                    OverrideOp::Clear,
                ],
            )
            .is_err());
        assert_eq!(overrides.merge().expect("empty merge"), (ConfigDocument::new(), Vec::new()));
    }


    #[test]
    fn enforces_the_aggregate_public_path_limit_during_merge() {
        let mut overrides = Overrides::default();
        let segment = "x".repeat((MAX_PUBLIC_PATH_BYTES - PUBLIC_PATH_DELIMITER_BYTES) / 2);
        let shared_path = ConfigPath::new([segment.as_str()]).expect("long path");
        overrides
            .apply(
                "first",
                vec![OverrideOp::Set(shared_path.clone(), json!(1))],
            )
            .expect("first source fits");
        overrides
            .apply("second", vec![OverrideOp::Set(shared_path, json!(1))])
            .expect("second source completes the exact boundary");

        let at_limit = overrides.merge().expect("two sources fit exactly including separator");
        overrides
            .apply("third", vec![set(&["x"], json!(1))])
            .expect("staging does not enforce the aggregate cap early");
        assert!(matches!(
            overrides.merge(),
            Err(CoreError::LimitExceeded { .. })
        ));

        overrides
            .apply("third", vec![OverrideOp::Clear])
            .expect("clear the over-limit contribution");
        assert_eq!(overrides.merge().expect("merge back at path limit"), at_limit);

        let transient_path = "y".repeat(MAX_PUBLIC_PATH_BYTES + 1);
        let transient = ConfigPath::new([transient_path.as_str()]).expect("transient long path");
        overrides
            .apply("transient", vec![OverrideOp::Set(transient.clone(), json!(1))])
            .expect("staging allows an over-limit intermediate layer");
        overrides
            .apply("transient", vec![OverrideOp::Remove(transient)])
            .expect("remove the over-limit intermediate path");
        assert_eq!(overrides.merge().expect("final staged layer fits"), at_limit);
    }

    #[test]
    fn runtime_restart_changes_reject_atomically_and_preserve_contribution() {
        let restart = path(&["demo", "restart"]);
        let mut overrides = Overrides::default();
        overrides
            .apply(
                "owner",
                vec![
                    set(&["demo", "restart"], json!("active")),
                    set(&["demo", "hot"], json!("before")),
                ],
            )
            .expect("accept initial owner contribution");
        let before = overrides.merge().expect("merge initial contribution");
        let paths = [restart.clone()];

        assert!(overrides
            .apply_runtime(
                "owner",
                vec![set(&["demo", "restart"], json!("pending"))],
                &paths,
            )
            .is_err());
        assert!(overrides
            .apply_runtime(
                "owner",
                vec![OverrideOp::Remove(restart.clone())],
                &paths,
            )
            .is_err());
        assert!(overrides
            .apply_runtime("owner", vec![OverrideOp::Clear], &paths)
            .is_err());
        assert!(overrides
            .apply_runtime("owner", vec![set(&["demo"], json!("leaf"))], &paths)
            .is_err());
        assert_eq!(overrides.merge().expect("rejected batches change nothing"), before);

        overrides
            .apply_runtime("owner", vec![set(&["demo", "hot"], json!("after"))], &paths)
            .expect("hot runtime change remains admissible");
        let merged = overrides.merge().expect("merge hot contribution").0;
        assert_eq!(merged["demo"]["hot"], json!("after"));
        assert_eq!(merged["demo"]["restart"], json!("active"));
    }

    #[test]
    fn repeat_preparation_discards_only_violating_owner_after_final_comparison() {
        let restart = path(&["demo", "restart"]);
        let paths = [restart.clone()];
        let mut overrides = Overrides::default();
        overrides
            .apply(
                "recovering_owner",
                vec![
                    set(&["demo", "restart"], json!("active")),
                    set(&["demo", "hot"], json!("before")),
                ],
            )
            .expect("accept recovering owner");
        overrides
            .apply(
                "violating_owner",
                vec![
                    set(&["demo", "conflict"], json!("left")),
                    set(&["demo", "other_restart"], json!("kept")),
                ],
            )
            .expect("accept violating owner baseline");

        assert!(overrides
            .apply_repeat_batches(
                "recovering_owner",
                &[
                    vec![set(&["demo", "restart"], json!("temporary"))],
                    vec![
                        set(&["demo", "restart"], json!("active")),
                        set(&["demo", "hot"], json!("after")),
                    ],
                ],
                &paths,
            )
            .expect("final raw restart subtree matches accepted contribution"));
        assert!(!overrides
            .apply_repeat_batches(
                "violating_owner",
                &[vec![
                    set(&["demo", "conflict"], json!("changed")),
                    set(&["demo", "restart"], json!("pending")),
                ]],
                &[restart],
            )
            .expect("restart violation discards only this pass contribution"));

        let document = overrides.merge().expect("merge accepted contributions").0;
        assert_eq!(document["demo"]["hot"], json!("after"));
        assert_eq!(document["demo"]["conflict"], json!("left"));
        assert_eq!(document["demo"]["other_restart"], json!("kept"));
        assert_eq!(
            document["demo"]["restart"],
            json!("active"),
            "discarding violating owner must not mask another owner's restart field"
        );
    }

    #[test]
    fn restart_comparison_allows_unrelated_sibling_changes_and_rejects_subtree_removal() {
        let restart = path(&["demo", "restart"]);
        let mut overrides = Overrides::default();
        overrides
            .apply(
                "owner",
                vec![set(
                    &["demo"],
                    json!({"restart": "active", "sibling": "old"}),
                )],
            )
            .expect("accept object contribution");

        assert!(overrides
            .apply_repeat_batches(
                "owner",
                &[vec![set(
                    &["demo"],
                    json!({"restart": "active", "sibling": "new"}),
                )]],
                &[restart.clone()],
            )
            .expect("unrelated sibling can change when restart subtree is unchanged"));
        assert_eq!(
            overrides.merge().expect("merge refreshed sibling").0["demo"]["sibling"],
            json!("new")
        );

        assert!(!overrides
            .apply_repeat_batches(
                "owner",
                &[vec![set(
                    &["demo"],
                    json!({"sibling": "replacement"}),
                )]],
                &[restart],
            )
            .expect("ancestor replacement removing restart subtree is a violation"));
        assert_eq!(
            overrides.merge().expect("retain prior contribution").0["demo"]["restart"],
            json!("active")
        );
    }

    #[test]
    fn restart_comparison_distinguishes_absent_from_blocked_ancestors_and_changed_blockers() {
        let restart = path(&["demo", "restart"]);
        let paths = [restart];
        let mut overrides = Overrides::default();
        overrides
            .apply("blocked_owner", vec![set(&["demo"], json!("scalar"))])
            .expect("accept blocked ancestor contribution");
        overrides
            .apply("absent_owner", vec![set(&["other"], json!("kept"))])
            .expect("accept contribution without restart path or ancestor");
        let baseline = overrides.merge().expect("merge baseline").0;

        for change in [
            set(&["demo"], json!("changed-blocker")),
            set(&["demo"], json!(["array-blocker"])),
            set(&["demo"], json!({"sibling": "removed-blocker"})),
            OverrideOp::Remove(path(&["demo"])),
            OverrideOp::Clear,
        ] {
            assert!(
                overrides
                    .apply_runtime("blocked_owner", vec![change], &paths)
                    .is_err(),
                "runtime change must not bypass a changed or removed blocked ancestor"
            );
            assert_eq!(
                overrides.merge().expect("rejected runtime keeps baseline").0,
                baseline
            );
        }
        assert!(overrides
            .apply_runtime(
                "absent_owner",
                vec![set(&["demo"], json!("introduced-blocker"))],
                &paths,
            )
            .is_err());
        assert_eq!(
            overrides.merge().expect("rejected runtime keeps absent owner").0,
            baseline
        );

        assert!(overrides
            .apply_runtime(
                "absent_owner",
                vec![set(&["other"], json!("updated"))],
                &paths,
            )
            .is_ok());
        let (updated, _) = overrides
            .merge()
            .expect("merge absent-owner hot update");
        assert_eq!(updated["other"], json!("updated"));
        assert_eq!(updated["demo"], json!("scalar"));

        assert!(!overrides
            .apply_repeat_batches(
                "blocked_owner",
                &[vec![set(&["demo"], json!(["repeat-array"]))]],
                &paths,
            )
            .expect("repeat changed blocker is a restart violation"));
        assert!(!overrides
            .apply_repeat_batches(
                "absent_owner",
                &[vec![set(&["demo"], json!("repeat-scalar"))]],
                &paths,
            )
            .expect("repeat absent-to-blocked ancestor change is a restart violation"));
        let (retained, _) = overrides
            .merge()
            .expect("violating repeats keep prior contributions");
        assert_eq!(retained["demo"], json!("scalar"));
        assert_eq!(retained["other"], json!("updated"));
    }
}
