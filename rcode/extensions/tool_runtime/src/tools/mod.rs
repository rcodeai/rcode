//! Built-in filesystem, shell, and subagent tools.
//!
//! Spec: TOOL-API-04, TOOL-EXC-02, TOOL-EXC-03, TOOL-EXC-04

mod bgtask;
mod checked_io;
mod dynamic;
mod edit;
mod shell;
pub(crate) mod fs;
mod render;
mod subagent;

pub(crate) use bgtask::{
    BgtaskGetTool, BgtaskListTool, BgtaskStopTool, BgtaskWaitTool, BGTASK_GET_TOOL_NAME,
    BGTASK_LIST_TOOL_NAME, BGTASK_STOP_TOOL_NAME, BGTASK_WAIT_TOOL_NAME,
};
pub(crate) use dynamic::DynamicToolBridge;
pub(crate) use edit::{EditState, EditTool};
pub(crate) use shell::{ShellTool, CALL_ID_ARGUMENT};
pub(crate) use fs::{ReadFileTool, WriteFileTool};
pub(crate) use render::{
    additions_only_diff_markdown, fenced_literal_markdown, read_extra_clipped,
};
pub(crate) use subagent::{
    ResumeSubagentTool, SpawnCustomSubagentTool, SpawnSubagentTool, SubagentLimits,
};

use crate::config::EditMode;
use crate::policy;
use rcode_core::CoreResult;
use rcode_protocol::{ParamType, ParameterSpec};
use serde_json::{json, Map, Value};
use std::cell::RefCell;
use std::future::Future;
use std::path::PathBuf;

tokio::task_local! {
    static VISITED_PATHS: RefCell<Vec<PathBuf>>;
}

/// Runs `future` with a fresh invocation-scoped visited-path collector, returning its output and
/// the deduplicated checked canonical local paths recorded during execution. If `future` is
/// dropped (for example on timeout or cancellation), its scoped collector is discarded with it.
///
/// Spec: TOOL-API-03, PROTO-API-03
pub(crate) async fn with_visited_collector<F: Future>(future: F) -> (F::Output, Vec<PathBuf>) {
    VISITED_PATHS
        .scope(RefCell::new(Vec::new()), async {
            let output = future.await;
            let paths = VISITED_PATHS.with(|paths| paths.borrow().clone());
            (output, paths)
        })
        .await
}

/// Records an executor-checked canonical local target path on the active invocation collector,
/// deduplicated in insertion order. Silently does nothing outside a collector scope.
pub(crate) fn record_visited_path(path: PathBuf) {
    let _ = VISITED_PATHS.try_with(|paths| {
        let mut paths = paths.borrow_mut();
        if !paths.contains(&path) {
            paths.push(path);
        }
    });
}

/// Internal-only invocation argument carrying the edit mode pinned at tool resolution for bound
/// `read`/`edit` calls. It never appears in provider schemas, hooks, or model-facing calls.
pub(crate) const EDIT_MODE_ARGUMENT: &str = "__rcode_edit_mode";

/// Removes and parses the internal invocation-pinned edit mode argument when present.
pub(crate) fn take_edit_mode_argument(
    arguments: &mut Map<String, Value>,
) -> CoreResult<Option<EditMode>> {
    match arguments.remove(EDIT_MODE_ARGUMENT) {
        None => Ok(None),
        Some(Value::String(text)) => EditMode::parse(&text)
            .map(Some)
            .ok_or_else(|| policy::tool_error("invalid internal edit mode argument")),
        Some(_) => Err(policy::tool_error(
            "internal edit mode argument must be a string",
        )),
    }
}

pub(crate) fn parameter(
    name: &str,
    description: &str,
    param_type: ParamType,
    required: bool,
    default: Option<Value>,
) -> ParameterSpec {
    ParameterSpec {
        name: name.to_string(),
        description: description.to_string(),
        param_type,
        required,
        default,
    }
}

/// Builds the raw schema from built-in parameter metadata; built-in arrays contain strings.
pub(crate) fn raw_schema_from_parameters(parameters: &[ParameterSpec]) -> Value {
    let mut properties = Map::with_capacity(parameters.len());
    let mut required = Vec::new();
    for parameter in parameters {
        let mut schema = Map::with_capacity(4);
        let json_type = match &parameter.param_type {
            ParamType::String => "string",
            ParamType::Integer => "integer",
            ParamType::Number => "number",
            ParamType::Boolean => "boolean",
            ParamType::Array => "array",
            ParamType::Object => "object",
        };
        schema.insert("type".to_string(), Value::String(json_type.to_string()));
        schema.insert(
            "description".to_string(),
            Value::String(parameter.description.clone()),
        );
        if matches!(&parameter.param_type, ParamType::Array) {
            schema.insert("items".to_string(), json!({ "type": "string" }));
        }
        if let Some(default) = &parameter.default {
            schema.insert("default".to_string(), default.clone());
        }
        properties.insert(parameter.name.clone(), Value::Object(schema));
        if parameter.required {
            required.push(Value::String(parameter.name.clone()));
        }
    }
    let mut schema = Map::with_capacity(4);
    schema.insert("type".to_string(), Value::String("object".to_string()));
    schema.insert("properties".to_string(), Value::Object(properties));
    schema.insert("required".to_string(), Value::Array(required));
    schema.insert("additionalProperties".to_string(), Value::Bool(false));
    Value::Object(schema)
}

pub(crate) fn string_argument<'a>(
    arguments: &'a Map<String, Value>,
    name: &str,
) -> CoreResult<&'a str> {
    match arguments.get(name) {
        Some(Value::String(value)) => Ok(value),
        Some(_) => Err(policy::tool_error(format!(
            "parameter '{name}' must be a string"
        ))),
        None => Err(policy::tool_error(format!(
            "missing required parameter '{name}'"
        ))),
    }
}

pub(crate) fn optional_string_argument<'a>(
    arguments: &'a Map<String, Value>,
    name: &str,
) -> CoreResult<Option<&'a str>> {
    match arguments.get(name) {
        Some(Value::String(value)) => Ok(Some(value)),
        Some(Value::Null) | None => Ok(None),
        Some(_) => Err(policy::tool_error(format!(
            "parameter '{name}' must be a string"
        ))),
    }
}

pub(crate) fn bool_argument(
    arguments: &Map<String, Value>,
    name: &str,
) -> CoreResult<bool> {
    match arguments.get(name) {
        Some(Value::Bool(value)) => Ok(*value),
        Some(_) => Err(policy::tool_error(format!(
            "parameter '{name}' must be a boolean"
        ))),
        None => Err(policy::tool_error(format!(
            "missing required parameter '{name}'"
        ))),
    }
}

pub(crate) fn string_array_argument(
    arguments: &Map<String, Value>,
    name: &str,
) -> CoreResult<Vec<String>> {
    match arguments.get(name) {
        Some(Value::Array(values)) => values
            .iter()
            .map(|value| {
                value.as_str().map(str::to_owned).ok_or_else(|| {
                    policy::tool_error(format!(
                        "parameter '{name}' must contain only strings"
                    ))
                })
            })
            .collect(),
        Some(_) => Err(policy::tool_error(format!(
            "parameter '{name}' must be an array"
        ))),
        None => Err(policy::tool_error(format!(
            "missing required parameter '{name}'"
        ))),
    }
}

pub(crate) fn optional_string_array_argument(
    arguments: &Map<String, Value>,
    name: &str,
) -> CoreResult<Option<Vec<String>>> {
    match arguments.get(name) {
        None | Some(Value::Null) => Ok(None),
        Some(_) => Ok(Some(string_array_argument(arguments, name)?)),
    }
}

#[cfg(test)]
mod w06_tests {
    use super::{with_visited_collector, EditState, EditTool, ReadFileTool, WriteFileTool};
    use crate::config::EditMode;
    use crate::{EditModeSampler, ToolFlagSampler};
    use rcode_core::{ConfigDocument, Scope};
    use rcode_protocol::{FilePolicy, ShellPolicy, Tool, VirtualFilePolicy, WorkspacePolicy};
    use serde_json::{json, Map, Value};
    use std::path::PathBuf;
    use std::sync::Arc;

    fn test_scope() -> Scope {
        Scope::new_root(ConfigDocument::new())
    }

    fn test_policy(root: &std::path::Path) -> WorkspacePolicy {
        WorkspacePolicy {
            ancestor_roots: Vec::new().into(),
            base_directory: None,
            workspace_root: root.to_path_buf(),
            default_timeout_ms: 10_000,
            max_output_chars: 65_536,
            shell: ShellPolicy::default(),
            files: FilePolicy::default(),
            virtual_files: VirtualFilePolicy::default(),
        }
    }

    fn edit_state(mode: EditMode) -> Arc<EditState> {
        let mut config = crate::config::ToolRuntimeConfig::default();
        config.edit_mode = mode;
        let sampler = EditModeSampler::default();
        sampler.apply(&config);
        Arc::new(EditState::new(
            Arc::new(sampler),
            Arc::new(ToolFlagSampler::default()),
        ))
    }

    fn obj(value: Value) -> Map<String, Value> {
        value.as_object().cloned().expect("object arguments")
    }

    #[tokio::test]
    async fn w06_collector_scopes_deduplicates_and_isolates_nested_calls() {
        // Outside a scope, recording is a no-op and cannot panic.
        super::record_visited_path(PathBuf::from("/ignored"));

        let outer_a = PathBuf::from("/outer/a");
        let outer_c = PathBuf::from("/outer/c");
        let inner_b = PathBuf::from("/inner/b");
        let (outer_out, outer_paths) = with_visited_collector(async {
            super::record_visited_path(outer_a.clone());
            super::record_visited_path(outer_a.clone());
            let ((), inner_paths) = with_visited_collector(async {
                super::record_visited_path(inner_b.clone());
                super::record_visited_path(inner_b.clone());
            })
            .await;
            assert_eq!(inner_paths, vec![inner_b]);
            super::record_visited_path(outer_c.clone());
            "done"
        })
        .await;
        assert_eq!(outer_out, "done");
        assert_eq!(outer_paths, vec![outer_a, outer_c]);
    }

    #[tokio::test]
    async fn w06_local_read_write_record_only_successful_canonical_targets() {
        let temp = tempfile::tempdir().expect("temp dir");
        let root_path = std::fs::canonicalize(temp.path()).expect("canonical temp root");
        let policy = test_policy(&root_path);
        let scope = test_scope();
        let canonical_file = root_path.join("notes.txt");

        let write_tool = WriteFileTool;
        let (written, write_paths) = with_visited_collector(write_tool.execute(
            &scope,
            &policy,
            obj(json!({"path": "notes.txt", "content": "hello\n", "create_parents": false})),
        ))
        .await;
        assert!(written.is_ok(), "write failed: {written:?}");
        assert_eq!(write_paths, vec![canonical_file.clone()]);

        // Two spellings of the same canonical target deduplicate within one call.
        let read_tool = ReadFileTool::new(edit_state(EditMode::Replace));
        let (read_out, read_paths) = with_visited_collector(async {
            let first = read_tool
                .execute(&scope, &policy, obj(json!({"path": "notes.txt"})))
                .await;
            let second = read_tool
                .execute(&scope, &policy, obj(json!({"path": "./notes.txt"})))
                .await;
            (first, second)
        })
        .await;
        assert!(read_out.0.is_ok() && read_out.1.is_ok());
        assert_eq!(read_paths, vec![canonical_file]);

        // Missing local target fails and records nothing.
        let (missing, missing_paths) = with_visited_collector(
            read_tool.execute(&scope, &policy, obj(json!({"path": "missing.txt"}))),
        )
        .await;
        assert!(missing.is_err());
        assert!(missing_paths.is_empty());

        // Outside-workspace target requires approval/authorization and records nothing on denial.
        let outside = tempfile::tempdir().expect("outside temp dir");
        std::fs::write(outside.path().join("secret.txt"), b"secret").expect("outside file");
        let outside_path = outside.path().join("secret.txt");
        let (denied, denied_paths) = with_visited_collector(
            read_tool.execute(&scope, &policy, obj(json!({"path": outside_path}))),
        )
        .await;
        assert!(denied.is_err());
        assert!(denied_paths.is_empty());
    }

    #[tokio::test]
    async fn w06_local_edit_records_success_but_virtual_and_mixed_routes_do_not() {
        let temp = tempfile::tempdir().expect("temp dir");
        let root_path = std::fs::canonicalize(temp.path()).expect("canonical temp root");
        std::fs::write(root_path.join("edit.txt"), "old\n").expect("seed edit target");
        let policy = test_policy(&root_path);
        let scope = test_scope();
        let edit_tool = EditTool::new(edit_state(EditMode::ApplyPatch));
        let canonical_file = root_path.join("edit.txt");

        let input = "*** Begin Patch\n*** Update File: edit.txt\n@@\n-old\n+new\n*** End Patch\n";
        let (edited, edit_paths) = with_visited_collector(edit_tool.execute(
            &scope,
            &policy,
            obj(json!({"input": input})),
        ))
        .await;
        assert!(edited.is_ok(), "edit failed: {edited:?}");
        assert_eq!(edit_paths, vec![canonical_file]);

        // Virtual read/write/edit branches never record even when returning a virtual envelope.
        let read_tool = ReadFileTool::new(edit_state(EditMode::ApplyPatch));
        let write_tool = WriteFileTool;
        let (_, vread_paths) = with_visited_collector(
            read_tool.execute(&scope, &policy, obj(json!({"path": "mem://missing"}))),
        )
        .await;
        assert!(vread_paths.is_empty());
        let (_, vwrite_paths) = with_visited_collector(write_tool.execute(
            &scope,
            &policy,
            obj(json!({"path": "mem://item", "content": "x", "create_parents": false})),
        ))
        .await;
        assert!(vwrite_paths.is_empty());

        let mixed_input = "*** Begin Patch\n*** Update File: edit.txt\n@@\n-new\n-newer\n*** Update File: mem://item\n@@\n-a\n+b\n*** End Patch\n";
        let (_, mixed_paths) = with_visited_collector(edit_tool.execute(
            &scope,
            &policy,
            obj(json!({"input": mixed_input})),
        ))
        .await;
        assert!(mixed_paths.is_empty(), "mixed route recorded visits: {mixed_paths:?}");

        // Failed pure-local edit records nothing.
        let bad_input = "*** Begin Patch\n*** Update File: absent.txt\n@@\n-missing\n+nope\n*** End Patch\n";
        let (bad, bad_paths) = with_visited_collector(edit_tool.execute(
            &scope,
            &policy,
            obj(json!({"input": bad_input})),
        ))
        .await;
        assert!(bad.is_err(), "expected missing-file edit to fail");
        assert!(bad_paths.is_empty());
    }
}
