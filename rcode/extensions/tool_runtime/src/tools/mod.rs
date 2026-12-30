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
