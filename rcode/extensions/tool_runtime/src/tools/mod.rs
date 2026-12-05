//! Built-in filesystem, command, and subagent tools.
//!
//! Spec: TOOL-API-04, TOOL-EXC-02, TOOL-EXC-03, TOOL-EXC-04

mod command;
mod fs;
mod subagent;

pub(crate) use command::{
    ExecuteCommandTool, CALL_ID_ARGUMENT, EXECUTE_COMMAND_TOOL_NAME,
};
pub(crate) use fs::{ReadFileTool, WriteFileTool};
pub(crate) use subagent::{SpawnCustomSubagentTool, SpawnSubagentTool};

use crate::policy;
use rcode_core::CoreResult;
use serde_json::{Map, Value};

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
    default: bool,
) -> CoreResult<bool> {
    match arguments.get(name) {
        Some(Value::Bool(value)) => Ok(*value),
        Some(_) => Err(policy::tool_error(format!(
            "parameter '{name}' must be a boolean"
        ))),
        None => Ok(default),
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
        Some(Value::Null) | None => Ok(Vec::new()),
        Some(_) => Err(policy::tool_error(format!(
            "parameter '{name}' must be an array"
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
