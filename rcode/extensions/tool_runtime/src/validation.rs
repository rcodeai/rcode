//! Structured JSON argument validation against a tool's declared parameter schema.
//!
//! Only top-level required/type/default/unknown-key checks run here; tools with a
//! `raw_json_schema` own any deeper nested validation.
//!
//! Spec: TOOL-API-03, TOOL-ACC-02

use rcode_protocol::{ParamType, ToolDefinition};
use serde_json::{Map, Value};

/// Validates `arguments` and returns the effective argument map with defaults injected.
///
/// Rejects missing required parameters, type mismatches, and unknown keys unless the tool's
/// `raw_json_schema` explicitly permits additional properties.
///
/// Spec: TOOL-API-03, TOOL-ACC-02
pub(crate) fn validate_arguments(
    definition: &ToolDefinition,
    mut arguments: Map<String, Value>,
) -> Result<Map<String, Value>, String> {
    if !allows_additional_properties(definition) {
        for key in arguments.keys() {
            if !definition.parameters.iter().any(|parameter| &parameter.name == key) {
                return Err(format!(
                    "unknown parameter '{key}' for tool '{}'",
                    definition.name
                ));
            }
        }
    }

    for parameter in &definition.parameters {
        if let Some(value) = arguments.get(&parameter.name) {
            if !type_matches(&parameter.param_type, value) {
                return Err(format!(
                    "parameter '{}' for tool '{}' must be {}",
                    parameter.name,
                    definition.name,
                    type_name(&parameter.param_type)
                ));
            }
            continue;
        }
        if parameter.required {
            return Err(format!(
                "missing required parameter '{}' for tool '{}'",
                parameter.name, definition.name
            ));
        }
        if let Some(default) = &parameter.default {
            arguments.insert(parameter.name.clone(), default.clone());
        }
    }

    Ok(arguments)
}

fn allows_additional_properties(definition: &ToolDefinition) -> bool {
    match definition.raw_json_schema.as_ref() {
        Some(Value::Bool(true)) => true,
        Some(Value::Object(schema)) => matches!(
            schema.get("additionalProperties"),
            Some(Value::Bool(true)) | Some(Value::Object(_))
        ),
        _ => false,
    }
}

fn type_matches(param_type: &ParamType, value: &Value) -> bool {
    match param_type {
        ParamType::String => value.is_string(),
        ParamType::Integer => value.is_i64() || value.is_u64(),
        ParamType::Number => value.is_number(),
        ParamType::Boolean => value.is_boolean(),
        ParamType::Array => value.is_array(),
        ParamType::Object => value.is_object(),
    }
}

fn type_name(param_type: &ParamType) -> &'static str {
    match param_type {
        ParamType::String => "a string",
        ParamType::Integer => "an integer",
        ParamType::Number => "a number",
        ParamType::Boolean => "a boolean",
        ParamType::Array => "an array",
        ParamType::Object => "an object",
    }
}
