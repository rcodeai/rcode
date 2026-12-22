//! `PROTO-API-04`: provider-facing tool schema projection of optional `bgtask`.

use rcode_protocol::{
    background_task_schema, project_background_task_schema, tool_json_schema,
    ParamType, ParameterSpec, ToolDefinition, BACKGROUND_TASK_ARGUMENT,
};
use serde_json::json;

fn bgtask_schema() -> serde_json::Value {
    json!({
        "type": "object",
        "properties": {
            "description": {"type": "string", "minLength": 1, "pattern": "\\S"},
            "id": {"type": "string", "minLength": 1, "pattern": "\\S"},
            "mode": {
                "type": "string",
                "enum": ["auto", "foreground", "background"],
                "default": "auto",
            },
            "policy": {
                "type": "string",
                "enum": ["always", "on_failure", "never"],
                "default": "always",
            },
        },
        "required": ["description"],
        "additionalProperties": false,
    })
}

#[test]
fn background_task_argument_schema_matches_contract() {
    assert_eq!(BACKGROUND_TASK_ARGUMENT, "bgtask");
    assert_eq!(background_task_schema(), bgtask_schema());
}

#[test]
fn generated_schema_includes_optional_bgtask() {
    let definition = ToolDefinition {
        name: "read_file".to_string(),
        description: "Read a file".to_string(),
        parameters: vec![
            ParameterSpec {
                name: "path".to_string(),
                description: "File path".to_string(),
                param_type: ParamType::String,
                required: true,
                default: None,
            },
            ParameterSpec {
                name: "limit".to_string(),
                description: "Maximum lines".to_string(),
                param_type: ParamType::Integer,
                required: false,
                default: Some(json!(10)),
            },
        ],
        raw_json_schema: None,
    };

    assert_eq!(
        tool_json_schema(&definition),
        json!({
            "type": "object",
            "properties": {
                "path": {"type": "string", "description": "File path"},
                "limit": {
                    "type": "integer",
                    "description": "Maximum lines",
                    "default": 10,
                },
                "bgtask": bgtask_schema(),
            },
            "required": ["path"],
        })
    );
}

#[test]
fn raw_schema_projection_adds_bgtask_and_preserves_constraints() {
    let raw = json!({
        "type": "object",
        "properties": {
            "path": {"type": "string", "minLength": 1},
            "mode": {"type": "string", "enum": ["fast", "full"]},
        },
        "required": ["path"],
        "additionalProperties": false,
        "x-custom": {"keep": true},
    });
    let definition = ToolDefinition {
        name: "custom".to_string(),
        description: "Custom raw schema tool".to_string(),
        parameters: vec![
            ParameterSpec {
                name: "path".to_string(),
                description: "File path".to_string(),
                param_type: ParamType::String,
                required: true,
                default: None,
            },
            ParameterSpec {
                name: "mode".to_string(),
                description: "Mode".to_string(),
                param_type: ParamType::String,
                required: false,
                default: None,
            },
        ],
        raw_json_schema: Some(raw.clone()),
    };

    assert_eq!(
        tool_json_schema(&definition),
        json!({
            "type": "object",
            "properties": {
                "path": {"type": "string", "minLength": 1},
                "mode": {"type": "string", "enum": ["fast", "full"]},
                "bgtask": bgtask_schema(),
            },
            "required": ["path"],
            "additionalProperties": false,
            "x-custom": {"keep": true},
        })
    );
    assert_eq!(
        definition.raw_json_schema,
        Some(raw),
        "projection must not rewrite the stored raw schema"
    );
}

#[test]
fn projection_adds_bgtask_even_without_existing_properties() {
    let schema = json!({"type": "object", "additionalProperties": false});
    assert_eq!(
        project_background_task_schema(&schema),
        json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {"bgtask": bgtask_schema()},
        })
    );
    assert_eq!(
        schema,
        json!({"type": "object", "additionalProperties": false}),
        "input schema remains untouched"
    );
}
