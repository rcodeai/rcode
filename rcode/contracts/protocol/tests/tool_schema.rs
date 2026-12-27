//! `PROTO-API-04`: provider-facing tool schema projection of reserved `description` and `bgtask`.

use rcode_core::CoreError;
use rcode_protocol::{
    background_task_schema, project_background_task_schema, project_tool_schema,
    tool_description_schema, tool_json_schema, validate_tool_description, ParamType,
    ParameterSpec, ToolDefinition, BACKGROUND_TASK_ARGUMENT, RESERVED_TOOL_ARGUMENTS,
    TOOL_DESCRIPTION_ARGUMENT, TOOL_DESCRIPTION_MAX_SCALARS,
};
use serde_json::{json, Value};

fn bgtask_schema() -> Value {
    json!({
        "type": "object",
        "properties": {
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
        "additionalProperties": false,
    })
}

fn description_schema() -> Value {
    json!({
        "type": "string",
        "description": "Very short single-line phrase stating intent, without explanation or repeating the command (max 32 characters).",
        "minLength": 1,
        "maxLength": 32,
        "pattern": "\\S",
    })
}

#[test]
fn reserved_argument_constants_and_schemas_match_contract() {
    assert_eq!(BACKGROUND_TASK_ARGUMENT, "bgtask");
    assert_eq!(TOOL_DESCRIPTION_ARGUMENT, "description");
    assert_eq!(TOOL_DESCRIPTION_MAX_SCALARS, 32);
    assert_eq!(
        RESERVED_TOOL_ARGUMENTS,
        [TOOL_DESCRIPTION_ARGUMENT, BACKGROUND_TASK_ARGUMENT].as_slice()
    );
    assert_eq!(background_task_schema(), bgtask_schema());
    assert_eq!(tool_description_schema(), description_schema());
}

#[test]
fn generated_schema_includes_optional_description_and_bgtask() {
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
                "description": description_schema(),
                "bgtask": bgtask_schema(),
            },
            "required": ["path"],
        })
    );
}

#[test]
fn raw_schema_projection_adds_reserved_fields_and_preserves_constraints() {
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
                "description": description_schema(),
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
fn projection_adds_reserved_fields_even_without_existing_properties() {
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
        project_tool_schema(&schema, false),
        json!({
            "type": "object",
            "additionalProperties": false,
            "properties": {
                "description": description_schema(),
                "bgtask": bgtask_schema(),
            },
        })
    );
    assert_eq!(
        schema,
        json!({"type": "object", "additionalProperties": false}),
        "input schema remains untouched"
    );
}

#[test]
fn projection_is_idempotent_and_manages_description_required_without_duplicates() {
    let schema = json!({
        "type": "object",
        "properties": {"path": {"type": "string"}},
        "required": ["path"],
        "additionalProperties": false,
    });

    let required = project_tool_schema(&schema, true);
    assert_eq!(
        required["required"],
        json!(["path", "description"]),
        "required description is appended once"
    );
    assert_eq!(
        project_tool_schema(&required, true),
        required,
        "re-projecting with the same requirement must be idempotent"
    );
    assert_eq!(
        project_tool_schema(&required, false)["required"],
        json!(["path", "description"]),
        "re-projection must not weaken an existing description requirement"
    );
    assert_eq!(
        project_tool_schema(&json!({
            "type": "object",
            "properties": {
                "path": {"type": "string"},
                "description": description_schema(),
                "bgtask": bgtask_schema(),
            },
            "required": ["path", "description"],
            "additionalProperties": false,
        }), true),
        required,
        "already-projected properties and required entries are preserved"
    );
    assert_eq!(
        required["properties"],
        json!({
            "path": {"type": "string"},
            "description": description_schema(),
            "bgtask": bgtask_schema(),
        })
    );
}

fn error_message<'a>(result: rcode_core::CoreResult<Option<&'a str>>) -> String {
    match result {
        Err(CoreError::External { message, .. }) => message,
        other => panic!("expected CoreError::External, got {other:?}"),
    }
}

#[test]
fn tool_description_validation_accepts_valid_phrases_and_optional_absence() {
    assert!(validate_tool_description(None, false)
        .expect("optional absence is valid")
        .is_none());

    let value = json!("Run the test suite");
    assert_eq!(
        validate_tool_description(Some(&value), true).expect("valid description"),
        Some("Run the test suite")
    );
    assert_eq!(
        validate_tool_description(Some(&value), false).expect("valid description"),
        Some("Run the test suite")
    );

    let exactly_32 = "é".repeat(32);
    let value = Value::String(exactly_32.clone());
    assert_eq!(
        validate_tool_description(Some(&value), true).expect("valid description"),
        Some(exactly_32.as_str()),
        "32 Unicode scalar values are accepted even with multibyte encoding"
    );
}

#[test]
fn tool_description_validation_rejects_missing_invalid_and_overlong_values() {
    let missing_required = error_message(validate_tool_description(None, true));
    assert!(missing_required.contains("description"));
    assert!(missing_required.contains("32"));

    for invalid in [
        json!("  \t\n "),
        json!(""),
        json!("two\nlines"),
        json!("carriage\rreturn"),
        json!("tab\there"),
        json!("control\u{0007}bell"),
        json!("line\u{2028}separator"),
        json!("paragraph\u{2029}separator"),
        json!(42),
        json!(["description"]),
        json!("x".repeat(33)),
    ] {
        let error = error_message(validate_tool_description(Some(&invalid), true));
        assert!(
            error.contains("description") && error.contains("32"),
            "diagnostic must carry actionable guidance: {error}"
        );
        assert!(
            !error.contains("two"),
            "diagnostic must not expose caller values: {error}"
        );
        let error = error_message(validate_tool_description(Some(&invalid), false));
        assert!(error.contains("description"));
    }
}
