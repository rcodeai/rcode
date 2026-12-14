//! `PROTO-ACC-05`: executable tool definition validation and argument normalization.

use rcode_protocol::{
    ParamType, ParameterSpec, ToolDefinition, ToolDefinitionError,
};
use serde_json::{json, Map, Value};

const DRAFT_2020_12: &str = "https://json-schema.org/draft/2020-12/schema";

fn parameter(
    name: &str,
    param_type: ParamType,
    required: bool,
    default: Option<Value>,
) -> ParameterSpec {
    ParameterSpec {
        name: name.to_string(),
        description: format!("{name} parameter"),
        param_type,
        required,
        default,
    }
}

fn definition(parameters: Vec<ParameterSpec>, raw_json_schema: Option<Value>) -> ToolDefinition {
    ToolDefinition {
        name: "example_tool".to_string(),
        description: "Example executable tool".to_string(),
        parameters,
        raw_json_schema,
    }
}

fn object(value: Value) -> Map<String, Value> {
    value.as_object().expect("test value must be an object").clone()
}

fn assert_invalid_definition(definition: &ToolDefinition) {
    assert_eq!(
        definition.validate(),
        Err(ToolDefinitionError::InvalidDefinition)
    );
}

fn assert_invalid_arguments(definition: &ToolDefinition, arguments: Value) {
    assert_eq!(
        definition.normalize_arguments(object(arguments)),
        Err(ToolDefinitionError::InvalidArguments)
    );
}

fn assert_value_free(error: ToolDefinitionError, sensitive_values: &[&str]) {
    let rendered = format!("{error} {error:?}");
    for value in sensitive_values {
        assert!(
            !rendered.contains(value),
            "definition error exposed sensitive value {value:?}: {rendered}"
        );
    }
}

#[test]
fn validate_rejects_empty_names_duplicate_parameters_and_invalid_defaults() {
    let mut empty_tool_name = definition(Vec::new(), None);
    empty_tool_name.name.clear();
    assert_invalid_definition(&empty_tool_name);

    let empty_parameter_name = definition(
        vec![parameter("", ParamType::String, false, None)],
        None,
    );
    assert_invalid_definition(&empty_parameter_name);

    let duplicate_parameters = definition(
        vec![
            parameter("value", ParamType::String, false, None),
            parameter("value", ParamType::Integer, false, None),
        ],
        None,
    );
    assert_invalid_definition(&duplicate_parameters);

    let invalid_default = definition(
        vec![parameter(
            "count",
            ParamType::Integer,
            false,
            Some(json!("DEFAULT_PRIVATE_SENTINEL")),
        )],
        None,
    );
    let error = invalid_default.validate().expect_err("wrongly typed default");
    assert_eq!(error, ToolDefinitionError::InvalidDefinition);
    assert_value_free(error, &["DEFAULT_PRIVATE_SENTINEL"]);
}

#[test]
fn raw_schema_must_match_object_parameter_metadata() {
    let parameters = vec![parameter("label", ParamType::String, true, None)];

    let invalid_root = definition(
        parameters.clone(),
        Some(json!({
            "type": "array",
            "items": {"type": "string"}
        })),
    );
    assert_invalid_definition(&invalid_root);

    let mismatched_property_names = definition(
        parameters.clone(),
        Some(json!({
            "type": "object",
            "properties": {"other": {"type": "string"}},
            "required": ["label"]
        })),
    );
    assert_invalid_definition(&mismatched_property_names);

    let mismatched_property_type = definition(
        parameters.clone(),
        Some(json!({
            "type": "object",
            "properties": {"label": {"type": "integer"}},
            "required": ["label"]
        })),
    );
    assert_invalid_definition(&mismatched_property_type);

    let mismatched_required = definition(
        parameters,
        Some(json!({
            "type": "object",
            "properties": {"label": {"type": "string"}},
            "required": []
        })),
    );
    assert_invalid_definition(&mismatched_required);

    let malformed_schema = definition(
        vec![parameter("label", ParamType::String, false, None)],
        Some(json!({
            "type": "object",
            "properties": {"label": {"type": "SCHEMA_PRIVATE_SENTINEL"}},
            "required": []
        })),
    );
    let error = malformed_schema
        .validate()
        .expect_err("unknown JSON Schema type must be rejected");
    assert_eq!(error, ToolDefinitionError::InvalidDefinition);
    assert_value_free(error, &["SCHEMA_PRIVATE_SENTINEL"]);
}

#[test]
fn draft_2020_12_is_selected_when_schema_omits_schema_uri() {
    let definition = definition(
        vec![parameter("pair", ParamType::Array, false, None)],
        Some(json!({
            "type": "object",
            "properties": {
                "pair": {
                    "type": "array",
                    "prefixItems": [
                        {"type": "string"},
                        {"type": "integer"}
                    ],
                    "items": false
                }
            },
            "required": []
        })),
    );

    definition.validate().expect("Draft 2020-12 schema is valid");
    assert!(definition
        .normalize_arguments(object(json!({"pair": ["name", 4]})))
        .is_ok());
    assert_invalid_arguments(&definition, json!({"pair": ["name", "not-an-integer"]}));
    assert_invalid_arguments(&definition, json!({"pair": ["name", 4, "extra"]}));
}

#[test]
fn fragment_refs_resolve_locally_and_validate_parameter_defaults() {

    let local_definition = definition(
        vec![
            parameter(
                "slug",
                ParamType::String,
                false,
                Some(json!("northstar")),
            ),
            parameter(
                "state",
                ParamType::String,
                false,
                Some(json!("ready")),
            ),
            parameter("guard", ParamType::String, true, None),
        ],
        Some(json!({
            "$schema": DRAFT_2020_12,
            "$defs": {
                "slug": {
                    "type": "string",
                    "minLength": 2,
                    "pattern": "^[a-z]+$"
                },
                "state": {
                    "$dynamicAnchor": "state",
                    "type": "string",
                    "enum": ["ready", "waiting"]
                }
            },
            "type": "object",
            "properties": {
                "slug": {"type": "string", "$ref": "#/$defs/slug"},
                "state": {"type": "string", "$dynamicRef": "#state"},
                "guard": {"type": "string"}
            },
            "required": ["guard"]
        })),
    );

    local_definition
        .validate()
        .expect("valid defaults are checked independently of the required sibling");
    let normalized = local_definition
        .normalize_arguments(object(json!({"guard": "present"})))
        .expect("valid defaults are inserted");
    assert_eq!(
        normalized,
        object(json!({"slug": "northstar", "state": "ready", "guard": "present"}))
    );
    assert_invalid_arguments(
        &local_definition,
        json!({"guard": "present", "slug": "bad-slug-42"}),
    );
    assert_invalid_arguments(
        &local_definition,
        json!({"guard": "present", "state": "unknown"}),
    );

    let mut invalid_default = local_definition.clone();
    invalid_default.parameters[0].default = Some(json!("x"));
    assert_invalid_definition(&invalid_default);

    let unused_outer_anchor_reference = definition(
        Vec::new(),
        Some(json!({
            "$schema": DRAFT_2020_12,
            "$id": "https://example.invalid/root",
            "$anchor": "target",
            "type": "object",
            "properties": {},
            "required": [],
            "definitions": {
                "inner": {
                    "$id": "https://example.invalid/inner",
                    "$ref": "#target"
                }
            }
        })),
    );
    assert_invalid_definition(&unused_outer_anchor_reference);

    let valid_nested_anchor = definition(
        Vec::new(),
        Some(json!({
            "$schema": DRAFT_2020_12,
            "$id": "https://example.invalid/root",
            "$anchor": "outer",
            "type": "object",
            "properties": {},
            "required": [],
            "definitions": {
                "inner": {
                    "$id": "https://example.invalid/inner",
                    "$anchor": "target",
                    "type": "string",
                    "$defs": {
                        "link": {"$ref": "#target"}
                    }
                }
            }
        })),
    );
    valid_nested_anchor
        .validate()
        .expect("a fragment resolves to an anchor in its nested resource");


}
#[test]
fn external_refs_other_dialects_and_unknown_required_vocabularies_are_rejected() {
    let params = vec![parameter("value", ParamType::String, false, None)];
    let external_ref = definition(
        params.clone(),
        Some(json!({
            "type": "object",
            "properties": {
                "value": {"type": "string", "$ref": "urn:rcode:external-schema#value"}
            },
            "required": []
        })),
    );
    assert_invalid_definition(&external_ref);

    let external_dynamic_ref = definition(
        params.clone(),
        Some(json!({
            "type": "object",
            "properties": {
                "value": {"type": "string", "$dynamicRef": "relative-schema.json#value"}
            },
            "required": []
        })),
    );
    assert_invalid_definition(&external_dynamic_ref);

    let other_dialect = definition(
        params.clone(),
        Some(json!({
            "$schema": "http://json-schema.org/draft-07/schema#",
            "type": "object",
            "properties": {"value": {"type": "string"}},
            "required": []
        })),
    );
    assert_invalid_definition(&other_dialect);

    let unknown_required_vocabulary = definition(
        params,
        Some(json!({
            "$schema": DRAFT_2020_12,
            "$vocabulary": {"urn:rcode:unknown-vocabulary": true},
            "type": "object",
            "properties": {"value": {"type": "string"}},
            "required": []
        })),
    );
    assert_invalid_definition(&unknown_required_vocabulary);

    let nested_external_ref = definition(
        Vec::new(),
        Some(json!({
            "$schema": DRAFT_2020_12,
            "$id": "https://example.invalid/root",
            "type": "object",
            "properties": {},
            "required": [],
            "definitions": {
                "inner": {
                    "$id": "https://example.invalid/inner",
                    "$ref": "https://json-schema.org/draft/2020-12/schema"
                }
            }
        })),
    );
    assert_invalid_definition(&nested_external_ref);

    let nested_other_dialect = definition(
        Vec::new(),
        Some(json!({
            "$schema": DRAFT_2020_12,
            "$id": "https://example.invalid/root",
            "type": "object",
            "properties": {},
            "required": [],
            "definitions": {
                "inner": {
                    "$id": "https://example.invalid/inner",
                    "$schema": "http://json-schema.org/draft-07/schema#",
                    "type": "string"
                }
            }
        })),
    );
    assert_invalid_definition(&nested_other_dialect);

    let nested_unknown_vocabulary = definition(
        Vec::new(),
        Some(json!({
            "$schema": DRAFT_2020_12,
            "$id": "https://example.invalid/root",
            "type": "object",
            "properties": {},
            "required": [],
            "definitions": {
                "inner": {
                    "$id": "https://example.invalid/inner",
                    "$vocabulary": {"urn:rcode:unsupported-nested-vocabulary": true},
                    "type": "string"
                }
            }
        })),
    );
    assert_invalid_definition(&nested_unknown_vocabulary);
}

#[test]
fn recursive_constraints_validate_defaults_and_supplied_values_but_format_is_annotation() {
    let schema = json!({
        "$schema": DRAFT_2020_12,
        "type": "object",
        "properties": {
            "config": {
                "type": "object",
                "properties": {
                    "mode": {"type": "string", "enum": ["safe", "fast"]},
                    "retry": {"type": "integer", "minimum": 0, "maximum": 3}
                },
                "required": ["mode"],
                "additionalProperties": false
            },
            "tags": {
                "type": "array",
                "items": {"type": "string", "enum": ["blue", "green"]},
                "minItems": 1,
                "maxItems": 2
            },
            "contact": {"type": "string", "format": "email"}
        },
        "required": [],
        "additionalProperties": false
    });
    let definition = definition(
        vec![
            parameter(
                "config",
                ParamType::Object,
                false,
                Some(json!({"mode": "safe", "retry": 3})),
            ),
            parameter(
                "tags",
                ParamType::Array,
                false,
                Some(json!(["blue"])),
            ),
            parameter("contact", ParamType::String, false, None),
        ],
        Some(schema),
    );

    definition.validate().expect("valid recursive defaults");
    let defaults = definition
        .normalize_arguments(Map::new())
        .expect("omitted optional defaults are injected");
    assert_eq!(
        defaults,
        object(json!({"config": {"mode": "safe", "retry": 3}, "tags": ["blue"]}))
    );

    let supplied = definition
        .normalize_arguments(object(json!({
            "config": {"mode": "fast", "retry": 0},
            "tags": ["green"],
            "contact": "not-an-email"
        })))
        .expect("nested constraints pass and format is annotation-only");
    assert_eq!(supplied["contact"], json!("not-an-email"));

    assert_invalid_arguments(
        &definition,
        json!({"config": {"mode": "unsafe", "retry": 1}}),
    );
    assert_invalid_arguments(
        &definition,
        json!({"config": {"mode": "safe", "retry": 4}}),
    );
    assert_invalid_arguments(
        &definition,
        json!({"tags": ["blue", "not-allowed"]}),
    );
    assert_invalid_arguments(&definition, json!({"tags": ["blue", "green", "blue"]}));

    let mut invalid_default = definition.clone();
    invalid_default.parameters[0].default = Some(json!({"mode": "safe", "retry": 4}));
    assert_invalid_definition(&invalid_default);
}

#[test]
fn required_fields_are_checked_before_defaults_and_unknown_keys_need_permission() {
    let required_with_default = definition(
        vec![
            parameter("required", ParamType::Integer, true, Some(json!(7))),
            parameter("optional", ParamType::String, false, Some(json!("fallback"))),
        ],
        None,
    );
    required_with_default
        .validate()
        .expect("a valid declared default does not make the required field optional");
    assert_invalid_arguments(&required_with_default, json!({}));
    assert_eq!(
        required_with_default
            .normalize_arguments(object(json!({"required": 9})))
            .expect("present required value is retained and optional default inserted"),
        object(json!({"required": 9, "optional": "fallback"}))
    );

    let no_schema = definition(
        vec![parameter("known", ParamType::String, false, None)],
        None,
    );
    assert_invalid_arguments(&no_schema, json!({"unknown": "value"}));

    let raw_schema_without_permission = definition(
        vec![parameter("known", ParamType::String, false, None)],
        Some(json!({
            "type": "object",
            "properties": {"known": {"type": "string"}},
            "required": []
        })),
    );
    assert_invalid_arguments(&raw_schema_without_permission, json!({"unknown": "value"}));

    let raw_schema_with_permission = definition(
        vec![parameter("known", ParamType::String, false, None)],
        Some(json!({
            "type": "object",
            "properties": {"known": {"type": "string"}},
            "required": [],
            "additionalProperties": {
                "type": "array",
                "items": {"type": "integer", "minimum": 1}
            }
        })),
    );
    assert_eq!(
        raw_schema_with_permission
            .normalize_arguments(object(json!({"unknown": [1, 2]})))
            .expect("explicitly admitted values are recursively validated"),
        object(json!({"unknown": [1, 2]}))
    );
    assert_invalid_arguments(&raw_schema_with_permission, json!({"unknown": [1, 0]}));
}

#[test]
fn definition_and_argument_errors_never_expose_schema_or_caller_values() {
    let invalid_definition = definition(
        vec![parameter(
            "label",
            ParamType::String,
            false,
            Some(json!("DEFAULT_PRIVATE_SENTINEL")),
        )],
        Some(json!({
            "type": "object",
            "properties": {"label": {"type": "integer"}},
            "required": [],
            "description": "SCHEMA_PRIVATE_SENTINEL"
        })),
    );
    let error = invalid_definition
        .validate()
        .expect_err("mismatched parameter schema");
    assert_eq!(error, ToolDefinitionError::InvalidDefinition);
    assert_value_free(
        error,
        &["DEFAULT_PRIVATE_SENTINEL", "SCHEMA_PRIVATE_SENTINEL"],
    );

    let valid_definition = definition(
        vec![parameter("count", ParamType::Integer, true, None)],
        None,
    );
    let error = valid_definition
        .normalize_arguments(object(json!({"count": "CALLER_PRIVATE_SENTINEL"})))
        .expect_err("wrong argument type");
    assert_eq!(error, ToolDefinitionError::InvalidArguments);
    assert_value_free(error, &["CALLER_PRIVATE_SENTINEL"]);
}

#[test]
fn malformed_schema_keywords_are_rejected_with_matching_parameter_metadata() {
    let definition = definition(
        vec![parameter("label", ParamType::String, false, None)],
        Some(json!({
            "type": "object",
            "properties": {"label": {"type": "string", "minLength": -1}},
            "required": []
        })),
    );

    assert_invalid_definition(&definition);
}
