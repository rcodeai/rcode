//! `PROTO-API-04`: provable-safe `bgtask` projection rules for executable raw schemas.

use async_trait::async_trait;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::{
    tool_json_schema, ParamType, ParameterSpec, Tool, ToolCacheEpoch, ToolDefinition, ToolOverlay,
    ToolRegistry, WorkspacePolicy,
};
use serde_json::{json, Map, Value};
use std::sync::{Arc, RwLock};

struct SchemaTool {
    definition: RwLock<ToolDefinition>,
    requires_description: bool,
}

impl SchemaTool {
    fn new(definition: ToolDefinition) -> Arc<Self> {
        Self::with_description_requirement(definition, false)
    }

    fn with_description_requirement(
        definition: ToolDefinition,
        requires_description: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            definition: RwLock::new(definition),
            requires_description,
        })
    }

    fn set_definition(&self, definition: ToolDefinition) {
        *self.definition.write().expect("definition lock") = definition;
    }
}

#[async_trait]
impl Tool for SchemaTool {
    fn definition(&self) -> ToolDefinition {
        self.definition.read().expect("definition lock").clone()
    }

    fn requires_description(&self) -> bool {
        self.requires_description
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        _args: Map<String, Value>,
    ) -> CoreResult<String> {
        Ok(String::new())
    }
}

fn definition(raw_json_schema: Value) -> ToolDefinition {
    ToolDefinition {
        name: "probe".to_string(),
        description: "projection probe".to_string(),
        parameters: vec![ParameterSpec {
            name: "path".to_string(),
            description: "File path".to_string(),
            param_type: ParamType::String,
            required: true,
            default: None,
        }],
        raw_json_schema: Some(raw_json_schema),
    }
}

fn base_raw_schema() -> Value {
    json!({
        "type": "object",
        "properties": {"path": {"type": "string"}},
        "required": ["path"],
    })
}

fn error_message(result: CoreResult<()>) -> String {
    match result {
        Err(CoreError::External { message, .. }) => message,
        other => panic!("expected CoreError::External, got {other:?}"),
    }
}

fn assert_rejected_keyword(raw_json_schema: Value, keyword: &str, path: &str) {
    let registry = ToolRegistry::new();
    let message = error_message(registry.register(SchemaTool::new(definition(raw_json_schema))));
    assert!(
        message.contains(keyword),
        "diagnostic must name keyword {keyword:?}: {message}"
    );
    assert!(
        message.contains(path),
        "diagnostic must name location {path:?}: {message}"
    );
    assert!(registry.list().is_empty());
    assert!(registry.definitions(None).is_empty());
    assert!(!registry.is_registered("probe"));
}

#[test]
fn safe_property_constraints_and_local_references_register() {
    let raw = json!({
        "type": "object",
        "$defs": {
            "filePath": {"type": "string", "minLength": 1}
        },
        "properties": {
            "path": {"type": "string", "$ref": "#/$defs/filePath"}
        },
        "required": ["path"],
        "additionalProperties": false,
        "propertyNames": {"type": "string", "minLength": 1}
    });
    let tool_definition = definition(raw.clone());
    let registry = ToolRegistry::new();
    let tool = SchemaTool::new(tool_definition.clone());
    registry.register(tool).expect("safe raw schema registers");
    assert_eq!(registry.definitions(None), vec![tool_definition.clone()]);

    let projected = tool_json_schema(&tool_definition);
    assert_eq!(projected["$defs"], raw["$defs"]);
    assert_eq!(projected["properties"]["path"], raw["properties"]["path"]);
    assert_eq!(projected["additionalProperties"], json!(false));
    assert_eq!(projected["propertyNames"], raw["propertyNames"]);
    assert_eq!(projected["required"], json!(["path"]));
    assert!(projected["properties"]["bgtask"].is_object());
    assert!(projected["properties"]["description"].is_object());
}

#[test]
fn max_properties_and_property_names_reject_unsafe_roots() {
    let mut max_properties = base_raw_schema();
    max_properties["maxProperties"] = json!(1);
    assert_rejected_keyword(max_properties, "maxProperties", "/maxProperties");

    let mut restricted_names = base_raw_schema();
    restricted_names["propertyNames"] = json!({"enum": ["path"]});
    assert_rejected_keyword(
        restricted_names,
        "propertyNames",
        "/propertyNames",
    );

    let mut bgtask_only_names = base_raw_schema();
    bgtask_only_names["propertyNames"] = json!({"type": "string", "enum": ["path", "bgtask"]});
    assert_rejected_keyword(
        bgtask_only_names,
        "propertyNames",
        "/propertyNames",
    );

    let mut description_too_long_names = base_raw_schema();
    description_too_long_names["propertyNames"] = json!({"type": "string", "maxLength": 10});
    assert_rejected_keyword(
        description_too_long_names,
        "propertyNames",
        "/propertyNames",
    );

    let mut safe_names = base_raw_schema();
    safe_names["propertyNames"] = json!({"type": "string", "minLength": 1});
    let registry = ToolRegistry::new();
    registry
        .register(SchemaTool::new(definition(safe_names)))
        .expect("propertyNames accepting both reserved names is safe");
}

#[test]
fn combinators_are_proven_safe_or_rejected_with_keyword_and_path() {
    let mut safe_all_of = base_raw_schema();
    safe_all_of["allOf"] = json!([
        {"properties": {"path": {"minLength": 1}}},
        {"required": ["path"]}
    ]);
    ToolRegistry::new()
        .register(SchemaTool::new(definition(safe_all_of)))
        .expect("safe allOf property constraints remain registrable");

    let mut unsafe_all_of = base_raw_schema();
    unsafe_all_of["allOf"] = json!([{"maxProperties": 1}]);
    assert_rejected_keyword(
        unsafe_all_of,
        "maxProperties",
        "/allOf/0/maxProperties",
    );

    let mut unsafe_any_of = base_raw_schema();
    unsafe_any_of["anyOf"] = json!([
        {"properties": {"path": {"type": "string"}}},
        {"additionalProperties": false}
    ]);
    assert_rejected_keyword(
        unsafe_any_of,
        "additionalProperties",
        "/anyOf/1/additionalProperties",
    );

    let mut one_of = base_raw_schema();
    one_of["oneOf"] = json!([{"required": ["path"]}]);
    assert_rejected_keyword(one_of, "oneOf", "/oneOf");

    let mut negated = base_raw_schema();
    negated["not"] = json!({"properties": {"path": {"type": "integer"}}});
    assert_rejected_keyword(negated, "not", "/not");

    let mut conditional = base_raw_schema();
    conditional["if"] = json!({"required": ["path"]});
    conditional["then"] = json!({"maxProperties": 1});
    assert_rejected_keyword(conditional, "if", "/if");

    let mut dependent = base_raw_schema();
    dependent["dependentSchemas"] = json!({
        "path": {"maxProperties": 1}
    });
    assert_rejected_keyword(
        dependent,
        "maxProperties",
        "/dependentSchemas/path/maxProperties",
    );
}

#[test]
fn reserved_bgtask_fields_in_root_applicable_schemas_are_rejected() {
    let mut nested_description = base_raw_schema();
    nested_description["allOf"] =
        json!([{"properties": {"description": {"type": "string"}}}]);
    assert_rejected_keyword(
        nested_description,
        "properties",
        "/allOf/0/properties/description",
    );

    let mut nested_properties = base_raw_schema();
    nested_properties["allOf"] = json!([
        {"properties": {"bgtask": {"type": "object"}}}
    ]);
    assert_rejected_keyword(
        nested_properties,
        "properties",
        "/allOf/0/properties/bgtask",
    );

    let mut dependent_required = base_raw_schema();
    dependent_required["dependentRequired"] = json!({"bgtask": ["path"]});
    assert_rejected_keyword(
        dependent_required,
        "dependentRequired",
        "/dependentRequired/bgtask",
    );

    let mut dependent_schemas = base_raw_schema();
    dependent_schemas["dependentSchemas"] = json!({"bgtask": {}});
    assert_rejected_keyword(
        dependent_schemas,
        "dependentSchemas",
        "/dependentSchemas/bgtask",
    );

    let mut pattern_properties = base_raw_schema();
    pattern_properties["patternProperties"] = json!({
        "^bgtask$": {"type": "object"}
    });
    assert_rejected_keyword(
        pattern_properties,
        "patternProperties",
        "/patternProperties",
    );
}

#[test]
fn registry_definitions_emit_required_description_status_without_rewriting_executable_snapshot() {
    let generated = ToolDefinition {
        name: "probe".to_string(),
        description: "projection probe".to_string(),
        parameters: vec![ParameterSpec {
            name: "path".to_string(),
            description: "File path".to_string(),
            param_type: ParamType::String,
            required: true,
            default: None,
        }],
        raw_json_schema: None,
    };
    let registry = ToolRegistry::new();
    registry
        .register(SchemaTool::with_description_requirement(
            generated.clone(),
            true,
        ))
        .expect("tool requiring description registers");
    let emitted = registry
        .definitions(None)
        .into_iter()
        .next()
        .expect("provider definition");
    let emitted_schema = emitted
        .raw_json_schema
        .as_ref()
        .expect("required description is emitted into projected schema");
    assert!(emitted_schema["properties"]["description"].is_object());
    assert!(emitted_schema["properties"]["bgtask"].is_object());
    assert_eq!(
        emitted_schema["required"],
        json!(["path", "description"])
    );
    let serialized = tool_json_schema(&emitted);
    assert_eq!(serialized["required"], json!(["path", "description"]));
    assert!(serialized["properties"]["description"].is_object());
    assert_eq!(
        registry
            .get_with_definition("probe")
            .expect("executable snapshot")
            .1,
        generated,
        "executable lookup keeps the original raw definition"
    );

    let raw = json!({
        "type": "object",
        "properties": {"path": {"type": "string"}},
        "required": ["path"],
        "additionalProperties": false,
    });
    let raw_registry = ToolRegistry::new();
    raw_registry
        .register(SchemaTool::with_description_requirement(
            definition(raw.clone()),
            true,
        ))
        .expect("raw tool requiring description registers");
    let emitted = raw_registry
        .definitions(None)
        .into_iter()
        .next()
        .expect("provider raw definition");
    let emitted_schema = emitted.raw_json_schema.as_ref().expect("emitted raw schema");
    assert_eq!(emitted_schema["additionalProperties"], json!(false));
    assert_eq!(emitted_schema["required"], json!(["path", "description"]));
    assert_eq!(
        raw_registry
            .get_with_definition("probe")
            .expect("raw executable snapshot")
            .1
            .raw_json_schema,
        Some(raw)
    );

    let optional_registry = ToolRegistry::new();
    optional_registry
        .register(SchemaTool::new(generated.clone()))
        .expect("optional tool registers");
    let emitted = optional_registry
        .definitions(None)
        .into_iter()
        .next()
        .expect("optional provider definition");
    assert_eq!(emitted, generated);
    let serialized = tool_json_schema(&emitted);
    assert_eq!(serialized["required"], json!(["path"]));
    assert!(serialized["properties"]["description"].is_object());
}

#[test]
fn scoped_registry_definitions_apply_required_description_projection() {
    let generated = ToolDefinition {
        name: "probe".to_string(),
        description: "projection probe".to_string(),
        parameters: vec![ParameterSpec {
            name: "path".to_string(),
            description: "File path".to_string(),
            param_type: ParamType::String,
            required: true,
            default: None,
        }],
        raw_json_schema: None,
    };
    let registry = ToolRegistry::new();
    registry
        .register(SchemaTool::with_description_requirement(
            generated.clone(),
            true,
        ))
        .expect("tool requiring description registers");
    let scope = Scope::new_root(Map::new());

    let emitted = registry
        .definitions_scoped(&scope, None)
        .into_iter()
        .next()
        .expect("scoped provider definition");
    let emitted_schema = emitted
        .raw_json_schema
        .as_ref()
        .expect("required description is emitted into projected schema");
    assert!(emitted_schema["properties"]["description"].is_object());
    assert!(emitted_schema["properties"]["bgtask"].is_object());
    assert_eq!(
        emitted_schema["required"],
        json!(["path", "description"])
    );
    assert_eq!(
        registry
            .get_with_definition_scoped(&scope, "probe")
            .expect("scoped executable snapshot")
            .1,
        generated,
        "scoped executable lookup keeps the original raw definition"
    );
}

#[test]
fn dynamic_definitions_with_unsafe_projection_are_omitted() {
    let registry = ToolRegistry::new();
    let tool = SchemaTool::new(definition(base_raw_schema()));
    registry.register(tool.clone()).expect("register safe definition");
    assert!(registry.get("probe").is_some());

    let mut unsafe_definition = base_raw_schema();
    unsafe_definition["maxProperties"] = json!(1);
    tool.set_definition(definition(unsafe_definition));
    assert!(registry.get("probe").is_none());
    assert!(registry.get_with_definition("probe").is_none());
    assert!(registry.list().is_empty());
    assert!(registry.definitions(None).is_empty());
    assert!(registry.is_registered("probe"));

    tool.set_definition(definition(base_raw_schema()));
    assert!(registry.get("probe").is_some());
    assert_eq!(registry.definitions(None).len(), 1);
}

#[test]
fn effective_definitions_project_framework_fields_and_epoch_accepts_wire_baseline() {
    let generated = ToolDefinition {
        name: "probe".to_string(),
        description: "projection probe".to_string(),
        parameters: vec![ParameterSpec {
            name: "path".to_string(),
            description: "File path".to_string(),
            param_type: ParamType::String,
            required: true,
            default: None,
        }],
        raw_json_schema: None,
    };
    let registry = ToolRegistry::new();
    registry
        .register(SchemaTool::with_description_requirement(
            generated.clone(),
            true,
        ))
        .expect("tool requiring description registers");
    let scope = Scope::new_root(Map::new());
    let overlay = ToolOverlay::new();

    let emitted = registry.definitions_effective_scoped(&scope, None, &overlay);
    assert_eq!(emitted.len(), 1);
    let emitted_schema = emitted[0]
        .raw_json_schema
        .as_ref()
        .expect("effective definitions project required description");
    assert!(emitted_schema["properties"]["description"].is_object());
    assert!(emitted_schema["properties"]["bgtask"].is_object());
    assert_eq!(
        emitted_schema["required"],
        json!(["path", "description"])
    );
    assert_eq!(
        registry
            .resolve_effective_tool(&scope, None, &overlay, "probe")
            .expect("effective resolution")
            .1,
        generated,
        "effective execution resolution keeps the raw executable definition"
    );
    let epoch = ToolCacheEpoch::new(1, registry.generation(), emitted)
        .expect("provider-projected effective baseline validates as a cache epoch");
    assert!(epoch.contains_name("probe"));

    let mut overlay = ToolOverlay::new();
    let mut unsafe_schema = base_raw_schema();
    unsafe_schema["maxProperties"] = json!(1);
    let message = error_message(overlay.insert("ext", SchemaTool::new(definition(unsafe_schema))));
    assert!(
        message.contains("maxProperties"),
        "overlay insert must reject unprovable projection with keyword diagnostic: {message}"
    );
    assert!(overlay.added().next().is_none());
}

#[test]
fn cache_epoch_verifies_canonical_framework_projection_fields() {
    let executable = definition(base_raw_schema());
    let projected = tool_json_schema(&executable);
    let projected_definition = |raw_json_schema: Value| ToolDefinition {
        raw_json_schema: Some(raw_json_schema),
        ..definition(base_raw_schema())
    };

    ToolCacheEpoch::new(1, 1, vec![executable])
        .expect("executable definitions remain valid epoch entries");
    ToolCacheEpoch::new(1, 1, vec![projected_definition(projected.clone())])
        .expect("canonical optional-description projection is a valid wire baseline");

    let registry = ToolRegistry::new();
    registry
        .register(SchemaTool::with_description_requirement(
            definition(base_raw_schema()),
            true,
        ))
        .expect("register raw tool requiring description");
    let scope = Scope::new_root(Map::new());
    let overlay = ToolOverlay::new();
    let registry_projection = registry.definitions_effective_scoped(&scope, None, &overlay);
    assert_eq!(registry_projection.len(), 1);
    assert_eq!(
        registry_projection[0]
            .raw_json_schema
            .as_ref()
            .expect("projected raw schema")["required"],
        json!(["path", "description"])
    );
    ToolCacheEpoch::new(1, registry.generation(), registry_projection)
        .expect("valid raw registry projection remains accepted");

    let mut required_projection = projected.clone();
    required_projection["required"] = json!(["path", "description"]);
    ToolCacheEpoch::new(1, 1, vec![projected_definition(required_projection)])
        .expect("canonical required-description projection is accepted");

    let rejected = |schema: Value| {
        matches!(
            ToolCacheEpoch::new(1, 1, vec![projected_definition(schema)]),
            Err(CoreError::External { .. })
        )
    };

    let mut bad_description = projected.clone();
    bad_description["properties"]["description"] = json!(false);
    assert!(rejected(bad_description));

    let mut weak_description = projected.clone();
    weak_description["properties"]["description"] = json!({"type": "string"});
    assert!(rejected(weak_description));

    let mut bad_bgtask = projected.clone();
    bad_bgtask["properties"]["bgtask"] = json!(false);
    assert!(rejected(bad_bgtask));

    let mut missing_bgtask = projected.clone();
    missing_bgtask["properties"]
        .as_object_mut()
        .expect("projected properties object")
        .remove("bgtask");
    assert!(rejected(missing_bgtask));

    let mut bgtask_required = projected.clone();
    bgtask_required["required"] = json!(["path", "bgtask"]);
    assert!(rejected(bgtask_required));

    let mut noncanonical_required_order = projected.clone();
    noncanonical_required_order["required"] = json!(["description", "path"]);
    assert!(rejected(noncanonical_required_order));

    let mut duplicate_description_required = projected;
    duplicate_description_required["required"] = json!(["path", "description", "description"]);
    assert!(rejected(duplicate_description_required));
}
