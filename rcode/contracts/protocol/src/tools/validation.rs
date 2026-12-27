//! Tool-definition validation and argument normalization.
//!
//! Spec: PROTO-API-04, PROTO-ACC-05

use super::{
    ParamType, ParameterSpec, ToolDefinition, RESERVED_TOOL_ARGUMENTS,
    TOOL_DESCRIPTION_MAX_SCALARS,
};
use rcode_core::{CoreError, CoreResult};
use serde_json::{Map, Value};
use std::collections::{HashMap, HashSet};
use std::fmt;

const DRAFT_2020_12_SCHEMA: &str = "https://json-schema.org/draft/2020-12/schema";
const DRAFT_2020_12_VOCABULARY_PREFIX: &str = "https://json-schema.org/draft/2020-12/vocab/";

/// Value-free failures from validating a tool definition or its arguments.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ToolDefinitionError {
    InvalidDefinition,
    InvalidArguments,
}

impl fmt::Display for ToolDefinitionError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidDefinition => "invalid tool definition",
            Self::InvalidArguments => "invalid tool arguments",
        })
    }
}

impl std::error::Error for ToolDefinitionError {}

const INVALID_TOOL_DESCRIPTION_GUIDANCE: &str = "provide a nonblank single-line phrase describing the intent, without explanation or repeating the command (at most 32 characters)";

fn description_error(message: String) -> CoreError {
    CoreError::External {
        extension: "rcode-protocol".to_string(),
        message,
    }
}

/// Validates a reserved top-level `description` framework argument.
///
/// Returns the validated phrase when supplied, `Ok(None)` when absent and optional, and an
/// actionable value-free error when `required` is true and the value is absent or whenever a
/// supplied value is not a nonblank single-line phrase of at most 32 Unicode scalar values.
///
/// Spec: PROTO-API-04
pub fn validate_tool_description(
    value: Option<&Value>,
    required: bool,
) -> CoreResult<Option<&str>> {
    let Some(value) = value else {
        if required {
            return Err(description_error(format!(
                "missing required tool description: {INVALID_TOOL_DESCRIPTION_GUIDANCE}"
            )));
        }
        return Ok(None);
    };
    let Value::String(description) = value else {
        return Err(description_error(format!(
            "invalid tool description: {INVALID_TOOL_DESCRIPTION_GUIDANCE}"
        )));
    };
    if description.trim().is_empty() {
        return Err(description_error(format!(
            "invalid tool description: {INVALID_TOOL_DESCRIPTION_GUIDANCE}"
        )));
    }
    let mut scalars = 0usize;
    for character in description.chars() {
        if character.is_control() || matches!(character, '\u{2028}' | '\u{2029}') {
            return Err(description_error(format!(
                "invalid tool description: {INVALID_TOOL_DESCRIPTION_GUIDANCE}"
            )));
        }
        scalars += 1;
        if scalars > TOOL_DESCRIPTION_MAX_SCALARS {
            return Err(description_error(format!(
                "invalid tool description: {INVALID_TOOL_DESCRIPTION_GUIDANCE}"
            )));
        }
    }
    Ok(Some(description.as_str()))
}

struct PreparedDefinition<'a> {
    parameters: HashMap<&'a str, &'a ParameterSpec>,
    validator: Option<jsonschema::Validator>,
    allows_additional_properties: bool,
}

impl ToolDefinition {
    /// Validates this descriptor and its defaults without parsing caller-supplied arguments.
    pub fn validate(&self) -> Result<(), ToolDefinitionError> {
        prepare_definition(self).map(|_| ())
    }

    /// Validates this descriptor, normalizes the owned input, and validates supplied and injected values.
    pub fn normalize_arguments(
        &self,
        mut arguments: Map<String, Value>,
    ) -> Result<Map<String, Value>, ToolDefinitionError> {
        let prepared = prepare_definition(self)?;

        if self
            .parameters
            .iter()
            .any(|parameter| parameter.required && !arguments.contains_key(&parameter.name))
        {
            return Err(ToolDefinitionError::InvalidArguments);
        }

        if !prepared.allows_additional_properties
            && arguments
                .keys()
                .any(|name| !prepared.parameters.contains_key(name.as_str()))
        {
            return Err(ToolDefinitionError::InvalidArguments);
        }

        for parameter in &self.parameters {
            if !parameter.required && !arguments.contains_key(&parameter.name) {
                if let Some(default) = &parameter.default {
                    arguments.insert(parameter.name.clone(), default.clone());
                }
            }
        }

        if let Some(validator) = prepared.validator {
            let instance = Value::Object(arguments);
            if !validator.is_valid(&instance) {
                return Err(ToolDefinitionError::InvalidArguments);
            }
            match instance {
                Value::Object(arguments) => Ok(arguments),
                _ => unreachable!("tool arguments are always an object"),
            }
        } else {
            if arguments.iter().any(|(name, value)| {
                prepared
                    .parameters
                    .get(name.as_str())
                    .is_none_or(|parameter| !matches_parameter_type(&parameter.param_type, value))
            }) {
                return Err(ToolDefinitionError::InvalidArguments);
            }
            Ok(arguments)
        }
    }
}

fn prepare_definition(
    definition: &ToolDefinition,
) -> Result<PreparedDefinition<'_>, ToolDefinitionError> {
    if definition.name.is_empty() {
        return Err(ToolDefinitionError::InvalidDefinition);
    }

    let mut parameters = HashMap::with_capacity(definition.parameters.len());
    for parameter in &definition.parameters {
        if parameter.name.is_empty()
            || parameters
                .insert(parameter.name.as_str(), parameter)
                .is_some()
        {
            return Err(ToolDefinitionError::InvalidDefinition);
        }
    }

    let (validator, allows_additional_properties) =
        if let Some(schema) = &definition.raw_json_schema {
            if !validate_schema_locations(schema) {
                return Err(ToolDefinitionError::InvalidDefinition);
            }
            let allows_additional_properties =
                raw_schema_metadata_matches(schema, &parameters)?;
            let validator = jsonschema::draft202012::options()
                .offline()
                .build(schema)
                .map_err(|_| ToolDefinitionError::InvalidDefinition)?;

            for parameter in &definition.parameters {
                if let Some(default) = &parameter.default {
                    if !default_matches_raw_schema(&validator, parameter, default) {
                        return Err(ToolDefinitionError::InvalidDefinition);
                    }
                }
            }

            (Some(validator), allows_additional_properties)
        } else {
            if definition.parameters.iter().any(|parameter| {
                parameter
                    .default
                    .as_ref()
                    .is_some_and(|default| !matches_parameter_type(&parameter.param_type, default))
            }) {
                return Err(ToolDefinitionError::InvalidDefinition);
            }
            (None, false)
        };

    Ok(PreparedDefinition {
        parameters,
        validator,
        allows_additional_properties,
    })
}

fn raw_schema_metadata_matches(
    schema: &Value,
    parameters: &HashMap<&str, &ParameterSpec>,
) -> Result<bool, ToolDefinitionError> {
    let root = schema
        .as_object()
        .ok_or(ToolDefinitionError::InvalidDefinition)?;
    if root.get("type").and_then(Value::as_str) != Some("object") {
        return Err(ToolDefinitionError::InvalidDefinition);
    }

    let properties = root
        .get("properties")
        .and_then(Value::as_object)
        .ok_or(ToolDefinitionError::InvalidDefinition)?;
    if properties.len() != parameters.len() {
        return Err(ToolDefinitionError::InvalidDefinition);
    }
    for (name, property_schema) in properties {
        let parameter = parameters
            .get(name.as_str())
            .ok_or(ToolDefinitionError::InvalidDefinition)?;
        let property_schema = property_schema
            .as_object()
            .ok_or(ToolDefinitionError::InvalidDefinition)?;
        if property_schema.get("type").and_then(Value::as_str)
            != Some(parameter_type_name(&parameter.param_type))
        {
            return Err(ToolDefinitionError::InvalidDefinition);
        }
    }

    let required: HashSet<&str> = match root.get("required") {
        None => HashSet::new(),
        Some(Value::Array(names)) => {
            let mut required = HashSet::with_capacity(names.len());
            for name in names {
                let name = name
                    .as_str()
                    .ok_or(ToolDefinitionError::InvalidDefinition)?;
                if !required.insert(name) {
                    return Err(ToolDefinitionError::InvalidDefinition);
                }
            }
            required
        }
        Some(_) => return Err(ToolDefinitionError::InvalidDefinition),
    };
    let expected_required = parameters
        .values()
        .filter(|parameter| parameter.required)
        .count();
    if required.len() != expected_required
        || parameters.iter().any(|(name, parameter)| {
            required.contains(name) != parameter.required
        })
    {
        return Err(ToolDefinitionError::InvalidDefinition);
    }

    Ok(root
        .get("additionalProperties")
        .is_some_and(|value| value != &Value::Bool(false)))
}

struct SchemaResource {
    root_path: String,
    anchors: HashSet<String>,
}

struct SchemaReference {
    resource: usize,
    reference: String,
}

fn validate_schema_locations(schema: &Value) -> bool {
    if !schema.is_object() {
        return false;
    }

    let mut resources = vec![SchemaResource {
        root_path: String::new(),
        anchors: HashSet::new(),
    }];
    let mut schema_locations = HashSet::new();
    let mut references = Vec::new();
    let mut pending = vec![(schema, String::new(), 0usize)];

    while let Some((schema, path, inherited_resource)) = pending.pop() {
        let Some(object) = schema.as_object() else {
            if !schema.is_boolean() {
                return false;
            }
            schema_locations.insert(path);
            continue;
        };

        let resource = if let Some(id) = object.get("$id") {
            if id.as_str().is_none() {
                return false;
            }
            if path.is_empty() {
                inherited_resource
            } else {
                resources.push(SchemaResource {
                    root_path: path.clone(),
                    anchors: HashSet::new(),
                });
                resources.len() - 1
            }
        } else {
            inherited_resource
        };
        schema_locations.insert(path.clone());

        if object
            .get("$schema")
            .is_some_and(|dialect| dialect.as_str() != Some(DRAFT_2020_12_SCHEMA))
        {
            return false;
        }

        if let Some(vocabularies) = object.get("$vocabulary") {
            let Some(vocabularies) = vocabularies.as_object() else {
                return false;
            };
            for (uri, required) in vocabularies {
                let Some(required) = required.as_bool() else {
                    return false;
                };
                if required && !supports_required_vocabulary(uri) {
                    return false;
                }
            }
        }

        for keyword in ["$anchor", "$dynamicAnchor"] {
            if let Some(anchor) = object.get(keyword) {
                let Some(anchor) = anchor.as_str() else {
                    return false;
                };
                if !is_valid_anchor_name(anchor)
                    || !resources[resource].anchors.insert(anchor.to_owned())
                {
                    return false;
                }
            }
        }

        for keyword in ["$ref", "$dynamicRef"] {
            if let Some(reference) = object.get(keyword) {
                let Some(reference) = reference.as_str() else {
                    return false;
                };
                if !reference.starts_with('#') || reference[1..].contains('#') {
                    return false;
                }
                references.push(SchemaReference {
                    resource,
                    reference: reference.to_owned(),
                });
            }
        }

        for keyword in [
            "$defs",
            "definitions",
            "dependentSchemas",
            "patternProperties",
            "properties",
        ] {
            if let Some(subschemas) = object.get(keyword) {
                let Some(subschemas) = subschemas.as_object() else {
                    if keyword == "definitions" {
                        continue;
                    }
                    return false;
                };
                let keyword_path = append_pointer_token(&path, keyword);
                for (name, subschema) in subschemas {
                    pending.push((
                        subschema,
                        append_pointer_token(&keyword_path, name),
                        resource,
                    ));
                }
            }
        }

        for keyword in [
            "additionalProperties",
            "contains",
            "contentSchema",
            "else",
            "if",
            "items",
            "not",
            "propertyNames",
            "then",
            "unevaluatedItems",
            "unevaluatedProperties",
        ] {
            if let Some(subschema) = object.get(keyword) {
                pending.push((
                    subschema,
                    append_pointer_token(&path, keyword),
                    resource,
                ));
            }
        }

        for keyword in ["allOf", "anyOf", "oneOf", "prefixItems"] {
            if let Some(subschemas) = object.get(keyword) {
                let Some(subschemas) = subschemas.as_array() else {
                    return false;
                };
                let keyword_path = append_pointer_token(&path, keyword);
                for (index, subschema) in subschemas.iter().enumerate() {
                    pending.push((
                        subschema,
                        append_pointer_token(&keyword_path, &index.to_string()),
                        resource,
                    ));
                }
            }
        }
    }

    references.iter().all(|reference| {
        fragment_reference_resolves(reference, &resources, &schema_locations)
    })
}

fn fragment_reference_resolves(
    reference: &SchemaReference,
    resources: &[SchemaResource],
    schema_locations: &HashSet<String>,
) -> bool {
    let Some(fragment) = percent_decode_fragment(&reference.reference[1..]) else {
        return false;
    };
    let resource = &resources[reference.resource];

    if fragment.is_empty() {
        return schema_locations.contains(&resource.root_path);
    }
    if !fragment.starts_with('/') {
        return resource.anchors.contains(&fragment);
    }

    let Some(tokens) = decode_json_pointer(&fragment) else {
        return false;
    };
    let mut target = resource.root_path.clone();
    for token in tokens {
        target = append_pointer_token(&target, &token);
    }
    schema_locations.contains(&target)
}

fn percent_decode_fragment(fragment: &str) -> Option<String> {
    let bytes = fragment.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let high = hex_value(*bytes.get(index + 1)?)?;
            let low = hex_value(*bytes.get(index + 2)?)?;
            decoded.push((high << 4) | low);
            index += 3;
        } else {
            decoded.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(decoded).ok()
}

fn hex_value(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

fn decode_json_pointer(pointer: &str) -> Option<Vec<String>> {
    let pointer = pointer.strip_prefix('/')?;
    pointer.split('/').map(decode_json_pointer_token).collect()
}

fn decode_json_pointer_token(token: &str) -> Option<String> {
    let mut decoded = String::with_capacity(token.len());
    let mut characters = token.chars();
    while let Some(character) = characters.next() {
        if character != '~' {
            decoded.push(character);
            continue;
        }
        match characters.next()? {
            '0' => decoded.push('~'),
            '1' => decoded.push('/'),
            _ => return None,
        }
    }
    Some(decoded)
}

fn append_pointer_token(path: &str, token: &str) -> String {
    let mut child = String::with_capacity(path.len() + token.len() + 1);
    child.push_str(path);
    child.push('/');
    child.push_str(&escape_json_pointer_token(token));
    child
}

fn is_valid_anchor_name(anchor: &str) -> bool {
    let mut bytes = anchor.bytes();
    matches!(bytes.next(), Some(b'A'..=b'Z' | b'a'..=b'z' | b'_'))
        && bytes.all(|byte| {
            byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.')
        })
}


fn supports_required_vocabulary(uri: &str) -> bool {
    if !uri.starts_with(DRAFT_2020_12_VOCABULARY_PREFIX) {
        return false;
    }

    matches!(
        uri,
        "https://json-schema.org/draft/2020-12/vocab/core"
            | "https://json-schema.org/draft/2020-12/vocab/applicator"
            | "https://json-schema.org/draft/2020-12/vocab/unevaluated"
            | "https://json-schema.org/draft/2020-12/vocab/validation"
            | "https://json-schema.org/draft/2020-12/vocab/meta-data"
            | "https://json-schema.org/draft/2020-12/vocab/format-annotation"
            | "https://json-schema.org/draft/2020-12/vocab/content"
    )
}

fn default_matches_raw_schema(
    validator: &jsonschema::Validator,
    parameter: &ParameterSpec,
    default: &Value,
) -> bool {
    let mut object = Map::new();
    object.insert(parameter.name.clone(), default.clone());
    let instance = Value::Object(object);
    let property_path = format!("/{}", escape_json_pointer_token(&parameter.name));

    let result = validator.iter_errors(&instance).all(|error| {
        let path = error.instance_path().to_string();
        !(path == property_path
            || path
                .strip_prefix(&property_path)
                .is_some_and(|suffix| suffix.starts_with('/')))
    });
    result
}

fn escape_json_pointer_token(token: &str) -> String {
    token.replace('~', "~0").replace('/', "~1")
}

/// Why a raw executable schema cannot safely accept the reserved framework arguments.
#[derive(Debug)]
pub(super) struct UnsafeProjection {
    keyword: &'static str,
    path: String,
}

impl UnsafeProjection {
    pub(super) fn keyword(&self) -> &'static str {
        self.keyword
    }

    pub(super) fn path(&self) -> &str {
        &self.path
    }
}

fn unsafe_projection(keyword: &'static str, path: String) -> UnsafeProjection {
    UnsafeProjection { keyword, path }
}

fn is_reserved_argument(name: &str) -> bool {
    RESERVED_TOOL_ARGUMENTS.contains(&name)
}

struct ProjectionResource {
    root_path: String,
    anchors: HashMap<String, String>,
}

struct ProjectionIndex<'a> {
    locations: HashMap<String, &'a Value>,
    resources: Vec<ProjectionResource>,
    resource_paths: HashMap<String, usize>,
}

impl<'a> ProjectionIndex<'a> {
    fn build(root: &'a Value) -> Self {
        let mut index = Self {
            locations: HashMap::new(),
            resources: vec![ProjectionResource {
                root_path: String::new(),
                anchors: HashMap::new(),
            }],
            resource_paths: HashMap::new(),
        };
        index.visit(root, String::new(), 0);
        index
    }

    fn visit(&mut self, schema: &'a Value, path: String, inherited_resource: usize) {
        self.locations.insert(path.clone(), schema);
        let Some(object) = schema.as_object() else {
            return;
        };
        let mut resource = inherited_resource;
        if object.get("$id").and_then(Value::as_str).is_some() && !path.is_empty() {
            self.resources.push(ProjectionResource {
                root_path: path.clone(),
                anchors: HashMap::new(),
            });
            resource = self.resources.len() - 1;
        }
        self.resource_paths.insert(path.clone(), resource);
        for keyword in ["$anchor", "$dynamicAnchor"] {
            if let Some(anchor) = object.get(keyword).and_then(Value::as_str) {
                self.resources[resource]
                    .anchors
                    .insert(anchor.to_string(), path.clone());
            }
        }

        for keyword in [
            "$defs",
            "definitions",
            "dependentSchemas",
            "patternProperties",
            "properties",
        ] {
            if let Some(subschemas) = object.get(keyword).and_then(Value::as_object) {
                let keyword_path = append_pointer_token(&path, keyword);
                for (name, subschema) in subschemas {
                    self.visit(subschema, append_pointer_token(&keyword_path, name), resource);
                }
            }
        }
        for keyword in [
            "additionalProperties",
            "contains",
            "contentSchema",
            "else",
            "if",
            "items",
            "not",
            "propertyNames",
            "then",
            "unevaluatedItems",
            "unevaluatedProperties",
        ] {
            if let Some(subschema) = object.get(keyword) {
                self.visit(subschema, append_pointer_token(&path, keyword), resource);
            }
        }
        for keyword in ["allOf", "anyOf", "oneOf", "prefixItems"] {
            if let Some(subschemas) = object.get(keyword).and_then(Value::as_array) {
                let keyword_path = append_pointer_token(&path, keyword);
                for (index, subschema) in subschemas.iter().enumerate() {
                    self.visit(
                        subschema,
                        append_pointer_token(&keyword_path, &index.to_string()),
                        resource,
                    );
                }
            }
        }
    }

    fn resource_at(&self, path: &str) -> usize {
        self.resource_paths.get(path).copied().unwrap_or(0)
    }

    fn resolve(&self, node_path: &str, reference: &str) -> Option<String> {
        if !reference.starts_with('#') || reference[1..].contains('#') {
            return None;
        }
        let resource = self.resources.get(self.resource_at(node_path))?;
        let fragment = percent_decode_fragment(&reference[1..])?;
        let target_path = if fragment.is_empty() {
            resource.root_path.clone()
        } else if !fragment.starts_with('/') {
            resource.anchors.get(&fragment)?.clone()
        } else {
            let tokens = decode_json_pointer(&fragment)?;
            let mut target = resource.root_path.clone();
            for token in tokens {
                target = append_pointer_token(&target, &token);
            }
            target
        };
        self.locations.contains_key(&target_path).then_some(target_path)
    }
}

struct ProjectionAnalyzer {
    visited: HashSet<(String, bool)>,
}

impl ProjectionAnalyzer {
    fn schema<'s>(index: &ProjectionIndex<'s>, path: &str) -> Option<&'s Value> {
        index.locations.get(path).copied()
    }

    fn check_schema<'s>(
        &mut self,
        index: &ProjectionIndex<'s>,
        schema_path: &str,
        projected: bool,
    ) -> Result<(), UnsafeProjection> {
        if !self.visited.insert((schema_path.to_string(), projected)) {
            return Ok(());
        }
        let Some(schema) = Self::schema(index, schema_path) else {
            return Ok(());
        };
        let Some(object) = schema.as_object() else {
            return Ok(());
        };
        let keyword_path = |keyword: &str| append_pointer_token(schema_path, keyword);

        for keyword in ["const", "enum", "maxProperties"] {
            if object.contains_key(keyword) {
                return Err(unsafe_projection(keyword, keyword_path(keyword)));
            }
        }

        if let Some(required) = object.get("required").and_then(Value::as_array) {
            if required.iter().any(|name| {
                name.as_str().is_some_and(is_reserved_argument)
            }) {
                return Err(unsafe_projection("required", keyword_path("required")));
            }
        }

        if let Some(properties) = object.get("properties").and_then(Value::as_object) {
            for reserved in RESERVED_TOOL_ARGUMENTS {
                if properties.contains_key(*reserved) {
                    return Err(unsafe_projection(
                        "properties",
                        append_pointer_token(&keyword_path("properties"), *reserved),
                    ));
                }
            }
        }

        if let Some(pattern_properties) = object.get("patternProperties") {
            let path = RESERVED_TOOL_ARGUMENTS
                .iter()
                .find_map(|reserved| {
                    pattern_properties
                        .as_object()
                        .is_some_and(|properties| properties.contains_key(*reserved))
                        .then_some(*reserved)
                })
                .map_or_else(
                    || keyword_path("patternProperties"),
                    |reserved| append_pointer_token(&keyword_path("patternProperties"), reserved),
                );
            return Err(unsafe_projection("patternProperties", path));
        }

        if !projected {
            if let Some(additional) = object.get("additionalProperties") {
                let accepts_bgtask = matches!(additional, Value::Bool(true))
                    || matches!(additional, Value::Object(map) if map.is_empty());
                if !accepts_bgtask {
                    return Err(unsafe_projection(
                        "additionalProperties",
                        keyword_path("additionalProperties"),
                    ));
                }
            }
            if object.contains_key("unevaluatedProperties") {
                return Err(unsafe_projection(
                    "unevaluatedProperties",
                    keyword_path("unevaluatedProperties"),
                ));
            }
        }

        if object.contains_key("propertyNames") {
            let property_names_path = keyword_path("propertyNames");
            if !self.property_name_schema_accepts(
                index,
                &property_names_path,
                &mut HashSet::new(),
            ) {
                return Err(unsafe_projection("propertyNames", property_names_path));
            }
        }

        if let Some(dependent_required) = object.get("dependentRequired").and_then(Value::as_object)
        {
            for reserved in RESERVED_TOOL_ARGUMENTS {
                if dependent_required.contains_key(*reserved) {
                    return Err(unsafe_projection(
                        "dependentRequired",
                        append_pointer_token(&keyword_path("dependentRequired"), *reserved),
                    ));
                }
            }
            for (trigger, required) in dependent_required {
                let Some(names) = required.as_array() else {
                    continue;
                };
                if let Some(reserved) = names.iter().find_map(|name| {
                    let name = name.as_str()?;
                    is_reserved_argument(name).then_some(name)
                }) {
                    return Err(unsafe_projection(
                        "dependentRequired",
                        append_pointer_token(
                            &append_pointer_token(&keyword_path("dependentRequired"), trigger),
                            reserved,
                        ),
                    ));
                }
            }
        }

        if let Some(dependent_schemas) = object.get("dependentSchemas").and_then(Value::as_object)
        {
            for reserved in RESERVED_TOOL_ARGUMENTS {
                if dependent_schemas.contains_key(*reserved) {
                    return Err(unsafe_projection(
                        "dependentSchemas",
                        append_pointer_token(&keyword_path("dependentSchemas"), *reserved),
                    ));
                }
            }
        }

        for keyword in ["not", "oneOf"] {
            if object.contains_key(keyword) {
                return Err(unsafe_projection(keyword, keyword_path(keyword)));
            }
        }
        if object.contains_key("if") && (object.contains_key("then") || object.contains_key("else"))
        {
            return Err(unsafe_projection("if", keyword_path("if")));
        }

        for keyword in ["$ref", "$dynamicRef"] {
            if let Some(reference) = object.get(keyword).and_then(Value::as_str) {
                let Some(target_path) = index.resolve(schema_path, reference) else {
                    let keyword = if keyword == "$ref" { "$ref" } else { "$dynamicRef" };
                    return Err(unsafe_projection(keyword, keyword_path(keyword)));
                };
                let projected = target_path.is_empty();
                self.check_schema(index, &target_path, projected)?;
            }
        }

        for keyword in ["allOf", "anyOf"] {
            if let Some(branches) = object.get(keyword).and_then(Value::as_array) {
                let branches_path = keyword_path(keyword);
                for branch_index in 0..branches.len() {
                    let branch_path =
                        append_pointer_token(&branches_path, &branch_index.to_string());
                    self.check_schema(index, &branch_path, false)?;
                }
            }
        }

        if let Some(dependent_schemas) = object.get("dependentSchemas").and_then(Value::as_object)
        {
            let schemas_path = keyword_path("dependentSchemas");
            for key in dependent_schemas.keys() {
                if is_reserved_argument(key) {
                    continue;
                }
                self.check_schema(
                    index,
                    &append_pointer_token(&schemas_path, key),
                    false,
                )?;
            }
        }
        Ok(())
    }

    fn property_name_schema_accepts<'s>(
        &self,
        index: &ProjectionIndex<'s>,
        schema_path: &str,
        visited: &mut HashSet<String>,
    ) -> bool {
        if !visited.insert(schema_path.to_string()) {
            return false;
        }
        let Some(schema) = Self::schema(index, schema_path) else {
            return false;
        };
        let Some(object) = schema.as_object() else {
            return matches!(schema, Value::Bool(true));
        };
        for keyword in ["$ref", "$dynamicRef"] {
            if let Some(reference) = object.get(keyword).and_then(Value::as_str) {
                let Some(target_path) = index.resolve(schema_path, reference) else {
                    return false;
                };
                let mut nested = visited.clone();
                if !self.property_name_schema_accepts(index, &target_path, &mut nested) {
                    return false;
                }
            }
        }
        if let Some(type_value) = object.get("type") {
            let accepts_string = match type_value {
                Value::String(value) => value == "string",
                Value::Array(values) => {
                    values.iter().any(|value| value.as_str() == Some("string"))
                }
                _ => false,
            };
            if !accepts_string {
                return false;
            }
        }
        if object.contains_key("const") {
            return false;
        }
        if let Some(enum_value) = object.get("enum") {
            let Some(values) = enum_value.as_array() else {
                return false;
            };
            if !RESERVED_TOOL_ARGUMENTS.iter().all(|reserved| {
                values
                    .iter()
                    .any(|value| value.as_str() == Some(*reserved))
            }) {
                return false;
            }
        }
        if let Some(min_length) = object.get("minLength") {
            let Some(min_length) = min_length.as_u64() else {
                return false;
            };
            if RESERVED_TOOL_ARGUMENTS.iter().any(|reserved| {
                (reserved.chars().count() as u64) < min_length
            }) {
                return false;
            }
        }
        if let Some(max_length) = object.get("maxLength") {
            let Some(max_length) = max_length.as_u64() else {
                return false;
            };
            if RESERVED_TOOL_ARGUMENTS.iter().any(|reserved| {
                (reserved.chars().count() as u64) > max_length
            }) {
                return false;
            }
        }
        if object.contains_key("pattern") {
            return false;
        }
        if let Some(all_of) = object.get("allOf") {
            let Some(branches) = all_of.as_array() else {
                return false;
            };
            let branches_path = append_pointer_token(schema_path, "allOf");
            for branch_index in 0..branches.len() {
                let branch_path =
                    append_pointer_token(&branches_path, &branch_index.to_string());
                let mut nested = visited.clone();
                if !self.property_name_schema_accepts(index, &branch_path, &mut nested) {
                    return false;
                }
            }
        }
        if let Some(any_of) = object.get("anyOf") {
            let Some(branches) = any_of.as_array() else {
                return false;
            };
            let branches_path = append_pointer_token(schema_path, "anyOf");
            let mut accepted = false;
            for branch_index in 0..branches.len() {
                let branch_path =
                    append_pointer_token(&branches_path, &branch_index.to_string());
                let mut nested = visited.clone();
                if self.property_name_schema_accepts(index, &branch_path, &mut nested) {
                    accepted = true;
                    break;
                }
            }
            if !accepted {
                return false;
            }
        }
        if object.contains_key("oneOf") || object.contains_key("not") {
            return false;
        }
        if object.contains_key("if")
            && (object.contains_key("then") || object.contains_key("else"))
        {
            return false;
        }
        true
    }
}

/// Proves that adding the reserved framework `description` and `bgtask` properties cannot
/// reject any argument map that the raw executable schema otherwise accepted.
pub(super) fn validate_framework_projection(
    definition: &ToolDefinition,
) -> Result<(), UnsafeProjection> {
    let Some(schema) = &definition.raw_json_schema else {
        return Ok(());
    };
    let index = ProjectionIndex::build(schema);
    let mut analyzer = ProjectionAnalyzer {
        visited: HashSet::new(),
    };
    analyzer.check_schema(&index, "", true)
}

fn parameter_type_name(param_type: &ParamType) -> &'static str {
    match param_type {
        ParamType::String => "string",
        ParamType::Integer => "integer",
        ParamType::Number => "number",
        ParamType::Boolean => "boolean",
        ParamType::Array => "array",
        ParamType::Object => "object",
    }
}

fn matches_parameter_type(param_type: &ParamType, value: &Value) -> bool {
    match param_type {
        ParamType::String => value.is_string(),
        ParamType::Integer => value.as_number().is_some_and(|number| {
            number.as_i64().is_some()
                || number.as_u64().is_some()
                || number.as_f64().is_some_and(|number| number.fract() == 0.0)
        }),
        ParamType::Number => value.is_number(),
        ParamType::Boolean => value.is_boolean(),
        ParamType::Array => value.is_array(),
        ParamType::Object => value.is_object(),
    }
}
