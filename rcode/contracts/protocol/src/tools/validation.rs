//! Tool-definition validation and argument normalization.
//!
//! Spec: PROTO-API-04, PROTO-ACC-05

use super::{ParamType, ParameterSpec, ToolDefinition};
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
