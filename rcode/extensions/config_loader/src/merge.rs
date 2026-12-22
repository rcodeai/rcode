//! Pure, schema-agnostic TOML/environment merging (`CFG-DEC-01`).
//!
//! This module performs no I/O: the loader reads files and environment values through
//! injectable seams, then hands the raw data to these deterministic transformations
//! (`CFG-API-02`, `CFG-EXC-01`, `CTR-INV-07`).

use super::{
    loader_diagnostic, ConfigLoaderConfig, SelectedPath, CONFIG_PATH_RESOLVER,
    DEFAULT_ENV_PREFIX, NAMESPACE,
};
use rcode_core::{
    ConfigDiagnostic, ConfigDocument, ConfigResolutionContext, ConfigValueError,
    ConfigValueErrorKind, CoreError, CoreResult, DurationResolver, DurationUnit,
};
use serde_json::{Map, Value};
use std::path::PathBuf;
use toml::Value as TomlValue;

/// Captured structured environment inputs used to reproduce one accepted source bundle.
///
/// Raw values stay private to the loader; assignment paths record whole environment writes,
/// which replace lower-layer subtrees rather than recursively merging like presets.
#[derive(Clone, Default, PartialEq, Eq)]
pub(crate) struct EnvironmentSample {
    variables: Vec<(String, String)>,
    assignments: Vec<Vec<String>>,
}

impl EnvironmentSample {
    pub(crate) fn new(
        variables: Vec<(String, String)>,
        assignments: Vec<Vec<String>>,
    ) -> Self {
        Self { variables, assignments }
    }

    pub(crate) fn variables(&self) -> &[(String, String)] {
        &self.variables
    }

    pub(crate) fn assignments(&self) -> &[Vec<String>] {
        &self.assignments
    }
}


/// Owner-static duration conversion for `config_loader.debounce_ms`.
const DEBOUNCE_RESOLVER: DurationResolver = DurationResolver::new(DurationUnit::Milliseconds);
/// Static field label used for value-free resolver diagnostics.
const PATH_FIELD: &str = "config_loader.path";
const DEBOUNCE_FIELD: &str = "config_loader.debounce_ms";

pub(crate) type DiagnosticResult<T> = Result<T, ConfigDiagnostic>;

fn path_value_diagnostic(error: ConfigValueError) -> ConfigDiagnostic {
    match error.kind() {
        ConfigValueErrorKind::InvalidType => loader_diagnostic(
            "path",
            "type",
            "set config_loader.path to a string naming a single configuration file",
        ),
        ConfigValueErrorKind::MissingHome => loader_diagnostic(
            "path",
            "home",
            "make a home directory available or use an absolute configuration file path",
        ),
        _ => loader_diagnostic(
            "path",
            "value",
            "set config_loader.path to a single configuration file path",
        ),
    }
}

fn debounce_value_diagnostic(error: ConfigValueError) -> ConfigDiagnostic {
    match error.kind() {
        ConfigValueErrorKind::InvalidType => loader_diagnostic(
            "debounce_ms",
            "type",
            "set debounce_ms to a nonnegative integer in milliseconds or a duration string such as 20ms, 1s, or 2m",
        ),
        ConfigValueErrorKind::InvalidSyntax => loader_diagnostic(
            "debounce_ms",
            "syntax",
            "use a nonnegative integer followed by one case-sensitive unit ms, s, m, h, or d",
        ),
        ConfigValueErrorKind::UnsupportedUnit => loader_diagnostic(
            "debounce_ms",
            "unit",
            "use one of the duration units ms, s, m, h, or d",
        ),
        ConfigValueErrorKind::InvalidValue => loader_diagnostic(
            "debounce_ms",
            "value",
            "use a nonnegative whole number of milliseconds",
        ),
        ConfigValueErrorKind::Overflow => loader_diagnostic(
            "debounce_ms",
            "overflow",
            "use a smaller whole number of milliseconds",
        ),
        ConfigValueErrorKind::InexactConversion => loader_diagnostic(
            "debounce_ms",
            "conversion",
            "use a whole millisecond value; fractional seconds are not allowed",
        ),
        ConfigValueErrorKind::MissingHome => loader_diagnostic(
            "debounce_ms",
            "value",
            "use a nonnegative whole number of milliseconds",
        ),
    }
}

/// Resolves a path field only after validating its original platform-specific selector shape.
pub(crate) fn resolve_path_value(
    value: &Value,
    context: &ConfigResolutionContext,
) -> DiagnosticResult<PathBuf> {
    if let Some(raw) = value.as_str() {
        validate_path_shape(raw)?;
    }
    CONFIG_PATH_RESOLVER
        .resolve(value, PATH_FIELD, context)
        .map_err(path_value_diagnostic)
}

/// Rejects directory-shaped selector spellings without normalizing or consulting the filesystem.
pub(crate) fn validate_path_shape(raw: &str) -> DiagnosticResult<()> {
    let invalid = raw.chars().last().is_some_and(is_path_separator)
        || matches!(raw.rsplit(is_path_separator).next(), Some("." | ".."));
    if invalid {
        return Err(loader_diagnostic(
            "path",
            "shape",
            "path must identify a file; remove any trailing separator or final '.' or '..' component",
        ));
    }
    Ok(())
}

#[cfg(windows)]
fn is_path_separator(character: char) -> bool {
    matches!(character, '/' | '\\')
}

#[cfg(not(windows))]
fn is_path_separator(character: char) -> bool {
    character == '/'
}

pub(crate) fn debounce_ms_from(value: &Value) -> DiagnosticResult<u64> {
    DEBOUNCE_RESOLVER
        .resolve(value, DEBOUNCE_FIELD)
        .map_err(debounce_value_diagnostic)
}

pub(crate) fn path_value_from(
    value: Option<&Value>,
    default: Option<PathBuf>,
    context: &ConfigResolutionContext,
) -> DiagnosticResult<Option<PathBuf>> {
    match value {
        None => Ok(default),
        Some(Value::Null) => Ok(None),
        Some(value) => resolve_path_value(value, context).map(Some),
    }
}

pub(crate) fn watch_enabled_value_from(
    value: Option<&Value>,
    default: bool,
) -> DiagnosticResult<bool> {
    match value {
        None => Ok(default),
        Some(Value::Bool(value)) => Ok(*value),
        Some(_) => Err(loader_diagnostic(
            "watch_enabled",
            "type",
            "set watch_enabled to true or false",
        )),
    }
}

pub(crate) fn debounce_ms_value_from(
    value: Option<&Value>,
    default: u64,
) -> DiagnosticResult<u64> {
    value.map_or(Ok(default), debounce_ms_from)
}

pub(crate) fn env_prefix_value_from(
    value: Option<&Value>,
    default: String,
) -> DiagnosticResult<String> {
    match value {
        None => Ok(default),
        Some(Value::String(value)) => Ok(value.clone()),
        Some(_) => Err(loader_diagnostic(
            "env_prefix",
            "type",
            "set env_prefix to a string prefix, or an empty string to disable environment overrides",
        )),
    }
}

/// Why a TOML source could not become a schema-agnostic configuration document.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TomlParseError {
    Syntax,
    RootNotTable,
    InvalidNumber,
}

/// Parses a TOML document into the schema-agnostic root configuration map.
///
/// Datetimes are represented as their canonical TOML string form because JSON has no
/// datetime primitive. Non-finite floats are rejected rather than silently corrupted.
pub(crate) fn parse_toml_document(
    contents: &str,
) -> Result<ConfigDocument, TomlParseError> {
    let root: TomlValue = toml::from_str(contents).map_err(|_| TomlParseError::Syntax)?;
    match toml_to_json(root).map_err(|_| TomlParseError::InvalidNumber)? {
        Value::Object(document) => Ok(document),
        _ => Err(TomlParseError::RootNotTable),
    }
}

pub(crate) fn toml_to_json(value: TomlValue) -> Result<Value, String> {
    Ok(match value {
        TomlValue::String(value) => Value::String(value),
        TomlValue::Integer(value) => Value::Number(value.into()),
        TomlValue::Float(value) => {
            let number = serde_json::Number::from_f64(value).ok_or_else(|| {
                format!("TOML float value '{value}' cannot be represented as JSON")
            })?;
            Value::Number(number)
        }
        TomlValue::Boolean(value) => Value::Bool(value),
        TomlValue::Datetime(value) => Value::String(value.to_string()),
        TomlValue::Array(values) => Value::Array(
            values
                .into_iter()
                .map(toml_to_json)
                .collect::<Result<Vec<_>, _>>()?,
        ),
        TomlValue::Table(table) => {
            let mut object = Map::new();
            for (key, value) in table {
                object.insert(key, toml_to_json(value)?);
            }
            Value::Object(object)
        }
    })
}

/// Deep-merges `overlay` into `target`; later layers win per leaf, objects merge recursively.
///
/// Layer precedence is `TOML < Preset Initial < Environment` (`CFG-API-02`, `CTR-INV-04`).
pub(crate) fn merge_document(target: &mut ConfigDocument, overlay: ConfigDocument) {
    for (key, value) in overlay {
        match target.entry(key) {
            serde_json::map::Entry::Occupied(mut entry) => merge_value(entry.get_mut(), value),
            serde_json::map::Entry::Vacant(entry) => {
                entry.insert(value);
            }
        }
    }
}

fn merge_value(target: &mut Value, overlay: Value) {
    match (target, overlay) {
        (Value::Object(target_map), Value::Object(overlay_map)) => {
            for (key, value) in overlay_map {
                match target_map.entry(key) {
                    serde_json::map::Entry::Occupied(mut entry) => {
                        merge_value(entry.get_mut(), value)
                    }
                    serde_json::map::Entry::Vacant(entry) => {
                        entry.insert(value);
                    }
                }
            }
        }
        (target, overlay) => *target = overlay,
    }
}


/// Applies structured environment assignments and reports their exact normalized paths.
///
/// Unlike preset overrides, each environment entry assigns the value at its complete path;
/// an object assignment therefore masks every lower-layer descendant, including missing keys.
pub(crate) fn apply_env_overrides_with_assignments(
    document: &mut ConfigDocument,
    variables: &[(String, String)],
    prefix: &str,
) -> Vec<Vec<String>> {
    apply_env_overrides_inner(document, variables, prefix)
}

fn apply_env_overrides_inner(
    document: &mut ConfigDocument,
    variables: &[(String, String)],
    prefix: &str,
) -> Vec<Vec<String>> {
    if prefix.is_empty() {
        return Vec::new();
    }

    let mut overrides = Vec::new();
    let mut assignments = Vec::new();
    for (name, raw) in variables {
        let Some(remainder) = name.strip_prefix(prefix) else {
            continue;
        };
        if remainder.is_empty() {
            continue;
        }
        let segments: Vec<&str> = remainder.split("__").collect();
        if segments.len() < 2 || segments.iter().any(|segment| segment.is_empty()) {
            continue;
        }
        let path = segments
            .iter()
            .map(|segment| segment.to_ascii_lowercase())
            .collect::<Vec<_>>();
        assignments.push(path.clone());
        overrides.push((path, parse_environment_value(raw)));
    }

    // Deterministic application order independent of platform environment iteration order.
    overrides.sort_by(|left, right| left.0.cmp(&right.0));
    assignments.sort();
    assignments.dedup();
    for (path, value) in overrides {
        insert_nested_map(document, &path, value);
    }
    assignments
}

fn parse_environment_value(raw: &str) -> Value {
    serde_json::from_str(raw).unwrap_or_else(|_| Value::String(raw.to_string()))
}

/// True when a structured environment override targets `config_loader.env_prefix`.
///
/// The field selects which environment variables are treated as overrides, so allowing an
/// override to replace it would be self-referential (`CFG-API-02`). Segment validation and
/// ASCII case normalization mirror [`apply_env_overrides`]; malformed names and an empty
/// prefix (overrides disabled) are not candidates.
pub(crate) fn env_attempts_env_prefix_override(
    variables: &[(String, String)],
    prefix: &str,
) -> bool {
    env_targets_field(variables, prefix, "env_prefix")
}

/// True when a normal structured environment override targets `config_loader.path`.
///
/// The exact fixed bootstrap variable must be excluded by the caller before this check;
/// every other prefixed spelling that normalizes to the path field is rejected
/// (`CFG-API-02`, `CFG-API-05`).
pub(crate) fn env_attempts_path_override(
    variables: &[(String, String)],
    prefix: &str,
) -> bool {
    env_targets_field(variables, prefix, "path")
}

fn env_targets_field(
    variables: &[(String, String)],
    prefix: &str,
    field: &str,
) -> bool {
    if prefix.is_empty() {
        return false;
    }
    variables.iter().any(|(name, _)| {
        let Some(remainder) = name.strip_prefix(prefix) else {
            return false;
        };
        if remainder.is_empty() {
            return false;
        }
        let mut segments = remainder.split("__");
        let Some(section) = segments.next() else {
            return false;
        };
        let Some(key) = segments.next() else {
            return false;
        };
        if section.is_empty() || key.is_empty() || segments.any(|segment| segment.is_empty()) {
            return false;
        }
        section.eq_ignore_ascii_case(NAMESPACE) && key.eq_ignore_ascii_case(field)
    })
}

/// True when a parsed TOML document defines the owning namespace's `path` key.
///
/// The key is forbidden in the selected TOML regardless of value or whether it equals the
/// selected path; a non-object section has no path key and is rejected by normal schema
/// validation instead (`CFG-API-02`, `CFG-API-05`).
pub(crate) fn toml_defines_path(document: &ConfigDocument) -> bool {
    document
        .get(NAMESPACE)
        .and_then(Value::as_object)
        .is_some_and(|section| section.contains_key("path"))
}

fn insert_nested_map(map: &mut Map<String, Value>, path: &[String], value: Value) {
    let Some((segment, remainder)) = path.split_first() else {
        return;
    };
    if remainder.is_empty() {
        map.insert(segment.clone(), value);
        return;
    }
    let child = map
        .entry(segment.clone())
        .or_insert_with(|| Value::Object(Map::new()));
    if !child.is_object() {
        *child = Value::Object(Map::new());
    }
    if let Some(child_map) = child.as_object_mut() {
        insert_nested_map(child_map, remainder, value);
    }
}

/// Reads only `path` from the preset layer for startup source resolution (`CFG-API-01`).
///
/// Other loader fields are intentionally not deserialized here so environment overrides can
/// repair them with higher precedence before the final full-section validation. An absent or
/// non-object section yields no configured path; the explicit `RCODE_CONFIG` and default
/// probes still apply. The returned raw spelling is retained for snapshot/comparator use while
/// `resolved` is the statically declared `ExpandHome` conversion (`CFG-API-02`).
pub(crate) fn configured_path_from(
    document: &ConfigDocument,
    context: &ConfigResolutionContext,
) -> DiagnosticResult<Option<SelectedPath>> {
    let Some(value) = document
        .get(NAMESPACE)
        .and_then(Value::as_object)
        .and_then(|section| section.get("path"))
    else {
        return Ok(None);
    };
    match value {
        Value::Null => Ok(None),
        Value::String(raw) => {
            let resolved = resolve_path_value(value, context)?;
            Ok(Some(SelectedPath { raw: PathBuf::from(raw), resolved }))
        }
        _ => Err(loader_diagnostic(
            "path",
            "type",
            "set config_loader.path to a string naming a single configuration file",
        )),
    }
}

/// Reads only the structured env prefix from the pre-environment layers.
///
/// This deliberately does not fully deserialize `ConfigLoaderConfig`: environment overrides
/// have the highest precedence and may repair other fields in a lower-precedence section. A
/// non-object section falls back to the default here and is still rejected by the final
/// full-section parse when no higher layer replaces it (`CFG-API-02`, `CTR-INV-04`).
pub(crate) fn env_prefix_from(document: &ConfigDocument) -> DiagnosticResult<String> {
    match document
        .get(NAMESPACE)
        .and_then(|section| section.get("env_prefix"))
    {
        None => Ok(DEFAULT_ENV_PREFIX.to_string()),
        Some(Value::String(prefix)) => Ok(prefix.clone()),
        Some(_) => Err(loader_diagnostic(
            "env_prefix",
            "type",
            "set env_prefix to a string prefix, or an empty string to disable environment overrides",
        )),
    }
}

/// Deserializes the owning `"config_loader"` section with crate defaults for absent fields,
/// then applies the owner-static `ExpandHome` path and `Duration` conversions.
///
/// Raw documents remain untouched: the returned value is an owner-local resolved view used by
/// startup, validation, and runtime readers. Unit strings never pass through the derived
/// `u64` serde field; only the raw JSON value reaches [`DurationResolver`].
pub(crate) fn loader_config_diagnostic(
    document: &ConfigDocument,
    context: &ConfigResolutionContext,
) -> DiagnosticResult<ConfigLoaderConfig> {
    let Some(section) = document.get(NAMESPACE) else {
        return Ok(ConfigLoaderConfig::default());
    };
    let Some(object) = section.as_object() else {
        return Err(loader_diagnostic(
            "",
            "section_type",
            "make config_loader a table of loader settings",
        ));
    };
    let defaults = ConfigLoaderConfig::default();

    let path = path_value_from(object.get("path"), defaults.path, context)?;
    let watch_enabled =
        watch_enabled_value_from(object.get("watch_enabled"), defaults.watch_enabled)?;
    let debounce_ms = debounce_ms_value_from(object.get("debounce_ms"), defaults.debounce_ms)?;
    let env_prefix = env_prefix_value_from(object.get("env_prefix"), defaults.env_prefix)?;

    Ok(ConfigLoaderConfig { path, watch_enabled, debounce_ms, env_prefix })
}

pub(crate) fn loader_config_from(
    document: &ConfigDocument,
    context: &ConfigResolutionContext,
) -> CoreResult<ConfigLoaderConfig> {
    loader_config_diagnostic(document, context).map_err(|diagnostic| {
        CoreError::Config(diagnostic.to_string())
    })
}
