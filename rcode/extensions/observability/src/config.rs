//! Hot-reloadable `"observability"` configuration namespace.
//!
//! Spec: OBS-API-02, OBS-API-04, OBS-ACC-02, OBS-ACC-08

use rcode_core::{
    ConfigDiagnostic, ConfigDocument, ConfigPath, ConfigResolutionContext, ConfigValueError,
    ConfigValueErrorKind, CoreError, CoreResult, PathExpansion, PathResolver,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;
use std::path::{Path, PathBuf};

/// Configuration namespace owned by `rcode-observability`.
///
/// Spec: OBS-API-02
pub(crate) const NAMESPACE: &str = "observability";

/// Fallback used when the configured `EnvFilter` directive string is invalid; the startup
/// validation pass still rejects the offending configuration snapshot.
///
/// Spec: OBS-API-02, OBS-ACC-02
pub(crate) const DEFAULT_LOG_FILTER: &str = "info";

/// Text/JSON formatting for the installed tracing subscriber.
///
/// Spec: OBS-API-02
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LogFormat {
    Compact,
    Pretty,
    Json,
}

/// Hot-reloadable configuration for the `"observability"` namespace.
///
/// Missing fields fall back to [`ObservabilityConfig::default`] so a partial section such as
/// `{ log_filter = "debug" }` remains valid.
///
/// Spec: OBS-API-02
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ObservabilityConfig {
    /// Tracing `EnvFilter` directive string (e.g., `"info,rcode_core=debug"`). Hot-reloadable live.
    pub log_filter: String,
    /// Log output format (`compact`, `pretty`, or `json`). Restart-required.
    pub format: LogFormat,
    /// Optional log file path; when `None`, writes to stderr (never stdout).
    pub log_file: Option<PathBuf>,
    /// Enables recording of provider token-usage metrics.
    pub track_token_usage: bool,
    /// Enables recording of tool execution latency metrics.
    pub track_tool_latency: bool,
    /// Enables recording of subagent execution-tree metrics.
    pub track_subagent_tree: bool,
}

impl Default for ObservabilityConfig {
    fn default() -> Self {
        Self {
            log_filter: DEFAULT_LOG_FILTER.to_string(),
            format: LogFormat::Compact,
            log_file: None,
            track_token_usage: true,
            track_tool_latency: true,
            track_subagent_tree: true,
        }
    }
}

/// Stable comparator ID for the restart-required `["observability", "format"]` path.
///
/// Spec: OBS-API-04, OBS-DEC-05
pub(crate) const FORMAT_COMPARATOR_ID: &str = "observability.format";

/// Stable comparator ID for the restart-required `["observability", "log_file"]` path.
///
/// Spec: OBS-API-04, OBS-DEC-05
pub(crate) const LOG_FILE_COMPARATOR_ID: &str = "observability.log_file";

/// Static raw-field label used by value-free resolution failures.
const LOG_FILE_FIELD: &str = "log_file";

/// The declared `ExpandHome` resolution policy for `log_file`.
const LOG_FILE_RESOLVER: PathResolver = PathResolver::new(PathExpansion::ExpandHome);

/// Samples the process home directory once for the owner's resolution lifetime.
///
/// The value is captured as a native [`PathBuf`] by the extension constructor and never
/// re-read from the environment during loading, validation, or reload.
pub(crate) fn system_home() -> Option<PathBuf> {
    #[cfg(windows)]
    const VARIABLE: &str = "USERPROFILE";
    #[cfg(not(windows))]
    const VARIABLE: &str = "HOME";
    std::env::var_os(VARIABLE)
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
}

/// Resolves one present, non-null raw `log_file` value through the declared `ExpandHome` policy.
///
/// An absent field or explicit `null` leaves the stderr sink untouched. Only a present raw value
/// is handed to the resolver.
pub(crate) fn resolve_log_file(
    value: Option<&Value>,
    context: &ConfigResolutionContext,
) -> Result<Option<PathBuf>, ConfigValueError> {
    match value {
        None | Some(Value::Null) => Ok(None),
        Some(value) => LOG_FILE_RESOLVER
            .resolve(value, LOG_FILE_FIELD, context)
            .map(Some),
    }
}
pub(crate) fn is_file_shaped_path(path: &str) -> bool {
    if path == "~" || path.chars().last().is_some_and(is_path_separator) {
        return false;
    }
    !matches!(path.rsplit(is_path_separator).next().unwrap_or(path), "." | "..")
}
fn is_path_separator(character: char) -> bool {
    #[cfg(windows)]
    {
        matches!(character, '/' | '\\')
    }
    #[cfg(not(windows))]
    {
        character == '/'
    }
}

fn diagnostic(
    field: &'static str,
    code: &'static str,
    guidance: &'static str,
) -> ConfigDiagnostic {
    ConfigDiagnostic::new(NAMESPACE, field, code, guidance)
}

fn value_error_guidance(kind: ConfigValueErrorKind) -> &'static str {
    match kind {
        ConfigValueErrorKind::InvalidType => "use a file path string or null",
        ConfigValueErrorKind::InvalidSyntax => "use a valid file path",
        ConfigValueErrorKind::UnsupportedUnit => "use a valid file path",
        ConfigValueErrorKind::InvalidValue => "use a valid file path",
        ConfigValueErrorKind::MissingHome => {
            "set a home directory or use a file path without a leading ~"
        }
        ConfigValueErrorKind::Overflow => "use a shorter file path",
        ConfigValueErrorKind::InexactConversion => "use a valid file path",
    }
}

/// Classifies one invalid raw candidate into the narrowest public field diagnostic.
///
/// Called only after owner evaluation rejects a candidate, so it never duplicates a successful
/// parse and never exposes submitted values or arbitrary parser errors.
pub(crate) fn diagnose_invalid_section(
    document: &ConfigDocument,
    context: &ConfigResolutionContext,
) -> Option<ConfigDiagnostic> {
    let section = match document.get(NAMESPACE) {
        None => return None,
        Some(Value::Object(section)) => section,
        Some(_) => {
            return Some(diagnostic(
                "",
                "invalid_section",
                "configure observability as a table of named fields",
            ))
        }
    };
    if let Some(value) = section.get("log_filter") {
        if !value.is_string() {
            return Some(diagnostic(
                "log_filter",
                "invalid_type",
                "use a string tracing filter directive",
            ));
        }
    }
    if let Some(value) = section.get("format") {
        if !value.is_string() {
            return Some(diagnostic(
                "format",
                "invalid_type",
                "use \"compact\", \"pretty\", or \"json\"",
            ));
        }
        if !matches!(value.as_str(), Some("compact" | "pretty" | "json")) {
            return Some(diagnostic(
                "format",
                "invalid_value",
                "use \"compact\", \"pretty\", or \"json\"",
            ));
        }
    }
    if let Some(value) = section.get("log_file") {
        match value {
            Value::Null => {}
            Value::String(path) => {
                if !is_file_shaped_path(path) {
                    return Some(diagnostic(
                        "log_file",
                        "directory_shaped",
                        "use a file path, not a directory-shaped path",
                    ));
                }
                if let Err(error) = resolve_log_file(Some(value), context) {
                    return Some(diagnostic(
                        LOG_FILE_FIELD,
                        error.kind().code(),
                        value_error_guidance(error.kind()),
                    ));
                }
            }
            _ => {
                return Some(diagnostic(
                    "log_file",
                    "invalid_type",
                    "use a file path string or null",
                ))
            }
        }
    }
    for field in [
        "track_token_usage",
        "track_tool_latency",
        "track_subagent_tree",
    ] {
        if let Some(value) = section.get(field) {
            if !value.is_boolean() {
                return Some(diagnostic(field, "invalid_type", "use true or false"));
            }
        }
    }
    None
}



/// Owner-local raw-read failure: a malformed section or failed typed field resolution.
#[derive(Debug)]
pub(crate) enum ConfigReadError {
    /// The raw section could not be deserialized as the owner configuration type.
    Section,
    /// A present raw field failed the declared resolver.
    Value(ConfigValueError),
    /// The configured output path names a directory rather than a file.
    DirectoryShapedPath,
}

impl fmt::Display for ConfigReadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Section => {
                write!(formatter, "invalid '{NAMESPACE}' configuration section")
            }
            Self::Value(error) => write!(formatter, "{error}"),
            Self::DirectoryShapedPath => {
                write!(formatter, "observability.log_file must name a file")
            }
        }
    }
}

impl From<ConfigReadError> for CoreError {
    fn from(error: ConfigReadError) -> Self {
        CoreError::Config(error.to_string())
    }
}


/// Borrows the `"observability"` section, treating an absent section as all-defaults.
fn section(document: &ConfigDocument) -> CoreResult<Option<&ConfigDocument>> {
    match document.get(NAMESPACE) {
        None => Ok(None),
        Some(serde_json::Value::Object(section)) => Ok(Some(section)),
        Some(_) => Err(CoreError::Config(
            "observability configuration section must be an object".to_string(),
        )),
    }
}

/// Normalizes the path-local `format` value: an absent section or field defaults to `Compact`.
fn format_at(document: &ConfigDocument) -> CoreResult<LogFormat> {
    let Some(section) = section(document)? else {
        return Ok(LogFormat::Compact);
    };
    match section.get("format") {
        None => Ok(LogFormat::Compact),
        Some(value) => LogFormat::deserialize(value).map_err(|_| {
            CoreError::Config("observability.format is not a valid log format".to_string())
        }),
    }
}

/// Normalizes the path-local `log_file` value: an absent section, an omitted field, and an
/// explicit `null` all mean the stderr sink. Paths borrow their document and are never touched.
fn log_file_at(document: &ConfigDocument) -> CoreResult<Option<&Path>> {
    let Some(section) = section(document)? else {
        return Ok(None);
    };
    match section.get("log_file") {
        None | Some(serde_json::Value::Null) => Ok(None),
        Some(serde_json::Value::String(path)) if is_file_shaped_path(path) => {
            Ok(Some(Path::new(path)))
        }
        Some(serde_json::Value::String(_)) => Err(CoreError::Config(
            "observability.log_file must name a file".to_string(),
        )),
        Some(_) => Err(CoreError::Config(
            "observability.log_file must be a string or null".to_string(),
        )),
    }
}

/// Pure restart comparator for `["observability", "format"]` (`OBS-API-04`, `OBS-DEC-05`).
///
/// Unknown keys are ignored as serde ignores them, and a malformed section or value reports a
/// value-free error.
pub(crate) fn format_comparator(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    _path: &ConfigPath,
) -> CoreResult<bool> {
    Ok(format_at(active)? == format_at(desired)?)
}

/// Pure restart comparator for `["observability", "log_file"]` (`OBS-API-04`, `OBS-DEC-05`).
///
/// Normalization is schema/default-based and path equality is lexical; no canonicalization,
/// symlink resolution, existence check, open, or read occurs.
pub(crate) fn log_file_comparator(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    _path: &ConfigPath,
) -> CoreResult<bool> {
    Ok(log_file_at(active)? == log_file_at(desired)?)
}


#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn document(section: Value) -> ConfigDocument {
        let mut document = ConfigDocument::new();
        document.insert(NAMESPACE.to_string(), section);
        document
    }

    fn context(home: Option<&str>) -> ConfigResolutionContext {
        ConfigResolutionContext::new(home.map(PathBuf::from))
    }

    #[test]
    fn resolver_expands_a_leading_home_reference() {
        let raw = json!("~/logs/rcode.log");
        assert_eq!(
            resolve_log_file(Some(&raw), &context(Some("/home/user"))).expect("resolve"),
            Some(PathBuf::from("/home/user/logs/rcode.log"))
        );
    }

    #[test]
    fn resolver_preserves_null_and_literal_path_behavior() {
        let null = Value::Null;
        assert_eq!(resolve_log_file(Some(&null), &context(None)).expect("null"), None);

        let literal = json!("~user/logs/rcode.log");
        assert_eq!(
            resolve_log_file(Some(&literal), &context(None)).expect("literal path"),
            Some(PathBuf::from("~user/logs/rcode.log"))
        );
        assert_eq!(resolve_log_file(None, &context(None)).expect("missing"), None);
    }

    #[test]
    fn resolver_rejects_a_missing_home_without_rendering_the_path() {
        let raw = json!("~/logs/rcode.log");
        let error = resolve_log_file(Some(&raw), &context(None)).expect_err("missing home");
        assert!(error.to_string().contains("missing_home"));
        assert!(!error.to_string().contains("/logs/rcode.log"));
    }

    #[test]
    fn directory_shaped_paths_are_rejected_lexically() {
        #[cfg(windows)]
        let paths = [
            "~",
            "relative/",
            "relative/.",
            "relative/..",
            "relative\\",
            "relative\\.",
            "relative\\..",
        ];
        #[cfg(not(windows))]
        let paths = ["~", "relative/", "relative/.", "relative/.."];
        for path in paths {
            assert!(!is_file_shaped_path(path));
        }
        assert!(is_file_shaped_path("~/logs/rcode.log"));
        assert!(is_file_shaped_path("~user/logs/rcode.log"));
    }

    #[test]
    fn log_file_comparator_rejects_directory_shaped_paths() {
        let active = document(json!({ "log_file": "active.log" }));
        let desired = document(json!({ "log_file": "logs/.." }));
        let path = ConfigPath::new([NAMESPACE, "log_file"]).expect("valid path");
        assert!(log_file_comparator(&active, &desired, &path).is_err());
    }

    #[test]
    fn restart_comparators_keep_schema_defaults_and_lexical_paths() {
        let absent = ConfigDocument::new();
        let explicit_default = document(json!({ "format": "compact", "log_file": null }));
        let format_path = ConfigPath::new([NAMESPACE, "format"]).expect("valid path");
        let log_file_path = ConfigPath::new([NAMESPACE, "log_file"]).expect("valid path");
        assert!(format_comparator(&absent, &explicit_default, &format_path).expect("format"));
        assert!(log_file_comparator(&absent, &explicit_default, &log_file_path).expect("file"));

        let active = document(json!({ "log_file": "~/logs/rcode.log" }));
        let desired = document(json!({ "log_file": "/home/user/logs/rcode.log" }));
        assert!(
            !log_file_comparator(&active, &desired, &log_file_path).expect("lexical compare")
        );
    }
}
