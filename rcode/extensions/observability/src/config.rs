//! Hot-reloadable `"observability"` configuration namespace.
//!
//! Spec: OBS-API-02, OBS-API-04, OBS-ACC-02, OBS-ACC-08

use rcode_core::{
    ConfigDocument, ConfigPath, ConfigResolutionContext, ConfigSnapshot, ConfigValueError,
    CoreError, CoreResult, PathExpansion, PathResolver, Scope,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt;
use std::path::{Path, PathBuf};
use tracing_subscriber::filter::EnvFilter;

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
    pub format: LogFormat,
    /// Optional log file path; when `None`, writes to stderr (never stdout).
    pub log_file: Option<PathBuf>,
    pub track_token_usage: bool,
    pub track_tool_latency: bool,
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

/// Resolves a present, non-null raw `log_file` through the declared `ExpandHome` policy.
///
/// An absent field, an explicit `null`, or a non-object section leaves the stderr sink
/// untouched. Only a present raw value is handed to the resolver.
pub(crate) fn resolve_log_file(
    section: Option<&Value>,
    context: &ConfigResolutionContext,
) -> Result<Option<PathBuf>, ConfigValueError> {
    let field = section
        .and_then(Value::as_object)
        .and_then(|section| section.get(LOG_FILE_FIELD));
    match field {
        None | Some(Value::Null) => Ok(None),
        Some(value) => LOG_FILE_RESOLVER
            .resolve(value, LOG_FILE_FIELD, context)
            .map(Some),
    }
}

/// Owner-local raw-read failure: a malformed section or failed typed field resolution.
#[derive(Debug)]
pub(crate) enum ConfigReadError {
    /// The raw section could not be deserialized as the owner configuration type.
    Section,
    /// A present raw field failed the declared resolver.
    Value(ConfigValueError),
}

impl fmt::Display for ConfigReadError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Section => {
                write!(formatter, "invalid '{NAMESPACE}' configuration section")
            }
            Self::Value(error) => write!(formatter, "{error}"),
        }
    }
}

impl From<ConfigReadError> for CoreError {
    fn from(error: ConfigReadError) -> Self {
        CoreError::Config(error.to_string())
    }
}

/// Reads one snapshot's raw `"observability"` section and resolves present non-null fields.
///
/// Ordinary serde deserialization remains the shape gate; only the owner-declared path field
/// is typed-resolved afterward. Raw snapshots and documents are never mutated.
pub(crate) fn read_config(
    snapshot: &ConfigSnapshot,
    context: &ConfigResolutionContext,
) -> Result<Option<ObservabilityConfig>, ConfigReadError> {
    let Some(section) = snapshot.raw_section(NAMESPACE) else {
        return Ok(None);
    };
    let mut config = ObservabilityConfig::deserialize(section.clone())
        .map_err(|_| ConfigReadError::Section)?;
    config.log_file =
        resolve_log_file(Some(section), context).map_err(ConfigReadError::Value)?;
    Ok(Some(config))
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
        Some(serde_json::Value::String(path)) => Ok(Some(Path::new(path))),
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

/// Result of reading the extension's namespace from the active snapshot.
#[derive(Debug)]
pub(crate) struct LoadedConfig {
    pub config: ObservabilityConfig,
    /// Set when the section existed but could not be deserialized; the default is used meanwhile.
    pub error: Option<String>,
}

/// Loads the active `"observability"` section, falling back to defaults for an absent or invalid
/// section. Invalid sections are still rejected later by the startup `config.validate` pass.
/// A present raw `log_file` that cannot be resolved (for example a `~` value without a sampled
/// home) rejects startup before any sink is opened.
///
/// Spec: OBS-API-02
pub(crate) fn load_config(
    scope: &Scope,
    context: &ConfigResolutionContext,
) -> CoreResult<LoadedConfig> {
    match read_config(scope.config().as_ref(), context) {
        Ok(Some(config)) => Ok(LoadedConfig { config, error: None }),
        Ok(None) => Ok(LoadedConfig {
            config: ObservabilityConfig::default(),
            error: None,
        }),
        Err(ConfigReadError::Section) => Ok(LoadedConfig {
            config: ObservabilityConfig::default(),
            error: Some(ConfigReadError::Section.to_string()),
        }),
        Err(error) => Err(CoreError::from(error)),
    }
}

/// Validates a reload candidate's `"observability"` section (`HOOK_CONFIG_VALIDATE` phase).
///
/// Rejects malformed sections, invalid `EnvFilter` directive syntax, and unresolvable present
/// `log_file` values with a value-free reason. An absent section validates successfully and
/// means "use defaults".
///
/// Spec: OBS-API-02, OBS-ACC-02
pub(crate) fn validate_candidate(
    candidate: &ConfigSnapshot,
    context: &ConfigResolutionContext,
) -> Result<(), String> {
    match read_config(candidate, context) {
        Ok(Some(config)) => EnvFilter::try_new(&config.log_filter)
            .map(|_| ())
            .map_err(|error| format!("observability.log_filter is invalid: {error}")),
        Ok(None) => Ok(()),
        Err(error) => Err(error.to_string()),
    }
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
    fn startup_load_expands_a_leading_home_reference() {
        let scope = Scope::new_root(document(json!({ "log_file": "~/logs/rcode.log" })));
        let loaded = load_config(&scope, &context(Some("/home/user"))).expect("load succeeds");
        assert_eq!(
            loaded.config.log_file.as_deref(),
            Some(Path::new("/home/user/logs/rcode.log"))
        );
    }

    #[test]
    fn literal_null_and_missing_paths_keep_their_existing_meaning() {
        let literal = Scope::new_root(document(json!({ "log_file": "~user/logs/rcode.log" })));
        assert_eq!(
            load_config(&literal, &context(Some("/home/user")))
                .expect("literal path loads")
                .config
                .log_file,
            Some(PathBuf::from("~user/logs/rcode.log"))
        );

        let null = Scope::new_root(document(json!({ "log_file": null })));
        assert_eq!(
            load_config(&null, &context(None))
                .expect("null disables the sink")
                .config
                .log_file,
            None
        );

        let absent = Scope::new_root(document(json!({})));
        assert_eq!(
            load_config(&absent, &context(None))
                .expect("absent field uses stderr")
                .config
                .log_file,
            None
        );
    }

    #[test]
    fn missing_home_rejects_startup_before_a_sink_is_opened() {
        let scope = Scope::new_root(document(json!({ "log_file": "~/logs/rcode.log" })));
        let error = load_config(&scope, &context(None)).expect_err("missing home rejects");
        assert!(error.to_string().contains("missing_home"));
    }

    #[test]
    fn validator_reports_an_unresolvable_path_without_the_raw_value() {
        let scope = Scope::new_root(document(json!({ "log_file": "~/logs/rcode.log" })));
        let error = validate_candidate(&scope.config(), &context(None))
            .expect_err("missing home rejects the candidate");
        assert!(error.contains("missing_home"));
        assert!(!error.contains("/logs/rcode.log"));
    }

    #[test]
    fn invalid_section_still_falls_back_to_defaults_until_validation() {
        let scope = Scope::new_root(document(json!({ "format": "unknown" })));
        let loaded = load_config(&scope, &context(None)).expect("load falls back");
        assert_eq!(loaded.config.format, LogFormat::Compact);
        assert!(loaded.error.is_some());
        assert!(validate_candidate(&scope.config(), &context(None)).is_err());
    }

    #[test]
    fn restart_comparator_stays_lexical_and_never_expands_home() {
        let active = document(json!({ "log_file": "~/logs/rcode.log" }));
        let desired = document(json!({ "log_file": "/home/user/logs/rcode.log" }));
        let path = ConfigPath::new([NAMESPACE, "log_file"]).expect("valid path");
        assert!(!log_file_comparator(&active, &desired, &path).expect("comparator"));
    }
}
