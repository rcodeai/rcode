//! Hot-reloadable `"observability"` configuration namespace.
//!
//! Spec: OBS-API-02, OBS-API-04, OBS-ACC-02, OBS-ACC-08

use rcode_core::{ConfigDocument, ConfigPath, ConfigSnapshot, CoreError, CoreResult, Scope};
use serde::{Deserialize, Serialize};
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
pub(crate) struct LoadedConfig {
    pub config: ObservabilityConfig,
    /// Set when the section existed but could not be deserialized; the default is used meanwhile.
    pub error: Option<String>,
}

/// Loads the active `"observability"` section, falling back to defaults for an absent or invalid
/// section. Invalid sections are still rejected later by the startup `config.validate` pass.
///
/// Spec: OBS-API-02
pub(crate) fn load_config(scope: &Scope) -> LoadedConfig {
    match scope.config().section::<ObservabilityConfig>(NAMESPACE) {
        Ok(Some(config)) => LoadedConfig { config, error: None },
        Ok(None) => LoadedConfig { config: ObservabilityConfig::default(), error: None },
        Err(error) => LoadedConfig {
            config: ObservabilityConfig::default(),
            error: Some(error.to_string()),
        },
    }
}

/// Validates a reload candidate's `"observability"` section (`HOOK_CONFIG_VALIDATE` phase).
///
/// Rejects malformed sections and invalid `EnvFilter` directive syntax with a human-readable
/// reason. An absent section validates successfully and means "use defaults".
///
/// Spec: OBS-API-02, OBS-ACC-02
pub(crate) fn validate_candidate(candidate: &ConfigSnapshot) -> Result<(), String> {
    match candidate.section::<ObservabilityConfig>(NAMESPACE) {
        Ok(Some(config)) => EnvFilter::try_new(&config.log_filter)
            .map(|_| ())
            .map_err(|error| format!("observability.log_filter is invalid: {error}")),
        Ok(None) => Ok(()),
        Err(error) => Err(format!("observability configuration is invalid: {error}")),
    }
}
