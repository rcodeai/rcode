//! `"checkpoint"` configuration schema, side-effect-free validation, and the normalized
//! restart-required comparator for the checkpoint directory.
//!
//! Spec: CSP-API-02, CSP-ACC-01, CSP-DEC-05, CSP-DEC-11

use rcode_core::{
    ConfigDiagnostic, ConfigDocument, ConfigPath, ConfigResolutionContext, ConfigValueErrorKind,
    CoreError, CoreResult, PathExpansion, PathResolver,
};
use serde::{Deserialize, Serialize};
use std::path::{Component, Path, PathBuf};

/// Configuration namespace owned by this component (`CSP-API-02`).
pub(crate) const CONFIG_NAMESPACE: &str = "checkpoint";
/// Restart-required directory field (`CSP-API-02`).
pub(crate) const DIRECTORY_FIELD: &str = "directory";
/// Stable comparator ID for `["checkpoint", "directory"]` (`CSP-API-02`, `CORE-API-07`).
pub(crate) const DIRECTORY_COMPARATOR_ID: &str = "checkpoint_support.directory";
/// Built-in default directory template; resolved by validation and the backend.
pub(crate) const DEFAULT_DIRECTORY_TEMPLATE: &str = "~/.rcode/local/checkpoints";
/// Minimum accepted number of retained complete generations.
const MIN_RETENTION: usize = 1;
/// Static `ExpandHome` conversion for the restart-required directory.
const DIRECTORY_RESOLVER: PathResolver = PathResolver::new(PathExpansion::ExpandHome);
/// Value-free field label used by resolver diagnostics.
const DIRECTORY_FIELD_LABEL: &str = "checkpoint.directory";

/// `"checkpoint"` namespace settings (`CSP-API-02`).
///
/// The section is optional and per-field defaults apply to partial sections. Unknown fields
/// are ignored by the workspace configuration convention.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointConfig {
    /// Checkpoint root directory. Defaults to `~/.rcode/local/checkpoints` when omitted.
    /// Must be absolute or start with `~`; relative paths are rejected.
    #[serde(default)]
    pub directory: Option<PathBuf>,
    /// Number of complete generations retained after each commit. Defaults to 3.
    /// Must be at least 1.
    #[serde(default = "default_retention")]
    pub retention: usize,
}

/// Default number of complete retained generations (`CSP-API-02`).
pub fn default_retention() -> usize {
    3
}

impl Default for CheckpointConfig {
    fn default() -> Self {
        Self { directory: None, retention: default_retention() }
    }
}

const OWNER: &str = "checkpoint_support";

pub(crate) fn diagnostic(
    field: &'static str,
    code: &'static str,
    guidance: &'static str,
) -> ConfigDiagnostic {
    ConfigDiagnostic::new(OWNER, field, code, guidance)
}

/// Runs the complete owner validation path with an injected context in config tests.
#[cfg(test)]
fn validate(
    config: &CheckpointConfig,
    context: &ConfigResolutionContext,
) -> Result<(), ConfigDiagnostic> {
    validate_retention(config.retention)?;
    let raw = config
        .directory
        .as_deref()
        .unwrap_or_else(|| Path::new(DEFAULT_DIRECTORY_TEMPLATE));
    validate_directory(raw)?;
    let resolved = resolve_directory_diagnostic(raw, context)?;
    validate_resolved_directory(&resolved)
}

/// Validates the parsed retention fact against the component domain constraint.
pub(crate) fn validate_retention(retention: usize) -> Result<(), ConfigDiagnostic> {
    if retention < MIN_RETENTION {
        return Err(diagnostic(
            "retention",
            "range",
            "use an integer greater than zero",
        ));
    }
    Ok(())
}

pub(crate) fn validate_resolved_directory(directory: &Path) -> Result<(), ConfigDiagnostic> {
    if !directory.is_absolute() {
        return Err(diagnostic(
            "directory",
            "path",
            "use an absolute path or a path starting with '~/'",
        ));
    }
    Ok(())
}

/// Applies the owner-static `ExpandHome` conversion to a validated raw directory.
pub(crate) fn resolve_directory_diagnostic(
    directory: &Path,
    context: &ConfigResolutionContext,
) -> Result<PathBuf, ConfigDiagnostic> {
    let text = directory
        .to_str()
        .ok_or_else(|| diagnostic("directory", "path", "use a valid UTF-8 path string"))?;
    let raw = serde_json::Value::String(text.to_string());
    DIRECTORY_RESOLVER
        .resolve(&raw, DIRECTORY_FIELD_LABEL, context)
        .map_err(|error| match error.kind() {
            ConfigValueErrorKind::MissingHome => diagnostic(
                "directory",
                "missing_home",
                "provide a home directory or use an absolute path for checkpoint.directory",
            ),
            _ => diagnostic(
                "directory",
                "type",
                "use an absolute path string or a path starting with '~/'",
            ),
        })
}

pub(crate) fn resolve_directory(
    directory: &Path,
    context: &ConfigResolutionContext,
) -> CoreResult<PathBuf> {
    resolve_directory_diagnostic(directory, context)
        .map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))
}

pub(crate) fn validate_directory(directory: &Path) -> Result<(), ConfigDiagnostic> {
    let text = directory.as_os_str().to_string_lossy();
    if text.is_empty() {
        return Err(diagnostic(
            "directory",
            "path",
            "use an absolute path or a path starting with '~/'",
        ));
    }
    if directory.components().any(|component| component == Component::ParentDir) {
        return Err(diagnostic(
            "directory",
            "path",
            "remove '..' components from the path",
        ));
    }
    let Some(rest) = text.strip_prefix('~') else {
        return if directory.is_absolute() {
            Ok(())
        } else {
            Err(diagnostic(
                "directory",
                "path",
                "use an absolute path or a path starting with '~/'",
            ))
        };
    };
    // `~` expansion applies only to exactly `~` or `~/...` (`~\...` on Windows); `~user`
    // is rejected (`CSP-API-02`).
    if rest.is_empty() || rest.starts_with('/') || (cfg!(windows) && rest.starts_with('\\')) {
        Ok(())
    } else {
        Err(diagnostic(
            "directory",
            "path",
            "use '~' or '~/' followed by a path; '~user' is not supported",
        ))
    }
}

/// Pure, non-capturing restart comparator for `["checkpoint", "directory"]` (`CSP-API-02`).
///
/// An absent value (or explicit `null`) means the built-in default template
/// `~/.rcode/local/checkpoints`. Comparisons use lexical normalization of redundant separators
/// and `.` components only: no home expansion, filesystem access, symlink resolution, or
/// existence checks. `..` components are preserved, so they never collapse lexically.
pub(crate) fn compare_directory(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<bool> {
    let active = normalize_directory(value_at(active, path.segments()))?;
    let desired = normalize_directory(value_at(desired, path.segments()))?;
    Ok(active == desired)
}

fn value_at<'a>(
    document: &'a ConfigDocument,
    segments: &[String],
) -> Option<&'a serde_json::Value> {
    let (first, rest) = segments.split_first()?;
    let mut value = document.get(first.as_str())?;
    for segment in rest {
        value = value.get(segment.as_str())?;
    }
    Some(value)
}

fn normalize_directory(value: Option<&serde_json::Value>) -> CoreResult<PathBuf> {
    match value {
        None | Some(serde_json::Value::Null) => {
            Ok(normalize_lexically(Path::new(DEFAULT_DIRECTORY_TEMPLATE)))
        }
        Some(serde_json::Value::String(text)) => Ok(normalize_lexically(Path::new(text))),
        Some(_) => Err(CoreError::Config(
            "invalid 'checkpoint.directory' configuration; expected a path string".to_string(),
        )),
    }
}

fn normalize_lexically(path: &Path) -> PathBuf {
    let mut normalized = PathBuf::new();
    for component in path.components() {
        if component == Component::CurDir {
            continue;
        }
        normalized.push(component.as_os_str());
    }
    normalized
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn document(directory: serde_json::Value) -> ConfigDocument {
        let mut document = ConfigDocument::new();
        document.insert(CONFIG_NAMESPACE.to_string(), directory);
        document
    }

    fn directory_path() -> ConfigPath {
        ConfigPath::new([CONFIG_NAMESPACE, DIRECTORY_FIELD]).unwrap()
    }

    fn absolute_fixture() -> PathBuf {
        #[cfg(windows)]
        {
            PathBuf::from(r"C:\rcode\checkpoints")
        }
        #[cfg(not(windows))]
        {
            PathBuf::from("/srv/rcode/checkpoints")
        }
    }

    #[test]
    fn defaults_match_the_component_contract() {
        assert_eq!(default_retention(), 3);
        assert_eq!(
            CheckpointConfig::default(),
            CheckpointConfig { directory: None, retention: 3 }
        );

        let absent: CheckpointConfig = serde_json::from_value(json!({})).unwrap();
        assert_eq!(absent, CheckpointConfig::default());

        let partial: CheckpointConfig =
            serde_json::from_value(json!({ "retention": 5 })).unwrap();
        assert_eq!(partial, CheckpointConfig { directory: None, retention: 5 });

        let directory_only: CheckpointConfig =
            serde_json::from_value(json!({ "directory": "/tmp/checkpoints" })).unwrap();
        assert_eq!(
            directory_only,
            CheckpointConfig {
                directory: Some(PathBuf::from("/tmp/checkpoints")),
                retention: 3,
            }
        );
    }

    #[test]
    fn comparator_treats_absent_null_and_default_template_as_equivalent() {
        let absent = ConfigDocument::new();
        let explicit = document(json!({ "directory": "~/.rcode/local/checkpoints" }));
        let null = document(json!({ "directory": null }));
        let path = directory_path();

        assert!(compare_directory(&absent, &explicit, &path).unwrap());
        assert!(compare_directory(&explicit, &absent, &path).unwrap());
        assert!(compare_directory(&null, &absent, &path).unwrap());
        assert!(compare_directory(&explicit, &null, &path).unwrap());
    }

    #[test]
    fn comparator_normalizes_redundant_separators_and_cur_dir_only() {
        let redundant = document(json!({ "directory": "/srv//rcode/./checkpoints/" }));
        let canonical = document(json!({ "directory": "/srv/rcode/checkpoints" }));
        let path = directory_path();

        assert!(compare_directory(&redundant, &canonical, &path).unwrap());
        assert!(compare_directory(&canonical, &redundant, &path).unwrap());
    }

    #[test]
    fn comparator_preserves_distinct_paths_and_parent_components() {
        let left = document(json!({ "directory": "/srv/rcode/a" }));
        let right = document(json!({ "directory": "/srv/rcode/b" }));
        let parent = document(json!({ "directory": "/srv/rcode/a/../b" }));
        let path = directory_path();

        assert!(!compare_directory(&left, &right, &path).unwrap());
        // `..` is a preserved component, never collapsed lexically.
        assert!(!compare_directory(&parent, &right, &path).unwrap());
    }

    #[test]
    fn comparator_does_not_expand_tilde_or_touch_the_filesystem() {
        let template = document(json!({ "directory": DEFAULT_DIRECTORY_TEMPLATE }));
        let expanded =
            document(json!({ "directory": "/home/sentinel/.rcode/local/checkpoints" }));
        let tilde_root = document(json!({ "directory": "~" }));
        let path = directory_path();

        assert!(!compare_directory(&template, &expanded, &path).unwrap());
        assert!(!compare_directory(&tilde_root, &template, &path).unwrap());
    }

    #[test]
    fn comparator_rejects_a_non_string_directory() {
        let malformed = document(json!({ "directory": 42 }));
        let absent = ConfigDocument::new();
        let error = compare_directory(&malformed, &absent, &directory_path()).unwrap_err();
        assert!(matches!(error, CoreError::Config(_)));
    }

    #[test]
    fn validation_rejects_invalid_directories_and_retention() {
        let context = validation_context(None);
        for (directory, expected) in [
            (
                PathBuf::from(""),
                diagnostic(
                    "directory",
                    "path",
                    "use an absolute path or a path starting with '~/'",
                ),
            ),
            (
                PathBuf::from("relative/base"),
                diagnostic(
                    "directory",
                    "path",
                    "use an absolute path or a path starting with '~/'",
                ),
            ),
            (
                PathBuf::from("/srv/../escape"),
                diagnostic("directory", "path", "remove '..' components from the path"),
            ),
            (
                PathBuf::from("~someone/checkpoints"),
                diagnostic(
                    "directory",
                    "path",
                    "use '~' or '~/' followed by a path; '~user' is not supported",
                ),
            ),
            (
                PathBuf::from("~/../escape"),
                diagnostic("directory", "path", "remove '..' components from the path"),
            ),
        ] {
            let config = CheckpointConfig { directory: Some(directory), retention: 3 };
            assert_eq!(
                validate(&config, &context),
                Err(expected),
                "an invalid directory was unexpectedly accepted"
            );
        }
        let zero = CheckpointConfig { directory: None, retention: 0 };
        assert_eq!(
            validate(&zero, &context),
            Err(diagnostic(
                "retention",
                "range",
                "use an integer greater than zero",
            ))
        );
    }

    #[test]
    fn validation_accepts_absolute_and_tilde_directories() {
        let context = validation_context(Some(absolute_fixture().as_path()));
        for directory in [
            absolute_fixture(),
            PathBuf::from("~"),
            PathBuf::from("~/checkpoints"),
            PathBuf::from(DEFAULT_DIRECTORY_TEMPLATE),
        ] {
            let config = CheckpointConfig { directory: Some(directory), retention: 1 };
            assert!(
                validate(&config, &context).is_ok(),
                "a valid directory was unexpectedly rejected"
            );
        }
        assert!(validate(&CheckpointConfig::default(), &context).is_ok());
    }

    #[test]
    fn validation_expands_tilde_and_rejects_a_missing_home() {
        let context = validation_context(Some(absolute_fixture().as_path()));
        let tilde = CheckpointConfig {
            directory: Some(PathBuf::from("~/checkpoints")),
            retention: 3,
        };
        assert!(validate(&tilde, &context).is_ok());
        assert_eq!(
            resolve_directory(Path::new("~/checkpoints"), &context).expect("tilde expansion"),
            absolute_fixture().join("checkpoints")
        );

        let missing_home = validation_context(None);
        let error = validate(&tilde, &missing_home)
            .expect_err("a tilde path requires the injected home");
        assert_eq!(
            error,
            diagnostic(
                "directory",
                "missing_home",
                "provide a home directory or use an absolute path for checkpoint.directory",
            )
        );
        assert!(
            validate(&CheckpointConfig::default(), &missing_home).is_err(),
            "the default template is also home-bearing"
        );

        let absolute = CheckpointConfig {
            directory: Some(absolute_fixture()),
            retention: 3,
        };
        assert!(
            validate(&absolute, &missing_home).is_ok(),
            "an explicit absolute path never needs home"
        );
    }

    fn validation_context(home: Option<&Path>) -> ConfigResolutionContext {
        ConfigResolutionContext::new(home.map(Path::to_path_buf))
    }
}
