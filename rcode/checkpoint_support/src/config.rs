//! `"checkpoint"` configuration schema, side-effect-free validation, and the normalized
//! restart-required comparator for the checkpoint directory.
//!
//! Spec: CSP-API-02, CSP-ACC-01, CSP-DEC-05, CSP-DEC-11

use rcode_core::{ConfigDocument, ConfigPath, CoreError, CoreResult};
use serde::{Deserialize, Serialize};
use std::path::{Component, Path, PathBuf};

/// Configuration namespace owned by this component (`CSP-API-02`).
pub(crate) const CONFIG_NAMESPACE: &str = "checkpoint";
/// Restart-required directory field (`CSP-API-02`).
pub(crate) const DIRECTORY_FIELD: &str = "directory";
/// Stable comparator ID for `["checkpoint", "directory"]` (`CSP-API-02`, `CORE-API-07`).
pub(crate) const DIRECTORY_COMPARATOR_ID: &str = "checkpoint_support.directory";
/// Built-in default directory template; expanded only by the backend at open time.
pub(crate) const DEFAULT_DIRECTORY_TEMPLATE: &str = "~/.rcode/local/checkpoints";
/// Minimum accepted number of retained complete generations.
const MIN_RETENTION: usize = 1;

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

/// Side-effect-free schema and value validation shared by `init` and the validate hook.
///
/// It never resolves home, checks existence, creates directories, opens locks, or touches
/// checkpoint files (`CSP-API-02`); a valid directory change is pending, not a rejection.
pub(crate) fn validate(config: &CheckpointConfig) -> CoreResult<()> {
    if config.retention < MIN_RETENTION {
        return Err(CoreError::Config(
            "'checkpoint.retention' must be at least 1".to_string(),
        ));
    }
    if let Some(directory) = &config.directory {
        validate_directory(directory)?;
    }
    Ok(())
}

fn validate_directory(directory: &Path) -> CoreResult<()> {
    let text = directory.as_os_str().to_string_lossy();
    if text.is_empty() {
        return Err(CoreError::Config(
            "'checkpoint.directory' must not be empty".to_string(),
        ));
    }
    if directory.components().any(|component| component == Component::ParentDir) {
        return Err(CoreError::Config(
            "'checkpoint.directory' must not contain '..' components".to_string(),
        ));
    }
    let Some(rest) = text.strip_prefix('~') else {
        return if directory.is_absolute() {
            Ok(())
        } else {
            Err(CoreError::Config(
                "'checkpoint.directory' must be absolute or start with '~'".to_string(),
            ))
        };
    };
    // `~` expansion applies only to exactly `~` or `~/...` (`~\...` on Windows); `~user`
    // is rejected (`CSP-API-02`).
    if rest.is_empty() || rest.starts_with('/') || (cfg!(windows) && rest.starts_with('\\')) {
        Ok(())
    } else {
        Err(CoreError::Config(
            "'checkpoint.directory' must use '~' or '~/...', not '~user'".to_string(),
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
        for directory in [
            PathBuf::from(""),
            PathBuf::from("relative/base"),
            PathBuf::from("/srv/../escape"),
            PathBuf::from("~someone/checkpoints"),
            PathBuf::from("~/../escape"),
        ] {
            let config = CheckpointConfig { directory: Some(directory), retention: 3 };
            assert!(
                matches!(validate(&config), Err(CoreError::Config(_))),
                "an invalid directory was unexpectedly accepted"
            );
        }
        let zero = CheckpointConfig { directory: None, retention: 0 };
        assert!(matches!(validate(&zero), Err(CoreError::Config(_))));
    }

    #[test]
    fn validation_accepts_absolute_and_tilde_directories() {
        for directory in [
            absolute_fixture(),
            PathBuf::from("~"),
            PathBuf::from("~/checkpoints"),
            PathBuf::from(DEFAULT_DIRECTORY_TEMPLATE),
        ] {
            let config = CheckpointConfig { directory: Some(directory), retention: 1 };
            assert!(validate(&config).is_ok(), "a valid directory was unexpectedly rejected");
        }
        assert!(validate(&CheckpointConfig::default()).is_ok());
    }
}
