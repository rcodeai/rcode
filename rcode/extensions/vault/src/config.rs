//! `[vault]` configuration schema, lexical validation, restart comparators, and
//! validated startup settings (`VEX-API-01..03`, `VEX-API-05`, `CQC-API-01`).
//!
//! Path validation is purely lexical and never probes the filesystem. Injected-home
//! expansion is deferred: a candidate that references `~` is accepted during validation
//! even when no home is injected, and the missing-home failure surfaces on first use
//! (`VEX-ACC-01`).

use rcode_core::{
    ConfigDiagnostic, ConfigDocument, ConfigPath, ConfigResolutionContext, ConfigValueErrorKind,
    CoreError, CoreResult, PathExpansion, PathResolver,
};
use serde_json::Value;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::AtomicBool;

pub(crate) mod bindings;

/// Configuration namespace owned by this extension.
pub(crate) const CONFIG_NAMESPACE: &str = "vault";
pub(crate) const SYSTEM_STORAGE_FIELD: &str = "system_storage";
pub(crate) const STORE_PATH_FIELD: &str = "store_path";
pub(crate) const KEY_PATH_FIELD: &str = "key_path";

/// Default database file template; resolved against the canonical data root.
pub(crate) const DEFAULT_STORE_PATH: &str = "~/local/vault.db";
/// Default fallback key-file template; resolved against the canonical data root.
pub(crate) const DEFAULT_KEY_PATH: &str = "~/local/vault.key";

/// Stable comparator IDs for the three restart-only fields (`CORE-API-07`).
pub(crate) const SYSTEM_STORAGE_COMPARATOR_ID: &str = "vault.system_storage";
pub(crate) const STORE_PATH_COMPARATOR_ID: &str = "vault.store_path";
pub(crate) const KEY_PATH_COMPARATOR_ID: &str = "vault.key_path";

const CONFIG_INVALID: &str = "invalid 'vault' configuration";
const OWNER: &str = "vault";
const PATH_RESOLVER: PathResolver = PathResolver::new(PathExpansion::ExpandHome);

pub(crate) fn diagnostic(
    field: &'static str,
    code: &'static str,
    guidance: &'static str,
) -> ConfigDiagnostic {
    ConfigDiagnostic::new(OWNER, field, code, guidance)
}

/// Validated settings used by one vault service instance.
///
/// The service shares one `Arc<VaultSettings>`; `activated` is set by the store engine
/// under database ownership on first explicit custody activation (`VEX-API-05`).
pub(crate) struct VaultSettings {
    pub(crate) store_path: PathBuf,
    pub(crate) key_path: PathBuf,
    pub(crate) system_storage: Option<bool>,
    pub(crate) activated: AtomicBool,
}

/// One validated raw vault path plus its injected-home resolution when available.
///
/// A `None` resolution means the raw spelling requires an injected home that is absent;
/// it is not a validation failure and fails explicitly on first use instead.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct VaultPath {
    raw: String,
    resolved: Option<PathBuf>,
}

impl VaultPath {
    /// Validates a raw configured path lexically and resolves `~` via `ExpandHome`.
    pub(crate) fn parse(
        raw: &str,
        context: &ConfigResolutionContext,
        field: &'static str,
    ) -> CoreResult<Self> {
        Self::parse_diagnostic(raw, context, field)
            .map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))
    }

    pub(crate) fn parse_diagnostic(
        raw: &str,
        context: &ConfigResolutionContext,
        field: &'static str,
    ) -> Result<Self, ConfigDiagnostic> {
        validate_raw_path(raw, field)?;
        let value = Value::String(raw.to_string());
        let resolved = match PATH_RESOLVER.resolve(&value, field, context) {
            Ok(path) => {
                if !path.is_absolute() || path.file_name().is_none() {
                    return Err(diagnostic(
                        field,
                        "path",
                        "use an absolute file path with a file name",
                    ));
                }
                Some(path)
            }
            Err(error) if error.kind() == ConfigValueErrorKind::MissingHome => None,
            Err(_) => {
                return Err(diagnostic(field, "type", "use a file path string"));
            }
        };
        Ok(Self {
            raw: raw.to_string(),
            resolved,
        })
    }

    pub(crate) fn resolved(&self) -> Option<&Path> {
        self.resolved.as_deref()
    }

    /// Owner-safe display text for presentation; prefers the resolved path.
    pub(crate) fn display(&self) -> String {
        match &self.resolved {
            Some(path) => path.to_string_lossy().into_owned(),
            None => self.raw.clone(),
        }
    }

    /// Whether two settings select the same lexical target without probing the filesystem.
    pub(crate) fn same_target(&self, other: &Self) -> bool {
        if self.raw == other.raw {
            return true;
        }
        match (&self.resolved, &other.resolved) {
            (Some(left), Some(right)) => normalize_lexically(left) == normalize_lexically(right),
            (None, None) => {
                normalize_lexically(Path::new(&self.raw))
                    == normalize_lexically(Path::new(&other.raw))
            }
            _ => false,
        }
    }
}

fn invalid() -> CoreError {
    CoreError::Config(CONFIG_INVALID.to_string())
}

/// Validates the raw `[vault]` section shape, field types, and unknown fields.
pub(crate) fn validate_section(document: &ConfigDocument) -> CoreResult<()> {
    validate_section_diagnostic(document)
        .map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))
}

pub(crate) fn validate_section_diagnostic(
    document: &ConfigDocument,
) -> Result<(), ConfigDiagnostic> {
    let Some(section) = document.get(CONFIG_NAMESPACE) else {
        return Ok(());
    };
    let Some(object) = section.as_object() else {
        return Err(diagnostic(
            "section",
            "type",
            "use a [vault] table or omit the section",
        ));
    };
    for (name, value) in object {
        match name.as_str() {
            SYSTEM_STORAGE_FIELD if value.is_boolean() => {}
            SYSTEM_STORAGE_FIELD => {
                return Err(diagnostic(
                    SYSTEM_STORAGE_FIELD,
                    "type",
                    "use a boolean (true or false), or omit system_storage",
                ));
            }
            STORE_PATH_FIELD if value.is_string() => {}
            STORE_PATH_FIELD => {
                return Err(diagnostic(
                    STORE_PATH_FIELD,
                    "type",
                    "use a file path string, or omit store_path",
                ));
            }
            KEY_PATH_FIELD if value.is_string() => {}
            KEY_PATH_FIELD => {
                return Err(diagnostic(
                    KEY_PATH_FIELD,
                    "type",
                    "use a file path string, or omit key_path",
                ));
            }
            _ => {
                return Err(diagnostic(
                    "section",
                    "unknown_field",
                    "remove unknown fields; allowed fields are system_storage, store_path, and key_path",
                ));
            }
        }
    }
    Ok(())
}

/// Validates configured path fields and the default templates through the single
/// owner-static `ExpandHome` parser without filesystem access.
pub(crate) fn validate_path_fields(
    document: &ConfigDocument,
    context: &ConfigResolutionContext,
    default_context: &ConfigResolutionContext,
) -> Result<(), ConfigDiagnostic> {
    let object = document.get(CONFIG_NAMESPACE).and_then(Value::as_object);
    for (field, default_raw) in [
        (STORE_PATH_FIELD, DEFAULT_STORE_PATH),
        (KEY_PATH_FIELD, DEFAULT_KEY_PATH),
    ] {
        VaultPath::parse_diagnostic(default_raw, default_context, field)?;
        if let Some(raw) = object
            .and_then(|object| object.get(field))
            .and_then(Value::as_str)
        {
            VaultPath::parse_diagnostic(raw, context, field)?;
        }
    }
    Ok(())
}

/// Validates two resolved/lexical path settings do not select the same target.
pub(crate) fn validate_distinct_targets(store: &VaultPath, key: &VaultPath) -> CoreResult<()> {
    validate_distinct_targets_diagnostic(store, key)
        .map_err(|diagnostic| CoreError::Config(diagnostic.to_string()))
}

pub(crate) fn validate_distinct_targets_diagnostic(
    store: &VaultPath,
    key: &VaultPath,
) -> Result<(), ConfigDiagnostic> {
    if store.same_target(key) {
        return Err(diagnostic(
            "store_path",
            "path",
            "set store_path and key_path to different files",
        ));
    }
    Ok(())
}

fn validate_raw_path(raw: &str, field: &'static str) -> Result<(), ConfigDiagnostic> {
    if raw.is_empty() {
        return Err(diagnostic(field, "path", "use a non-empty file path"));
    }
    if raw.contains('\0') {
        return Err(diagnostic(
            field,
            "path",
            "remove NUL characters from the path",
        ));
    }
    if raw == "~" {
        return Err(diagnostic(
            field,
            "path",
            "use '~/' followed by a file name, or an absolute path",
        ));
    }
    if raw.ends_with('/') || (cfg!(windows) && raw.ends_with('\\')) {
        return Err(diagnostic(
            field,
            "path",
            "use a file path that does not end with a separator",
        ));
    }
    if let Some(rest) = raw.strip_prefix('~') {
        let absolute_after_tilde =
            rest.starts_with('/') || (cfg!(windows) && rest.starts_with('\\'));
        if !absolute_after_tilde {
            return Err(diagnostic(
                field,
                "path",
                "use '~/' for a home-relative path or an absolute path; '~user' is not supported",
            ));
        }
    } else if !Path::new(raw).is_absolute() {
        return Err(diagnostic(
            field,
            "path",
            "use an absolute path or a path starting with '~/'",
        ));
    }
    let path = Path::new(raw);
    if path.components().any(|component| component == Component::ParentDir) {
        return Err(diagnostic(
            field,
            "path",
            "remove '..' components from the path",
        ));
    }
    if path.file_name().is_none() {
        return Err(diagnostic(
            field,
            "path",
            "use an absolute file path with a file name",
        ));
    }
    // Validate the raw spelling before `Path` component normalization, which otherwise
    // collapses repeated separators and interior `.` segments.
    validate_raw_segments(raw, field)
}

fn validate_raw_segments(raw: &str, field: &'static str) -> Result<(), ConfigDiagnostic> {
    #[cfg(not(windows))]
    {
        let mut segments = raw.split('/');
        let first = segments.next().unwrap_or_default();
        if !first.is_empty() && first != "~" {
            return Err(diagnostic(
                field,
                "path",
                "use an absolute path or a path starting with '~/'",
            ));
        }
        let mut count = 0usize;
        for segment in segments {
            count += 1;
            if segment == "." {
                return Err(diagnostic(
                    field,
                    "path",
                    "remove '.' components from the path",
                ));
            }
            if segment == ".." {
                return Err(diagnostic(
                    field,
                    "path",
                    "remove '..' components from the path",
                ));
            }
            if segment.is_empty() {
                return Err(diagnostic(
                    field,
                    "path",
                    "remove repeated or trailing separators from the path",
                ));
            }
        }
        if count == 0 {
            return Err(diagnostic(
                field,
                "path",
                "use an absolute file path with a file name",
            ));
        }
    }
    #[cfg(windows)]
    {
        let segments: Vec<&str> = raw
            .split(|c| c == '/' || c == std::path::MAIN_SEPARATOR)
            .collect();
        let start = if segments.len() >= 2
            && segments[0].is_empty()
            && segments[1].is_empty()
        {
            2
        } else {
            0
        };
        if segments.len() <= start {
            return Err(diagnostic(
                field,
                "path",
                "use an absolute file path with a file name",
            ));
        }
        for segment in segments.iter().skip(start) {
            if *segment == "." {
                return Err(diagnostic(
                    field,
                    "path",
                    "remove '.' components from the path",
                ));
            }
            if *segment == ".." {
                return Err(diagnostic(
                    field,
                    "path",
                    "remove '..' components from the path",
                ));
            }
            if segment.is_empty() {
                return Err(diagnostic(
                    field,
                    "path",
                    "remove repeated or trailing separators from the path",
                ));
            }
        }
        if start == 0 && segments[0].is_empty() {
            return Err(diagnostic(
                field,
                "path",
                "use an absolute path or a path starting with '~/'",
            ));
        }
    }
    Ok(())
}

/// Pure restart comparator for `["vault", "system_storage"]`.
///
/// Absence is distinct from both explicit Boolean values; the comparison is raw and
/// performs no I/O (`CQC-API-01`, `VEX-API-03`).
pub(crate) fn compare_system_storage(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<bool> {
    Ok(raw_system_storage(active, path)? == raw_system_storage(desired, path)?)
}

fn raw_system_storage(document: &ConfigDocument, path: &ConfigPath) -> CoreResult<Option<bool>> {
    match value_at(document, path.segments()) {
        None => Ok(None),
        Some(Value::Bool(value)) => Ok(Some(*value)),
        Some(_) => Err(invalid()),
    }
}

/// Pure restart comparator for `["vault", "store_path"]`.
///
/// Omitted and explicit spellings compare as raw lexical values: the immutable data root
/// is not a configuration input, so an omission cannot be proven equivalent to an explicit
/// path (`VEX-API-01`, `CQC-API-01`).
pub(crate) fn compare_store_path(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<bool> {
    compare_path_setting(active, desired, path)
}

/// Pure restart comparator for `["vault", "key_path"]`.
pub(crate) fn compare_key_path(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<bool> {
    compare_path_setting(active, desired, path)
}

fn compare_path_setting(
    active: &ConfigDocument,
    desired: &ConfigDocument,
    path: &ConfigPath,
) -> CoreResult<bool> {
    Ok(raw_path(active, path)? == raw_path(desired, path)?)
}

fn raw_path(document: &ConfigDocument, path: &ConfigPath) -> CoreResult<Option<PathBuf>> {
    match value_at(document, path.segments()) {
        None => Ok(None),
        Some(Value::String(raw)) => Ok(Some(normalize_lexically(Path::new(raw)))),
        Some(_) => Err(invalid()),
    }
}

fn value_at<'a>(
    document: &'a ConfigDocument,
    segments: &[String],
) -> Option<&'a Value> {
    let (first, rest) = segments.split_first()?;
    let mut value = document.get(first.as_str())?;
    for segment in rest {
        value = value.get(segment.as_str())?;
    }
    Some(value)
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
    use rcode_core::ConfigStore;
    use serde_json::json;

    fn document(section: Value) -> ConfigDocument {
        let mut document = ConfigDocument::new();
        document.insert(CONFIG_NAMESPACE.to_string(), section);
        document
    }

    fn path(segments: &[&str]) -> ConfigPath {
        ConfigPath::new(segments.iter().copied()).unwrap()
    }

    fn absolute_fixture(name: &str) -> PathBuf {
        #[cfg(windows)]
        {
            PathBuf::from(r"C:\rcode\vault").join(name)
        }
        #[cfg(not(windows))]
        {
            PathBuf::from("/srv/rcode/vault").join(name)
        }
    }

    #[test]
    fn system_storage_comparator_preserves_omitted_distinct_from_both_booleans() {
        let path = path(&[CONFIG_NAMESPACE, SYSTEM_STORAGE_FIELD]);
        let absent = ConfigDocument::new();
        let omitted = document(json!({}));
        let explicit_false = document(json!({ "system_storage": false }));
        let explicit_true = document(json!({ "system_storage": true }));

        assert!(compare_system_storage(&absent, &omitted, &path).unwrap());
        assert!(!compare_system_storage(&absent, &explicit_false, &path).unwrap());
        assert!(!compare_system_storage(&absent, &explicit_true, &path).unwrap());
        assert!(!compare_system_storage(&omitted, &explicit_false, &path).unwrap());
        assert!(!compare_system_storage(&explicit_false, &explicit_true, &path).unwrap());
        assert!(compare_system_storage(&explicit_false, &explicit_false, &path).unwrap());
        assert!(compare_system_storage(&explicit_true, &explicit_true, &path).unwrap());
    }

    #[test]
    fn path_comparators_are_lexical_and_never_expand_home_or_probe_filesystem() {
        let store_path = path(&[CONFIG_NAMESPACE, STORE_PATH_FIELD]);
        let key_path = path(&[CONFIG_NAMESPACE, KEY_PATH_FIELD]);
        let absent = ConfigDocument::new();
        let omitted = document(json!({}));
        let explicit_store = document(json!({ "store_path": "~/local/vault.db" }));
        let other_store = document(json!({ "store_path": "/nonexistent/never/created/vault.db" }));
        let redundant_store = document(json!({ "store_path": "~//./local///vault.db" }));

        assert!(compare_store_path(&absent, &omitted, &store_path).unwrap());
        assert!(!compare_store_path(&absent, &explicit_store, &store_path).unwrap());
        assert!(compare_store_path(&explicit_store, &explicit_store, &store_path).unwrap());
        assert!(compare_store_path(&explicit_store, &redundant_store, &store_path).unwrap());
        assert!(!compare_store_path(&explicit_store, &other_store, &store_path).unwrap());

        let explicit_key = document(json!({ "key_path": "~/local/vault.key" }));
        let redundant_key = document(json!({ "key_path": "~//./local///vault.key" }));
        let other_key = document(json!({ "key_path": "/nonexistent/never/created/vault.key" }));
        assert!(compare_key_path(&absent, &omitted, &key_path).unwrap());
        assert!(!compare_key_path(&absent, &explicit_key, &key_path).unwrap());
        assert!(compare_key_path(&explicit_key, &redundant_key, &key_path).unwrap());
        assert!(!compare_key_path(&explicit_key, &other_key, &key_path).unwrap());

        let malformed = document(json!({ "store_path": 7 }));
        assert!(matches!(
            compare_store_path(&malformed, &absent, &store_path),
            Err(CoreError::Config(_))
        ));
    }

    #[test]
    fn section_validation_rejects_unknown_fields_null_and_invalid_types() {
        assert!(validate_section_diagnostic(&ConfigDocument::new()).is_ok());
        assert!(validate_section_diagnostic(&document(json!({}))).is_ok());
        assert!(validate_section_diagnostic(&document(json!({
            "system_storage": false,
            "store_path": "/tmp/vault.db",
            "key_path": "/tmp/vault.key"
        })))
        .is_ok());

        for (invalid, expected) in [
            (
                json!(null),
                ConfigDiagnostic::new("vault", "section", "type", "use a [vault] table or omit the section"),
            ),
            (
                json!([]),
                ConfigDiagnostic::new("vault", "section", "type", "use a [vault] table or omit the section"),
            ),
            (
                json!({ "extra": true }),
                ConfigDiagnostic::new(
                    "vault",
                    "section",
                    "unknown_field",
                    "remove unknown fields; allowed fields are system_storage, store_path, and key_path",
                ),
            ),
            (
                json!({ "system_storage": null }),
                ConfigDiagnostic::new(
                    "vault",
                    "system_storage",
                    "type",
                    "use a boolean (true or false), or omit system_storage",
                ),
            ),
            (
                json!({ "system_storage": "true" }),
                ConfigDiagnostic::new(
                    "vault",
                    "system_storage",
                    "type",
                    "use a boolean (true or false), or omit system_storage",
                ),
            ),
            (
                json!({ "system_storage": 1 }),
                ConfigDiagnostic::new(
                    "vault",
                    "system_storage",
                    "type",
                    "use a boolean (true or false), or omit system_storage",
                ),
            ),
            (
                json!({ "store_path": null }),
                ConfigDiagnostic::new(
                    "vault",
                    "store_path",
                    "type",
                    "use a file path string, or omit store_path",
                ),
            ),
            (
                json!({ "store_path": 1 }),
                ConfigDiagnostic::new(
                    "vault",
                    "store_path",
                    "type",
                    "use a file path string, or omit store_path",
                ),
            ),
            (
                json!({ "key_path": false }),
                ConfigDiagnostic::new(
                    "vault",
                    "key_path",
                    "type",
                    "use a file path string, or omit key_path",
                ),
            ),
        ] {
            assert_eq!(
                validate_section_diagnostic(&document(invalid.clone())),
                Err(expected),
                "invalid section was unexpectedly accepted: {invalid}"
            );
        }
    }

    #[test]
    fn path_parsing_accepts_absolute_and_injected_home_paths_and_defers_missing_home() {
        let home = PathBuf::from(absolute_fixture("home"));
        let context = ConfigResolutionContext::new(Some(home.clone()));
        let absolute_raw = absolute_fixture("custom.db");
        let absolute_path = VaultPath::parse(
            absolute_raw.to_str().expect("UTF-8 absolute fixture"),
            &context,
            STORE_PATH_FIELD,
        )
        .expect("absolute path");
        assert_eq!(absolute_path.resolved(), Some(absolute_raw.as_path()));

        let tilde = VaultPath::parse("~/nested/vault.key", &context, KEY_PATH_FIELD)
            .expect("tilde path");
        assert_eq!(tilde.resolved(), Some(home.join("nested/vault.key").as_path()));

        let missing_home = ConfigResolutionContext::new(None);
        let deferred = VaultPath::parse("~/nested/vault.key", &missing_home, KEY_PATH_FIELD)
            .expect("missing home is deferred, not a validation failure");
        assert_eq!(deferred.resolved(), None);
        assert_eq!(deferred.display(), "~/nested/vault.key");

        for invalid in [
            "",
            "relative/vault.db",
            "~user/vault.db",
            "~",
            "~/",
            "/srv/../escape.db",
            "~/../escape.db",
            "~/local/",
            "/srv//vault.db",
            "/srv/./vault.db",
            "~//vault.db",
            "~/./vault.db",
        ] {
            assert!(
                VaultPath::parse(invalid, &context, STORE_PATH_FIELD).is_err(),
                "invalid path was unexpectedly accepted: {invalid}"
            );
        }
    }

    #[test]
    fn distinct_targets_reject_identical_lexical_and_resolved_paths() {
        let home = tempfile::tempdir().expect("temporary home");
        let context = ConfigResolutionContext::new(Some(home.path().to_path_buf()));
        let same_absolute_raw = home.path().join("vault.db");
        let other_absolute_raw = home.path().join("other.db");
        let same_absolute = VaultPath::parse(
            same_absolute_raw.to_str().expect("UTF-8 path"),
            &context,
            STORE_PATH_FIELD,
        )
        .unwrap();
        let same_absolute_lexical = same_absolute.clone();
        let other_absolute = VaultPath::parse(
            other_absolute_raw.to_str().expect("UTF-8 path"),
            &context,
            KEY_PATH_FIELD,
        )
        .unwrap();
        let tilde = VaultPath::parse("~/vault.db", &context, STORE_PATH_FIELD).unwrap();
        let resolved_home = VaultPath::parse(
            same_absolute_raw.to_str().expect("UTF-8 path"),
            &context,
            KEY_PATH_FIELD,
        )
        .unwrap();

        assert!(validate_distinct_targets(&same_absolute, &same_absolute_lexical).is_err());
        assert!(validate_distinct_targets(&tilde, &resolved_home).is_err());
        assert!(validate_distinct_targets(&same_absolute, &other_absolute).is_ok());

        let missing_home = ConfigResolutionContext::new(None);
        let left = VaultPath::parse("~/vault.db", &missing_home, STORE_PATH_FIELD).unwrap();
        let right = VaultPath::parse("~/vault.db", &missing_home, KEY_PATH_FIELD).unwrap();
        assert!(validate_distinct_targets(&left, &right).is_err());
        let different = VaultPath::parse("~/vault.key", &missing_home, KEY_PATH_FIELD).unwrap();
        assert!(validate_distinct_targets(&left, &different).is_ok());
    }

    #[test]
    fn current_effective_snapshot_resolves_root_derived_defaults_without_filesystem_access() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("data-root");
        let context = ConfigResolutionContext::new(Some(root.clone()));
        let snapshot = ConfigStore::new(ConfigDocument::new()).current();
        assert_eq!(snapshot.version(), 1);
        let default_store =
            VaultPath::parse(DEFAULT_STORE_PATH, &context, STORE_PATH_FIELD).unwrap();
        assert_eq!(
            default_store.resolved(),
            Some(root.join("local/vault.db").as_path())
        );
        assert!(!root.exists());
    }
}
