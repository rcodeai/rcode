//! CQC-API-03: Optional local configuration editor contract.
use crate::{
    ConfigScope, Disclosure, EffectiveOrigin, InputSyntax, PresentationKey, PresentationRow,
    ProtectedEntry, SafeDisplayValue,
};
use rcode_core::{ConfigDiagnostic, ConfigPath, ConfigReloadOutcome};
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::pin::Pin;
use std::sync::Arc;

/// CQC-API-03: Standard-library future used by the object-safe editor service.
pub type EditorFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, EditorError>> + Send + 'a>>;

/// CQC-API-03: Parses one complete TOML dotted-key expression into exact configuration segments.
pub fn parse_editor_path(raw: &str) -> Result<ConfigPath, EditorError> {
    let trimmed_start = raw.trim_start();
    if trimmed_start.is_empty()
        || trimmed_start.starts_with('.')
        || ends_with_unquoted_separator(raw.trim_end())
    {
        return Err(EditorError::InvalidPath);
    }
    let keys = toml_edit::Key::parse(raw).map_err(|_| EditorError::InvalidPath)?;
    ConfigPath::new(keys.iter().map(|key| key.get())).map_err(|_| EditorError::InvalidPath)
}

/// CQC-API-03: Parses a show selector, accepting one optional final separator outside quotes.
pub fn parse_editor_show_path(raw: &str) -> Result<ConfigPath, EditorError> {
    let selected = if ends_with_unquoted_separator(raw) {
        &raw[..raw.len() - 1]
    } else {
        raw
    };
    parse_editor_path(selected)
}

fn ends_with_unquoted_separator(raw: &str) -> bool {
    if !raw.ends_with('.') {
        return false;
    }
    let mut quote: Option<char> = None;
    let mut escaped = false;
    for character in raw.chars() {
        match quote {
            Some('\'') => {
                if character == '\'' {
                    quote = None;
                }
            }
            Some(_) => {
                if escaped {
                    escaped = false;
                } else if character == '\\' {
                    escaped = true;
                } else if character == '"' {
                    quote = None;
                }
            }
            None => match character {
                '"' | '\'' => quote = Some(character),
                _ => {}
            },
        }
    }
    quote.is_none()
}
/// CQC-API-03: Value-free result of one editor mutation.
pub struct EditorReply<T> {
    pub operation_id: Option<rcode_protocol::OperationId>,
    pub outcome: Result<T, EditorError>,
}

/// CQC-API-03: Standard-library future used by editor mutations.
pub type EditorMutationFuture<'a, T> =
    Pin<Box<dyn Future<Output = EditorReply<T>> + Send + 'a>>;

/// CQC-API-03: Value-free failures exposed by local editor operations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum EditorError {
    InvalidPath,
    InvalidInput,
    ValidationRejected(ConfigDiagnostic),
    SourceUnavailable,
    Conflict,
    InvalidConfirmation,
    SaveFailed,
    Cancelled,
    TerminalObserverPanic { observer_id: &'static str, effective_version: u64 },
}

/// CQC-API-03: Value-free hint about source participation at display time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverrideHint {
    None,
    Present,
    Unknown,
}

/// CQC-API-03: Aggregate save counts and private path details, without exposing submitted values.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SaveStatus {
    pub unsaved_entries: usize,
    pub saved_but_masked_entries: usize,
    pub unsaved_paths: Vec<ConfigPath>,
    pub saved_but_masked_paths: Vec<ConfigPath>,
}

/// CQC-API-03: Why an inspection returned no safely presentable row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InspectionUnavailable {
    /// No owner registered the exact requested path.
    Unregistered,
    /// The path is registered, but its required presentation evidence is unavailable.
    Withheld,
}

/// CQC-API-03: Safe, aggregate editor status for the effective configuration.
pub struct EditorStatus {
    pub effective_version: u64,
    pub pending_paths: Vec<ConfigPath>,
    pub override_hint: OverrideHint,
    pub save: SaveStatus,
}

/// CQC-API-03: Safe presentation rows selected for inspection.
pub struct Inspection {
    pub rows: Vec<PresentationRow>,
    pub protected: Vec<ProtectedEntry>,
    pub unavailable: Option<InspectionUnavailable>,
    pub nested: Option<NestedMemberInspection>,
    pub effective_origin: Disclosure<EffectiveOrigin>,
}

/// CQC-API-03: A released effective member of a verified presentation.
pub struct NestedMemberInspection {
    pub path: ConfigPath,
    pub ancestor: PresentationKey,
    pub value: SafeDisplayValue,
}

/// CQC-API-03: One owner-declared safe static path, exact key, and verified description.
pub struct SafePathCandidate {
    pub path: ConfigPath,
    pub key: PresentationKey,
    pub syntax: Option<InputSyntax>,
    pub description: &'static str,
    pub configured_keys: Vec<String>,
}

/// CQC-API-03: Plaintext or save-safety warnings requiring explicit confirmation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum SaveWarning {
    PlaintextCredential,
    PlaintextSensitiveValue,
    UnknownSetting,
    MaskedEntry,
    TargetMetadataChanged,
    ReplacedValueFormattingLoss,
}

/// CQC-API-03: Result of an all-entry save plan.
pub enum SaveOutcome {
    Saved { entry_count: usize, saved_but_masked: usize },
    ConfirmationRequired {
        token: SaveConfirmation,
        warnings: Vec<SaveWarning>,
        paths: Vec<ConfigPath>,
        masked_paths: Vec<ConfigPath>,
    },
    NoEntries,
}

/// CQC-API-03: Core's authoritative outcome for the submitted edit.
pub struct EditOutcome {
    pub reload: ConfigReloadOutcome,
}

/// CQC-API-03: Project TOML target selected for project `Temp` staging and save (`CQC-API-03`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProjectFile {
    Shared,
    Local,
}

/// CQC-API-03: Explicit project workspace and file target; `canonical_cwd` comes only from trusted Session metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectTarget {
    pub canonical_cwd: std::path::PathBuf,
    pub file: ProjectFile,
}

/// CQC-API-03: Typed project `Temp` mutation receipt carrying workspace publication `revision`, never a global reload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectEditOutcome {
    pub canonical_cwd: std::path::PathBuf,
    pub file: ProjectFile,
    pub revision: u64,
}

/// CQC-API-03: Typed project save outcome carrying workspace publication `revision` and never `ConfigReloadOutcome`.
pub enum ProjectSaveOutcome {
    Saved {
        entry_count: usize,
        saved_but_masked: usize,
        revision: u64,
    },
    /// Durable atomic rename completed on disk, but this save committed no new post-save
    /// workspace publication. Carries NO `revision` (never an older or placeholder revision);
    /// the one-shot confirmation token remains consumed, the file is never rolled back, and
    /// Loader performs no automatic re-save. Callers MUST NOT automatically retry without a
    /// fresh read reconciliation (`CQC-API-03`, `CQC-ACC-22`).
    SavedUnpublished {
        entry_count: usize,
        saved_but_masked: usize,
    },
    ConfirmationRequired {
        token: SaveConfirmation,
        warnings: Vec<SaveWarning>,
        paths: Vec<ConfigPath>,
        masked_paths: Vec<ConfigPath>,
    },
    NoEntries,
}

/// CQC-API-03: Optional local editor implemented by the configuration loader.
pub trait ConfigEditor: Send + Sync + 'static {
    fn inspect<'a>(&'a self, path: Option<String>) -> EditorFuture<'a, Inspection>;
    fn status<'a>(&'a self) -> EditorFuture<'a, EditorStatus>;
    fn complete_path<'a>(&'a self, prefix: &'a [String])
        -> EditorFuture<'a, Vec<SafePathCandidate>>;
    fn set<'a>(
        &'a self,
        path: String,
        raw_toml_value: String,
        source: rcode_protocol::OperationSource,
    ) -> EditorMutationFuture<'a, EditOutcome>;
    fn unset<'a>(
        &'a self,
        path: String,
        source: rcode_protocol::OperationSource,
    ) -> EditorMutationFuture<'a, EditOutcome>;
    fn save<'a>(
        &'a self,
        confirmation: Option<SaveConfirmation>,
        source: rcode_protocol::OperationSource,
    ) -> EditorMutationFuture<'a, SaveOutcome>;

    fn inspect_scoped<'a>(&'a self, path: Option<String>, scope: ConfigScope)
        -> EditorFuture<'a, Inspection>;
    fn status_scoped<'a>(&'a self, scope: ConfigScope) -> EditorFuture<'a, EditorStatus>;
    fn complete_path_scoped<'a>(&'a self, prefix: &'a [String], scope: ConfigScope)
        -> EditorFuture<'a, Vec<SafePathCandidate>>;

    fn set_project<'a>(&'a self, path: String, raw_toml_value: String, target: ProjectTarget, source: rcode_protocol::OperationSource)
        -> EditorMutationFuture<'a, ProjectEditOutcome>;
    fn unset_project<'a>(&'a self, path: String, target: ProjectTarget, source: rcode_protocol::OperationSource)
        -> EditorMutationFuture<'a, ProjectEditOutcome>;
    fn save_project<'a>(&'a self, confirmation: Option<SaveConfirmation>, target: ProjectTarget, source: rcode_protocol::OperationSource)
        -> EditorMutationFuture<'a, ProjectSaveOutcome>;
}

/// Private identity allocation retained by all keys for one confirmation.
struct ConfirmationIdentity {
    _private: u8,
}

/// CQC-ACC-12: Opaque identity for one exact Loader-retained save plan.
///
/// Clones preserve identity; independently issued confirmations never compare equal while
/// their keys are retained. The private allocation cannot be constructed by contract users.
pub struct SaveConfirmationKey(Arc<ConfirmationIdentity>);

impl Clone for SaveConfirmationKey {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl PartialEq for SaveConfirmationKey {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl Eq for SaveConfirmationKey {}

impl Hash for SaveConfirmationKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        Arc::as_ptr(&self.0).hash(state);
    }
}

/// CQC-API-03 / CQC-ACC-12: Opaque, non-Clone, one-shot save confirmation token.
///
/// Only its issuing Loader should retain the paired key and plan. Consuming the token yields
/// the same identity, allowing the Loader to retrieve that immutable plan without replanning.
pub struct SaveConfirmation {
    key: SaveConfirmationKey,
}

impl SaveConfirmation {
    /// Issues a token and its opaque identity key for an immutable save plan.
    pub fn issue() -> (Self, SaveConfirmationKey) {
        let key = SaveConfirmationKey(Arc::new(ConfirmationIdentity { _private: 0 }));
        (Self { key: key.clone() }, key)
    }

    /// Consumes this one-shot token and returns the identity of its retained plan.
    pub fn into_key(self) -> SaveConfirmationKey {
        self.key
    }
}

#[cfg(test)]
mod tests {
    use super::{parse_editor_path, parse_editor_show_path, EditorError, SaveConfirmation, SaveConfirmationKey};
    use rcode_core::ConfigPath;
    use std::collections::{HashMap, HashSet};

    #[test]
    fn shared_editor_path_parser_decodes_complete_toml_dotted_keys() {
        let escaped = parse_editor_path(r#"providers."a\\b""#).expect("parse escaped key");
        let literal = parse_editor_path(r"providers.'a\b'").expect("parse literal key");
        assert_eq!(escaped, literal);
        assert_eq!(
            escaped.segments(),
            ["providers".to_owned(), "a\\b".to_owned()].as_slice()
        );
        assert_eq!(
            parse_editor_path(r#"providers."a.b""#)
                .expect("parse literal dot")
                .segments(),
            ["providers".to_owned(), "a.b".to_owned()].as_slice()
        );
        for raw in [
            "",
            ".",
            ".alpha",
            "alpha.",
            "alpha..beta",
            "alpha = 1",
            "alpha.beta = 1",
            "alpha = 1\nbeta = 2",
            "[alpha]",
        ] {
            assert_eq!(parse_editor_path(raw), Err(EditorError::InvalidPath), "{raw}");
        }
    }

    #[test]
    fn show_selector_accepts_one_optional_unquoted_trailing_separator() {
        assert_eq!(
            parse_editor_show_path("alpha.beta.").expect("trailing separator"),
            ConfigPath::new(["alpha", "beta"]).unwrap()
        );
        assert_eq!(
            parse_editor_show_path(r#"providers."a.b"."#).expect("quoted key separator"),
            ConfigPath::new(["providers", "a.b"]).unwrap()
        );
        assert_eq!(
            parse_editor_show_path(r#"providers."a.b.""#).expect("literal trailing dot in key"),
            ConfigPath::new(["providers", "a.b."]).unwrap()
        );
        for raw in ["alpha..", "..", ".alpha.", r#"providers."unterminated."#] {
            assert_eq!(
                parse_editor_show_path(raw),
                Err(EditorError::InvalidPath),
                "{raw}"
            );
        }
    }

    #[test]
    fn project_editor_outcomes_carry_workspace_revision_receipts() {
        use super::{Inspection, ProjectEditOutcome, ProjectFile, ProjectSaveOutcome, ProjectTarget};
        use crate::{Disclosure, EffectiveOrigin};
        use std::path::PathBuf;

        let shared_target = ProjectTarget {
            canonical_cwd: PathBuf::from("/workspace/shared"),
            file: ProjectFile::Shared,
        };
        let local_target = ProjectTarget {
            canonical_cwd: PathBuf::from("/workspace/shared"),
            file: ProjectFile::Local,
        };
        assert_ne!(shared_target, local_target);
        let edit = ProjectEditOutcome {
            canonical_cwd: shared_target.canonical_cwd.clone(),
            file: shared_target.file,
            revision: 42,
        };
        assert_eq!(edit.canonical_cwd, PathBuf::from("/workspace/shared"));
        assert_eq!(edit.file, ProjectFile::Shared);
        assert_eq!(edit.revision, 42);

        match (ProjectSaveOutcome::Saved {
            entry_count: 3,
            saved_but_masked: 1,
            revision: 43,
        }) {
            ProjectSaveOutcome::Saved { entry_count, saved_but_masked, revision } => {
                assert_eq!((entry_count, saved_but_masked, revision), (3, 1, 43));
            }
            _ => unreachable!(),
        }
        assert!(matches!(ProjectSaveOutcome::NoEntries, ProjectSaveOutcome::NoEntries));

        let inspection = Inspection {
            rows: Vec::new(),
            protected: Vec::new(),
            unavailable: None,
            nested: None,
            effective_origin: Disclosure::Known(EffectiveOrigin::Workspace),
        };
        assert_eq!(inspection.effective_origin, Disclosure::Known(EffectiveOrigin::Workspace));
    }

    #[test]
    fn gate3_saved_unpublished_has_write_counts_and_no_revision() {
        use super::ProjectSaveOutcome;

        let outcome = ProjectSaveOutcome::SavedUnpublished {
            entry_count: 5,
            saved_but_masked: 2,
        };
        match outcome {
            ProjectSaveOutcome::SavedUnpublished {
                entry_count,
                saved_but_masked,
            } => {
                assert_eq!((entry_count, saved_but_masked), (5, 2));
            }
            _ => panic!("expected SavedUnpublished"),
        }
    }

    #[test]
    fn consumed_confirmation_matches_its_retained_plan_key() {
        let (confirmation, key) = SaveConfirmation::issue();
        let cloned_key = key.clone();
        let plan = SaveConfirmation::issue().1;
        let confirmation_key = confirmation.into_key();

        let mut plans = HashMap::<SaveConfirmationKey, &'static str>::new();
        plans.insert(key.clone(), "confirmed plan");

        assert!(confirmation_key == key);
        assert_eq!(plans.get(&cloned_key), Some(&"confirmed plan"));
        assert_eq!(plans.get(&confirmation_key), Some(&"confirmed plan"));
        assert!(!plans.contains_key(&plan));
    }

    #[test]
    fn independently_issued_confirmation_keys_have_distinct_identity() {
        let first = SaveConfirmation::issue().1;
        let second = SaveConfirmation::issue().1;
        let retained = HashSet::from([first.clone(), second.clone()]);

        assert!(first != second);
        assert!(retained.contains(&first));
        assert!(retained.contains(&second));
        assert_eq!(retained.len(), 2);
    }
}
