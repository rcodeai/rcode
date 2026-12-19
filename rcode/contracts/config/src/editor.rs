//! CQC-API-03: Optional local configuration editor contract.
use crate::{PresentationKey, PresentationRow};
use rcode_core::{ConfigPath, ConfigReloadOutcome};
use std::future::Future;
use std::hash::{Hash, Hasher};
use std::pin::Pin;
use std::sync::Arc;

/// CQC-API-03: Standard-library future used by the object-safe editor service.
pub type EditorFuture<'a, T> =
    Pin<Box<dyn Future<Output = Result<T, EditorError>> + Send + 'a>>;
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
    ValidationRejected,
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
    pub unavailable: Option<InspectionUnavailable>,
}

/// CQC-API-03: One owner-declared safe static path, exact key, and verified description.
pub struct SafePathCandidate {
    pub path: ConfigPath,
    pub key: PresentationKey,
    pub description: &'static str,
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
    use super::{SaveConfirmation, SaveConfirmationKey};
    use std::collections::{HashMap, HashSet};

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
