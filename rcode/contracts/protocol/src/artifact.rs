//! Thread-safe collaborative artifact store for `ContextMode::SharedWorkspace` subagents.
//!
//! Spec: PROTO-API-02, CTR-API-03 key `shared.artifacts`

use crate::{
    AgentId, DataExpectation, DataMutationOutcome, SessionDataMutation,
};
use rcode_core::{CoreError, CoreResult};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{PoisonError, RwLock};

const ARTIFACT_RECORD_VERSION: u32 = 1;

/// One appended version of a shared artifact.
///
/// Spec: PROTO-API-02
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArtifactEntry {
    pub key: String,
    pub author: AgentId,
    pub content: String,
    pub created_at_ms: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ArtifactRecord {
    version: u32,
    revision: u64,
    entries: Vec<ArtifactEntry>,
}

fn artifact_codec_error() -> CoreError {
    CoreError::External {
        extension: "rcode-protocol".to_string(),
        message: "failed to encode or decode durable artifact record".to_string(),
    }
}

fn validate_record(key: &str, record: &ArtifactRecord) -> CoreResult<()> {
    if record.version != ARTIFACT_RECORD_VERSION
        || record.revision == 0
        || record.entries.is_empty()
        || record.entries.iter().any(|entry| entry.key != key)
    {
        return Err(artifact_codec_error());
    }
    Ok(())
}

/// Thread-safe append/versioned collaborative store for `ContextMode::SharedWorkspace` subagents.
///
/// Spec: PROTO-API-02
#[derive(Default)]
pub struct ArtifactStore {
    entries: RwLock<HashMap<String, Vec<ArtifactEntry>>>,
}

impl ArtifactStore {
    /// Creates an empty store.
    pub fn new() -> Self {
        Self::default()
    }

    /// Durably appends a new version under its artifact key. The live store changes only for
    /// visible durable outcomes (`Applied` or `CommittedDurabilityFailure`); `Conflict`,
    /// `Unchanged`, and pre-commit errors leave it unchanged.
    pub async fn append(
        &self,
        mutation: &dyn SessionDataMutation,
        entry: ArtifactEntry,
    ) -> CoreResult<DataMutationOutcome> {
        if entry.key.is_empty() {
            return Err(CoreError::Config(
                "artifact key must not be empty".to_string(),
            ));
        }

        let durable = mutation.get(&entry.key).await?;
        let (expectation, base_entries, next_inner_revision) = match durable {
            None => (
                DataExpectation::Absent,
                self.history(&entry.key),
                1u64,
            ),
            Some(data_entry) => {
                let entry_revision = data_entry.revision;
                let record: ArtifactRecord = serde_json::from_value(data_entry.value)
                    .map_err(|_| artifact_codec_error())?;
                validate_record(&entry.key, &record)?;
                let next_revision = record.revision.checked_add(1).ok_or_else(|| {
                    CoreError::LimitExceeded {
                        resource: "artifact revision".to_string(),
                        limit: usize::MAX,
                    }
                })?;
                (
                    DataExpectation::Revision(entry_revision),
                    record.entries,
                    next_revision,
                )
            }
        };

        let key = entry.key.clone();
        let mut next_entries = base_entries;
        next_entries.push(entry);
        let record = ArtifactRecord {
            version: ARTIFACT_RECORD_VERSION,
            revision: next_inner_revision,
            entries: next_entries.clone(),
        };
        let value = serde_json::to_value(&record).map_err(|_| artifact_codec_error())?;
        let outcome = mutation.set(&key, expectation, value).await?;
        if matches!(
            &outcome,
            DataMutationOutcome::Applied(_)
                | DataMutationOutcome::CommittedDurabilityFailure { .. }
        ) {
            let mut entries = self
                .entries
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            entries.insert(key, next_entries);
        }
        Ok(outcome)
    }

    /// Reconstructs a store from durable per-key session records. Fails closed on malformed or
    /// unknown-version records, revision zero, empty records, or key/entry mismatches.
    pub async fn load(mutation: &dyn SessionDataMutation) -> CoreResult<Self> {
        let keys = mutation.keys().await?;
        let mut entries = HashMap::with_capacity(keys.len());
        for key in keys {
            let data_entry = mutation
                .get(&key)
                .await?
                .ok_or_else(artifact_codec_error)?;
            let record: ArtifactRecord = serde_json::from_value(data_entry.value)
                .map_err(|_| artifact_codec_error())?;
            validate_record(&key, &record)?;
            entries.insert(key, record.entries);
        }
        Ok(Self {
            entries: RwLock::new(entries),
        })
    }

    /// Returns the newest version for `key`, if any.
    pub fn latest(&self, key: &str) -> Option<ArtifactEntry> {
        let entries = self.entries.read().unwrap_or_else(PoisonError::into_inner);
        entries.get(key).and_then(|versions| versions.last().cloned())
    }

    /// Returns every version for `key` in append order.
    pub fn history(&self, key: &str) -> Vec<ArtifactEntry> {
        let entries = self.entries.read().unwrap_or_else(PoisonError::into_inner);
        entries.get(key).cloned().unwrap_or_default()
    }

    /// Returns all artifact keys in deterministic ascending order.
    pub fn keys(&self) -> Vec<String> {
        let entries = self.entries.read().unwrap_or_else(PoisonError::into_inner);
        let mut keys: Vec<String> = entries.keys().cloned().collect();
        keys.sort();
        keys
    }

    /// Canonical session-wide snapshot: ascending keys, append order within each key.
    pub fn snapshot(&self) -> Vec<ArtifactEntry> {
        let entries = self.entries.read().unwrap_or_else(PoisonError::into_inner);
        let mut keys: Vec<&String> = entries.keys().collect();
        keys.sort();
        let mut snapshot = Vec::new();
        for key in keys {
            if let Some(versions) = entries.get(key) {
                snapshot.extend(versions.iter().cloned());
            }
        }
        snapshot
    }

    /// Rebuilds a store by replaying snapshot entries in order. This in-memory recovery helper
    /// never publishes a durable mutation.
    pub fn from_snapshot(entries: &[ArtifactEntry]) -> Self {
        let store = Self::new();
        for entry in entries {
            let mut map = store
                .entries
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            map.entry(entry.key.clone()).or_default().push(entry.clone());
        }
        store
    }
}
