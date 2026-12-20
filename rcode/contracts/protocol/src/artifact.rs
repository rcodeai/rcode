//! Thread-safe collaborative artifact store for `ContextMode::SharedWorkspace` subagents.
//!
//! Spec: PROTO-API-02, CTR-API-03 key `shared.artifacts`

use crate::AgentId;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::{PoisonError, RwLock};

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

    /// Appends a new version under its artifact key.
    pub fn append(&self, entry: ArtifactEntry) {
        let mut entries = self
            .entries
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        entries.entry(entry.key.clone()).or_default().push(entry);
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

    /// Rebuilds a store by replaying snapshot entries in order.
    pub fn from_snapshot(entries: &[ArtifactEntry]) -> Self {
        let store = Self::new();
        for entry in entries {
            store.append(entry.clone());
        }
        store
    }
}
