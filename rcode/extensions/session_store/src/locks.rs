//! Poison-tolerant synchronous locks, weak per-key async lock table, and the process-wide
//! session gate (`STR-API-03`, `STR-API-05`).
//!
//! Per-`(SessionId, AgentId)` write locks are handed out from a weak table so concurrently
//! active contexts stay contention-free without leaking one lock per historical context.
//! The JSONL session gate is keyed by the resolved session root and shared by every store
//! instance in the process, giving process-local exclusion with gate → context-lock order
//! and no lock file or OS file lock (`STR-API-05`).

use std::collections::HashMap;
use std::hash::Hash;
use std::path::PathBuf;
use rcode_protocol::{SessionId, WorkspaceStorage};
use std::sync::{Arc, LazyLock, Mutex, MutexGuard, Weak};
use tokio::sync::Mutex as AsyncMutex;

/// Locks a synchronous state mutex, recovering from a poisoned holder.
///
/// State mutexes never guard an `.await`, so recovery cannot observe a half-updated value.
pub(crate) fn lock_or_recover<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Table of lazily created per-key async mutexes shared through weak references.
pub(crate) struct KeyedLocks<K> {
    entries: Mutex<HashMap<K, Weak<AsyncMutex<()>>>>,
}

impl<K: Eq + Hash + Clone> KeyedLocks<K> {
    pub(crate) fn new() -> Self {
        Self { entries: Mutex::new(HashMap::new()) }
    }

    /// Returns the lock for `key`, creating it on first use.
    pub(crate) fn lock(&self, key: &K) -> Arc<AsyncMutex<()>> {
        let mut entries = lock_or_recover(&self.entries);
        if let Some(existing) = entries.get(key).and_then(|weak| weak.upgrade()) {
            return existing;
        }
        if entries.len() >= 256 {
            entries.retain(|_, weak| weak.strong_count() > 0);
        }
        let created = Arc::new(AsyncMutex::new(()));
        entries.insert(key.clone(), Arc::downgrade(&created));
        created
    }
}

/// Process-wide gate for one resolved explicit-layout session root.
pub(crate) fn shared_session_gate(session_root: PathBuf) -> Arc<AsyncMutex<()>> {
    static GATES: LazyLock<KeyedLocks<PathBuf>> = LazyLock::new(KeyedLocks::new);
    GATES.lock(&session_root)
}

/// Process-wide gate for a session identity within one workspace storage service.
pub(crate) fn shared_workspace_session_gate(
    storage: &Arc<dyn WorkspaceStorage>,
    session_id: &SessionId,
) -> Arc<AsyncMutex<()>> {
    static GATES: LazyLock<KeyedLocks<(usize, SessionId)>> = LazyLock::new(KeyedLocks::new);
    let identity = Arc::as_ptr(storage) as *const () as usize;
    GATES.lock(&(identity, session_id.clone()))
}

/// Live in-process creation admission shared with workspace moves.
pub(crate) struct PendingCreate {
    pub(crate) id: SessionId,
    pub(crate) directory: PathBuf,
}

pub(crate) fn pending_creates(
    storage: &Arc<dyn WorkspaceStorage>,
) -> Arc<Mutex<Vec<PendingCreate>>> {
    static REGISTRIES: LazyLock<Mutex<HashMap<usize, Weak<Mutex<Vec<PendingCreate>>>>>> =
        LazyLock::new(|| Mutex::new(HashMap::new()));
    let identity = Arc::as_ptr(storage) as *const () as usize;
    let mut registries = lock_or_recover(&REGISTRIES);
    if let Some(registry) = registries.get(&identity).and_then(Weak::upgrade) {
        return registry;
    }
    let registry = Arc::new(Mutex::new(Vec::new()));
    registries.insert(identity, Arc::downgrade(&registry));
    registry
}

