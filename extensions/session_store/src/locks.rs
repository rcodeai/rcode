//! Poison-tolerant synchronous locks, weak per-key async lock table, and the process-wide
//! session gate (`STR-API-03`, `STR-API-05`).
//!
//! Per-`(SessionId, AgentId)` write locks are handed out from a weak table so concurrently
//! active contexts stay contention-free without leaking one lock per historical context.
//! The JSONL session gate is additionally keyed by the resolved sibling lock path and shared
//! by every store instance in the process, so cooperating instances can never invert the
//! kernel-lock → gate → context-lock order (`STR-API-05`).

use std::collections::HashMap;
use std::hash::Hash;
use std::path::PathBuf;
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

/// Process-wide in-process gate for one resolved JSONL lease lock file.
///
/// The kernel lock is still the cross-process authority; this gate only orders store
/// instances in the same process after each has acquired the kernel lock, keeping the
/// required `kernel lock → session gate → context locks` order (`STR-API-05`).
pub(crate) fn shared_session_gate(lock_path: PathBuf) -> Arc<AsyncMutex<()>> {
    static GATES: LazyLock<KeyedLocks<PathBuf>> = LazyLock::new(KeyedLocks::new);
    GATES.lock(&lock_path)
}
