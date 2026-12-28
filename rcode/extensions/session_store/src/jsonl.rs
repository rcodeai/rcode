//! Pure-Rust append-only JSONL backend (`STR-API-02`, `STR-API-03`, `STR-API-05`,
//! `STR-DEC-01..02`, `STR-DEC-05`).
//!
//! Layout (IDs are validated single path components before any path is derived):
//!
//! ```text
//! # Omitted data_dir (JSONL default, home injected for tests):
//! ~/.rcode/local/sessions/
//! ├── <session_id>.lock            # stable sibling lease lock; never unlinked
//! └── <session_id>/
//!     └── data/
//!         ├── meta.json
//!         ├── turns.jsonl
//!         ├── children.jsonl
//!         ├── prompt-cache.json  # optional cache metadata
//!         └── agents/
//!             ├── <agent_id>.jsonl
//!             ├── <agent_id>.jsonl.pending  # unresolved append barrier
//!             └── <agent_id>.recovery.json  # per-agent recovery record
//!
//! # Explicit data_dir:
//! <data_dir>/sessions/
//! ├── <session_id>.lock            # stable sibling lease lock; never unlinked
//! └── <session_id>/
//!     ├── meta.json
//!     ├── turns.jsonl
//!     ├── children.jsonl
//!     ├── prompt-cache.json  # optional cache metadata
//!     └── agents/
//!         ├── <agent_id>.jsonl
//!         ├── <agent_id>.jsonl.pending  # unresolved append barrier
//!         └── <agent_id>.recovery.json  # per-agent recovery record
//! ```
//!
//! Every JSONL history path is protected by an async write lock, with the internal agent key
//! ASCII-folded solely for synchronization; caller-supplied IDs and their on-disk path spelling
//! remain unchanged. Concurrent contexts never interleave partial JSON lines (`STR-API-03`,
//! `STR-EXC-04`). Session turn metrics and immutable child registrations use separate
//! append-only journals serialized by the lease. Their writes share a fail-closed append
//! boundary; message appends never rewrite existing records, and official histories retain
//! every appended message. Forks atomically replace the target history with a point-in-time
//! snapshot of the source through a unique same-directory temporary file plus atomic rename.
//!
//! Every session operation runs under one exclusive kernel file lock on the stable sibling
//! `<sessions_root>/<session_id>.lock` file (`STR-API-05`, `STR-DEC-05`). Lock files are
//! created once and never unlinked, truncated, or removed by `delete_session`. No JSONL
//! writer is cached across appends or lease boundaries: every append opens the current file
//! afresh, so a `rename` performed while no lease is held can never be orphaned by a stale
//! writer.
//!
//! Complete filesystem transactions run as one `tokio::task::spawn_blocking` closure that
//! owns a reference to the lease hold and an in-flight operation guard. Dropping the caller
//! future therefore cannot release the kernel lock or the process-local session gate while
//! the blocking OS work is still running. Explicit `release` closes the lease, waits for
//! those guards without holding the lease state lock, then unlocks and drops the sole hold
//! before releasing that state lock (`STR-ACC-09`).

use crate::common::{
    child_name_conflicts, child_registration_matches, data_error, duplicate_session,
    initialize_session_settings_meta, model_metadata_is_valid, patch_session_model_meta, released,
    released_lease, sort_sessions, unknown_session, validate_recovery_record,
};
use crate::id;
use crate::locks::{shared_session_gate, KeyedLocks};
use crate::runtime::{HotSettings, JsonlLayout, StoreRuntime};
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::prompt_cache::{
    PromptCacheStrategy, SessionPromptCache, SessionPromptCacheState, MAX_PROMPT_CACHE_BYTES,
};
use rcode_protocol::{
    child_history_prefix, AgentId, AgentRecovery, ChildConversation, DialogMessage,
    MessageAppendReceipt, SessionId, SessionLease, SessionMeta, SessionModelPatch,
    SessionSettingsInitializer, StoreDeleteOutcome, StoreModelPatchOutcome, TurnMetricsPage,
    TurnMetricsRecord, TurnMetricsSummary, TurnMetricsTotals, TurnMetricsView,
    TURN_METRICS_PAGE_MAX_LIMIT,
};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead, BufReader, ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{watch, OwnedMutexGuard, RwLock};

/// Initial and maximum wait between non-blocking kernel-lock attempts (`STR-API-05`).
const LEASE_POLL_INITIAL: Duration = Duration::from_millis(1);
const LEASE_POLL_MAX: Duration = Duration::from_millis(25);

const PROMPT_CACHE_FILE: &str = "prompt-cache.json";

/// Durable JSONL `SessionStore` backend rooted at the layout resolved during `init`.
pub(crate) struct JsonlSessionStore {
    runtime: Arc<StoreRuntime>,
    layout: JsonlLayout,
    sessions_root: PathBuf,
    context_locks: KeyedLocks<ContextKey>,
    /// Recovery records last written by this live store instance. A record whose exact bytes
    /// still match may be used for in-process barriers; a pre-existing or replaced record cannot
    /// authorize crash retry without durable write evidence (`STR-API-03`).
    recovery_writes: std::sync::Mutex<HashMap<(SessionId, AgentId), [u8; 32]>>,
    #[cfg(test)]
    recovery_replacement_durable: bool,
    #[cfg(test)]
    test_gate: Option<Arc<TransactionGate>>,
    #[cfg(test)]
    test_list_gate: Option<Arc<ListingGate>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ContextKey {
    session: SessionId,
    // This key is internal to JSONL synchronization; history paths keep the original AgentId.
    agent: AgentId,
}

enum ForkHistory {
    Exact,
    Child(Option<Arc<[String]>>),
}

fn context_lock_key(session_id: &SessionId, agent_id: &AgentId) -> ContextKey {
    ContextKey { session: session_id.clone(), agent: AgentId::new(agent_id.0.to_ascii_lowercase()) }
}

fn lock_order(key: &ContextKey) -> (&str, &str) {
    (key.session.0.as_str(), key.agent.0.as_str())
}

#[cfg(test)]
mod context_lock_key_tests {
    use super::*;

    // Spec: STR-API-03, STR-API-05
    #[test]
    fn jsonl_context_keys_ascii_fold_only_agent_ids() {
        let session = SessionId::new("Session");
        let source = AgentId::new("Worker.A");
        let alias = AgentId::new("wORKER.a");
        let other = AgentId::new("worker.b");

        let source_key = context_lock_key(&session, &source);
        assert_eq!(source_key, context_lock_key(&session, &alias));
        assert_ne!(source_key, context_lock_key(&session, &other));
        assert_eq!(source_key.session, session);
        assert_eq!(source_key.agent, AgentId::new("worker.a"));
        assert_eq!(source.0, "Worker.A");
        assert_eq!(alias.0, "wORKER.a");
    }
}

impl JsonlSessionStore {
    pub(crate) async fn open(runtime: Arc<StoreRuntime>) -> CoreResult<Self> {
        let layout = runtime
            .jsonl_layout()
            .cloned()
            .ok_or_else(|| {
                CoreError::Config(
                    "session_store JSONL storage layout is unavailable".to_string(),
                )
            })?;
        let sessions_root = layout.sessions_root();
        tokio::fs::create_dir_all(&sessions_root).await?;
        Ok(Self {
            runtime,
            layout,
            sessions_root,
            context_locks: KeyedLocks::new(),
            recovery_writes: std::sync::Mutex::new(HashMap::new()),
            #[cfg(test)]
            recovery_replacement_durable: cfg!(unix),
            #[cfg(test)]
            test_gate: None,
            #[cfg(test)]
            test_list_gate: None,
        })
    }

    /// Test-only, per-instance pause seam used to hold a blocking transaction at a known
    /// point while a test drops the caller future or starts an explicit release.
    #[cfg(test)]
    pub(crate) fn install_test_gate(&mut self, gate: Arc<TransactionGate>) {
        self.test_gate = Some(gate);
    }

    /// Snapshot of the installed test seam; compiled only for unit tests.
    #[cfg(test)]
    fn test_pause(&self) -> TestPause {
        TestPause { gate: self.test_gate.as_ref().map(Arc::clone) }
    }

    /// Install the listing seam once; the store must still be uniquely owned.
    #[cfg(test)]
    pub(crate) fn install_test_list_gate(&mut self, gate: Arc<ListingGate>) {
        self.test_list_gate = Some(gate);
    }

    /// Pauses after enumerating the configured session entry, before its type or metadata
    /// is read. Compiled only for unit tests; production listing has no hook.
    #[cfg(test)]
    async fn test_list_pause(&self, entry: &tokio::fs::DirEntry) {
        if let Some(gate) = &self.test_list_gate {
            gate.point(entry).await;
        }
    }

    fn meta_path(&self, session_id: &SessionId) -> PathBuf {
        self.layout.meta_path(session_id)
    }

    fn agents_dir(&self, session_id: &SessionId) -> PathBuf {
        self.layout.agents_dir(session_id)
    }

    fn agent_path(&self, session_id: &SessionId, agent_id: &AgentId) -> PathBuf {
        self.layout.agent_path(session_id, agent_id)
    }

    fn recovery_path(&self, session_id: &SessionId, agent_id: &AgentId) -> PathBuf {
        self.agents_dir(session_id)
            .join(format!("{}.recovery.json", agent_id.0))
    }

    fn remember_recovery_write(
        &self,
        session_id: &SessionId,
        agent_id: &AgentId,
        encoded: &[u8],
    ) {
        let key = (session_id.clone(), agent_id.clone());
        let digest: [u8; 32] = Sha256::digest(encoded).into();
        crate::locks::lock_or_recover(&self.recovery_writes).insert(key, digest);
    }

    fn recovery_write_matches(
        &self,
        session_id: &SessionId,
        agent_id: &AgentId,
        encoded: &[u8],
    ) -> bool {
        let key = (session_id.clone(), agent_id.clone());
        let writes = crate::locks::lock_or_recover(&self.recovery_writes);
        let digest: [u8; 32] = Sha256::digest(encoded).into();
        writes.get(&key).is_some_and(|written| *written == digest)
    }

    fn forget_recovery_writes(&self, session_id: &SessionId) {
        crate::locks::lock_or_recover(&self.recovery_writes)
            .retain(|(session, _), _| session != session_id);
    }

    /// Whether this platform can durably order an atomic replacement of a recovery sidecar.
    /// Windows directory-entry replacement ordering is not guaranteed by available ordinary-user
    /// APIs, so cross-process crash retry must remain disabled there (`STR-API-03`).
    fn recovery_replacement_is_durable(&self) -> bool {
        #[cfg(test)]
        let durable = self.recovery_replacement_durable;
        #[cfg(not(test))]
        let durable = cfg!(unix);
        durable
    }

    #[cfg(test)]
    pub(crate) fn set_recovery_replacement_durable_for_test(&mut self, durable: bool) {
        self.recovery_replacement_durable = durable;
    }
    fn turn_metrics_path(&self, session_id: &SessionId) -> PathBuf {
        self.layout.session_dir(session_id).join("turns.jsonl")
    }

    fn child_conversations_path(&self, session_id: &SessionId) -> PathBuf {
        self.layout.session_dir(session_id).join("children.jsonl")
    }

    fn named_admission_marker_path(
        &self,
        session_id: &SessionId,
        agent_id: &AgentId,
    ) -> PathBuf {
        named_admission_marker_path(&self.layout.session_dir(session_id), agent_id)
    }

    fn prompt_cache_path(&self, session_id: &SessionId) -> PathBuf {
        self.layout.session_dir(session_id).join(PROMPT_CACHE_FILE)
    }


    /// Stable sibling lock file for one session (`STR-API-05`, `STR-EXC-05`).
    fn lock_path(&self, session_id: &SessionId) -> PathBuf {
        self.sessions_root.join(format!("{}.lock", session_id.0))
    }

    /// Opens the never-unlinked sibling lock file and acquires its kernel advisory lock.
    ///
    /// `try_lock` is non-blocking; while another holder owns the lease this polls with a
    /// bounded Tokio `time` backoff. Dropping the acquisition future drops the open file and
    /// therefore releases exactly the lock this future owns, if any (`STR-API-05`).
    async fn acquire_kernel_lock(&self, path: &Path) -> CoreResult<std::fs::File> {
        let lock_file = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .open(path)
            .map_err(|error| {
                data_error(format!(
                    "failed to open session lease lock {}: {error}",
                    path.display()
                ))
            })?;
        let mut backoff = LEASE_POLL_INITIAL;
        loop {
            match lock_file.try_lock() {
                Ok(()) => return Ok(lock_file),
                Err(std::fs::TryLockError::WouldBlock) => {
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(LEASE_POLL_MAX);
                }
                Err(error) => {
                    return Err(data_error(format!(
                        "failed to lock session lease file {}: {error}",
                        path.display()
                    )))
                }
            }
        }
    }

    /// Acquires the kernel lock outermost, then the process-wide session gate (`STR-API-05`).
    async fn acquire_lease(
        self: &Arc<Self>,
        session_id: &SessionId,
    ) -> CoreResult<JsonlSessionLease> {
        let lock_path = self.lock_path(session_id);
        let lock_file = self.acquire_kernel_lock(&lock_path).await?;
        let gate = shared_session_gate(lock_path);
        let gate = gate.lock_owned().await;
        let hold = Arc::new(JsonlLeaseHold {
            lock_file,
            _gate: gate,
            in_flight: InFlightOperations::new(),
        });
        let mut lease = JsonlSessionLease::new(
            session_id.clone(),
            Arc::clone(self),
            hold,
        );
        let operation = lease.begin_operation().await?;
        let requested_session = session_id.clone();
        let session_root = self.layout.session_root(session_id);
        let meta_path = self.meta_path(session_id);
        let meta = run_blocking(operation, move || {
            read_session_meta_sync(&requested_session, &session_root, &meta_path)
        })
        .await;
        match meta {
            Ok(meta) => {
                lease.validated_meta = meta;
                Ok(lease)
            }
            Err(error) => released(Err(error), lease.release().await),
        }
    }

    /// Standalone acquisition used by `load_session`/`delete_session` and checkpoint capture:
    /// a missing session is the store's identity error (`PROTO-API-06`, `STR-API-06`).
    pub(crate) async fn existing_lease(
        self: &Arc<Self>,
        session_id: &SessionId,
    ) -> CoreResult<JsonlSessionLease> {
        let lease = self.acquire_lease(session_id).await?;
        if lease.validated_meta.is_some() {
            Ok(lease)
        } else {
            released(Err(unknown_session(session_id)), lease.release().await)
        }
    }

    /// Creates a session under its internally acquired lease, rejecting an existing
    /// `SessionId` without touching metadata or history (`PROTO-API-06`, `STR-API-05`). The
    /// existence check and metadata commit share the lease, so concurrent duplicate creates
    /// admit exactly one winner.
    pub(crate) async fn create_session(
        self: &Arc<Self>,
        meta: SessionMeta,
    ) -> CoreResult<()> {
        let session_id = meta.session_id.clone();
        let lease = self.acquire_lease(&session_id).await?;
        let existing_session = lease.validated_meta.is_some();
        let operation = lease.begin_operation().await?;
        let meta_path = self.meta_path(&session_id);
        let session_root = self.layout.session_root(&session_id);
        let session_dir = self.layout.session_dir(&session_id);
        let agents_dir = self.agents_dir(&session_id);
        let fsync = self.runtime.hot().fsync_on_append;
        #[cfg(test)]
        let pause = self.test_pause();
        let cleanup_session = session_id.clone();
        let result = run_blocking(operation, move || -> CoreResult<()> {
            let mut created_session_root = false;
            let mut created_session_dir = false;
            let mut created_agents_dir = false;
            let result = (|| -> CoreResult<()> {
                if existing_session {
                    return Err(duplicate_session(&session_id));
                }
                let sessions_root = session_root.parent().expect("session root has a parent");
                std::fs::create_dir_all(sessions_root)?;
                std::fs::create_dir(&session_root)?;
                created_session_root = true;
                if session_dir != session_root {
                    std::fs::create_dir(&session_dir)?;
                    created_session_dir = true;
                }
                if agents_dir != session_dir && agents_dir != session_root {
                    std::fs::create_dir(&agents_dir)?;
                    created_agents_dir = true;
                }
                let encoded = serde_json::to_vec_pretty(&meta).map_err(|error| {
                    data_error(format!("failed to encode session metadata: {error}"))
                })?;
                #[cfg(test)]
                let written = write_atomic_sync(&meta_path, &encoded, fsync, &pause);
                #[cfg(not(test))]
                let written = write_atomic_sync(&meta_path, &encoded, fsync);
                written
            })();
            if result.is_err()
                && matches!(
                    std::fs::symlink_metadata(&meta_path),
                    Err(error) if error.kind() == ErrorKind::NotFound
                )
            {
                if created_agents_dir {
                    let _ = std::fs::remove_dir(&agents_dir);
                }
                if created_session_dir {
                    let _ = std::fs::remove_dir(&session_dir);
                }
                if created_session_root {
                    let _ = std::fs::remove_dir(&session_root);
                }
            }
            result
        })
        .await;
        if result.is_ok() {
            self.forget_recovery_writes(&cleanup_session);
        }
        released(result, lease.release().await)
    }

    /// Acquires the exclusive per-session lease after confirming the session exists
    /// (`PROTO-API-06`, `STR-API-05`).
    pub(crate) async fn lease_session(
        self: &Arc<Self>,
        session_id: &SessionId,
    ) -> CoreResult<Arc<dyn SessionLease>> {
        let lease: Arc<dyn SessionLease> = Arc::new(self.existing_lease(session_id).await?);
        Ok(lease)
    }

    /// Standalone leased metadata read (`PROTO-API-06`, `STR-API-05`).
    pub(crate) async fn load_session(
        self: &Arc<Self>,
        session_id: &SessionId,
    ) -> CoreResult<SessionMeta> {
        let lease = self.existing_lease(session_id).await?;
        let result = lease
            .validated_meta
            .clone()
            .ok_or_else(|| unknown_session(session_id))
            .and_then(|meta| {
                if model_metadata_is_valid(&meta) {
                    Ok(meta)
                } else {
                    Err(data_error("stored session contains invalid model metadata"))
                }
            });
        released(result, lease.release().await)
    }

    /// Atomically merges a metadata patch into the latest stored metadata under the internally
    /// acquired session lease: omitted keys survive, `Some` sets, and `None` deletes
    /// (`STR-API-03`, `STR-API-05`, `STR-ACC-17`).
    // Spec: STR-API-03, STR-API-05, STR-ACC-17
    pub(crate) async fn update_session_metadata(
        self: &Arc<Self>,
        session_id: &SessionId,
        metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<SessionMeta> {
        let lease = self.existing_lease(session_id).await?;
        let mut meta = lease
            .validated_meta
            .clone()
            .expect("existing lease carries validated session metadata");
        let operation = lease.begin_operation().await?;
        let path = self.meta_path(session_id);
        let fsync = self.runtime.hot().fsync_on_append;
        #[cfg(test)]
        let pause = self.test_pause();
        let result = run_blocking(operation, move || -> CoreResult<SessionMeta> {
            for (key, value) in metadata {
                match value {
                    Some(value) => {
                        meta.metadata.insert(key, value);
                    }
                    None => {
                        meta.metadata.remove(&key);
                    }
                }
            }
            let encoded = serde_json::to_vec_pretty(&meta).map_err(|error| {
                data_error(format!("failed to encode session metadata: {error}"))
            })?;
            #[cfg(test)]
            let written = write_atomic_sync(&path, &encoded, fsync, &pause);
            #[cfg(not(test))]
            let written = write_atomic_sync(&path, &encoded, fsync);
            written?;
            Ok(meta)
        })
        .await;
        released(result, lease.release().await)
    }

    /// Applies model-selection changes to the latest metadata under one exclusive session lease.
    // Spec: PROTO-API-06, STR-API-05
    pub(crate) async fn patch_session_model(
        self: &Arc<Self>,
        session_id: &SessionId,
        patch: SessionModelPatch,
    ) -> CoreResult<StoreModelPatchOutcome> {
        let lease = self.existing_lease(session_id).await?;
        let mut meta = lease
            .validated_meta
            .clone()
            .expect("existing lease carries validated session metadata");
        let changed = match patch_session_model_meta(&mut meta, &patch) {
            Ok(changed) => changed,
            Err(error) => return released(Err(error), lease.release().await),
        };
        if !changed {
            return released(
                Ok(StoreModelPatchOutcome { meta, changed: false }),
                lease.release().await,
            );
        }

        let operation = lease.begin_operation().await?;
        let path = self.meta_path(session_id);
        let fsync = self.runtime.hot().fsync_on_append;
        #[cfg(test)]
        let pause = self.test_pause();
        let result = run_blocking(operation, move || -> CoreResult<StoreModelPatchOutcome> {
            let encoded = serde_json::to_vec_pretty(&meta).map_err(|error| {
                data_error(format!("failed to encode session metadata: {error}"))
            })?;
            #[cfg(test)]
            let written = write_atomic_sync(&path, &encoded, fsync, &pause);
            #[cfg(not(test))]
            let written = write_atomic_sync(&path, &encoded, fsync);
            written?;
            Ok(StoreModelPatchOutcome { meta, changed: true })
        })
        .await;
        released(result, lease.release().await)
    }

    /// Applies one missing-only session settings initialization to the latest metadata under
    /// one exclusive session lease (`PROTO-API-06`, `CQC-INV-90`). Validation and initializer
    /// errors leave persisted metadata untouched, and a no-op performs no write.
    // Spec: PROTO-API-06, STR-API-03
    pub(crate) async fn initialize_session_settings(
        self: &Arc<Self>,
        session_id: &SessionId,
        initializer: &dyn SessionSettingsInitializer,
    ) -> CoreResult<StoreModelPatchOutcome> {
        let lease = self.existing_lease(session_id).await?;
        let meta = lease
            .validated_meta
            .clone()
            .expect("existing lease carries validated session metadata");
        let merged = match initialize_session_settings_meta(&meta, initializer) {
            Ok(Some(merged)) => merged,
            Ok(None) => {
                return released(
                    Ok(StoreModelPatchOutcome { meta, changed: false }),
                    lease.release().await,
                );
            }
            Err(error) => return released(Err(error), lease.release().await),
        };
        let operation = lease.begin_operation().await?;
        let path = self.meta_path(session_id);
        let fsync = self.runtime.hot().fsync_on_append;
        #[cfg(test)]
        let pause = self.test_pause();
        let result = run_blocking(operation, move || -> CoreResult<StoreModelPatchOutcome> {
            let encoded = serde_json::to_vec_pretty(&merged).map_err(|error| {
                data_error(format!("failed to encode session metadata: {error}"))
            })?;
            #[cfg(test)]
            let written = write_atomic_sync(&path, &encoded, fsync, &pause);
            #[cfg(not(test))]
            let written = write_atomic_sync(&path, &encoded, fsync);
            written?;
            Ok(StoreModelPatchOutcome { meta: merged, changed: true })
        })
        .await;
        released(result, lease.release().await)
    }

    pub(crate) async fn list_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        let mut entries = match tokio::fs::read_dir(&self.sessions_root).await {
            Ok(entries) => entries,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
            Err(error) => return Err(error.into()),
        };
        let mut metas = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            #[cfg(test)]
            self.test_list_pause(&entry).await;
            let file_type = match entry.file_type().await {
                Ok(file_type) => file_type,
                // A cooperating process removed the enumerated entry after read_dir
                // observed it (`STR-ACC-16`).
                Err(error) if error.kind() == ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            if !file_type.is_dir() {
                continue;
            }
            let meta_path = self.layout.entry_meta_path(&entry.path());
            let encoded = match tokio::fs::read(&meta_path).await {
                Ok(encoded) => encoded,
                // Directory created but metadata not committed yet, or the session
                // vanished after enumeration. Only NotFound is skippable (`STR-ACC-16`).
                Err(error) if error.kind() == ErrorKind::NotFound => continue,
                Err(error) => return Err(error.into()),
            };
            let meta = serde_json::from_slice::<SessionMeta>(&encoded).map_err(|error| {
                data_error(format!("failed to decode {}: {error}", meta_path.display()))
            })?;
            metas.push(meta);
        }
        sort_sessions(&mut metas);
        Ok(metas)
    }

    /// Deletes session data under the internally acquired lease without touching the stable
    /// sibling lock file (`STR-API-05`, `STR-ACC-08`).
    // Spec: PROTO-API-06, STR-API-05
    pub(crate) async fn delete_session(
        self: &Arc<Self>,
        session_id: &SessionId,
    ) -> CoreResult<StoreDeleteOutcome> {
        let lease = self.acquire_lease(session_id).await?;
        if lease.validated_meta.is_none() {
            return released(Ok(StoreDeleteOutcome::NotFound), lease.release().await);
        }
        let operation = lease.begin_operation().await?;
        let session_root = self.layout.session_root(session_id);
        #[cfg(test)]
        let pause = self.test_pause();
        let result = run_blocking(operation, move || -> CoreResult<StoreDeleteOutcome> {
            #[cfg(test)]
            pause.point();
            match std::fs::remove_dir_all(&session_root) {
                Ok(()) => Ok(StoreDeleteOutcome::Deleted),
                Err(error) if error.kind() == ErrorKind::NotFound => {
                    Ok(StoreDeleteOutcome::NotFound)
                }
                Err(error) => Err(error.into()),
            }
        })
        .await;
        if matches!(result, Ok(StoreDeleteOutcome::Deleted)) {
            self.forget_recovery_writes(session_id);
        }
        released(result, lease.release().await)
    }

    /// JSONL writers are lease-scoped and never cached, so shutdown has nothing to flush
    /// (`STR-API-01`, `STR-API-05`).
    pub(crate) async fn flush(&self) -> CoreResult<()> {
        Ok(())
    }
}

/// Resources held for exactly one lease lifetime: the kernel lock file, the process-wide
/// session gate, and the in-flight transaction count (`STR-API-05`).
///
/// Every admitted filesystem transaction takes an [`LeaseOperation`], which owns an `Arc` of
/// this hold. The kernel lock and the session gate therefore outlive the caller future and
/// remain held until the operation guard drops after its OS work, not merely until the
/// caller future is dropped (`STR-ACC-09`).
struct JsonlLeaseHold {
    lock_file: std::fs::File,
    _gate: OwnedMutexGuard<()>,
    in_flight: Arc<InFlightOperations>,
}

struct InFlightOperations {
    active: AtomicUsize,
    /// Publication sequence only: every guard drop advances it and wakes waiters, which
    /// always re-read `active`. No count value is published, so concurrent drops cannot
    /// reorder a stale count over the final zero, and the last drop's notification is never
    /// lost.
    changed: watch::Sender<u64>,
}

impl InFlightOperations {
    fn new() -> Arc<Self> {
        let (changed, _) = watch::channel(0);
        Arc::new(Self { active: AtomicUsize::new(0), changed })
    }

    fn begin(self: &Arc<Self>) -> OperationCount {
        self.active.fetch_add(1, Ordering::SeqCst);
        OperationCount { in_flight: Arc::clone(self) }
    }

    /// Waits until the atomic count is zero, re-checking it after every wake. A wake that
    /// does not correspond to zero therefore never completes the wait early.
    async fn wait_idle(&self) {
        let mut changed = self.changed.subscribe();
        loop {
            if self.active.load(Ordering::SeqCst) == 0 {
                return;
            }
            if changed.changed().await.is_err() {
                return;
            }
        }
    }
}

/// Counted lifetime of one admitted operation. Drop publishes a change notification after
/// the decrement; waiters wake and re-read the atomic count.
struct OperationCount {
    in_flight: Arc<InFlightOperations>,
}

impl Drop for OperationCount {
    fn drop(&mut self) {
        self.in_flight.active.fetch_sub(1, Ordering::SeqCst);
        self.in_flight
            .changed
            .send_modify(|sequence| *sequence = sequence.wrapping_add(1));
    }
}

/// One admitted operation. Dropping it after the operation ends drops this operation's
/// reference to the lease hold before the counted lifetime drops and wakes a waiting
/// `release`, so no operation can still retain the gate when release returns.
struct LeaseOperation {
    _hold: Arc<JsonlLeaseHold>,
    _count: OperationCount,
}

impl JsonlLeaseHold {
    fn begin(self: &Arc<Self>) -> LeaseOperation {
        let count = self.in_flight.begin();
        LeaseOperation { _hold: Arc::clone(self), _count: count }
    }

    /// Unlocks the kernel lease. The caller must have observed a completed `wait_idle`.
    fn unlock(&self) -> CoreResult<()> {
        self.lock_file.unlock().map_err(|error| {
            data_error(format!("failed to unlock session lease file: {error}"))
        })
    }
}

/// Runs one complete synchronous `std::fs` transaction on the blocking pool while owning the
/// lease hold and its in-flight operation guard (`STR-API-05`, `STR-ACC-09`). The guards live
/// inside the actual blocking closure, so dropping the awaiting future or the runtime cannot
/// release the kernel lock or the process-local gate before the OS work finishes. When the
/// closure returns, `LeaseOperation` drops the held `Arc` before the counter wakes a waiting
/// `release`, so that release can only observe zero once no blocking task still holds the
/// gate.
async fn run_blocking<T, F>(operation: LeaseOperation, transaction: F) -> CoreResult<T>
where
    T: Send + 'static,
    F: FnOnce() -> CoreResult<T> + Send + 'static,
{
    tokio::task::spawn_blocking(move || {
        let _operation = operation;
        transaction()
    })
    .await
    .map_err(|error| {
        data_error(format!("session store filesystem transaction was interrupted: {error}"))
    })?
}

/// Exact leased state of one JSONL session for checkpoint capture/preflight (`STR-API-06`).
///
/// Turn metrics preserve append order; child registrations, agents, and files are sorted
/// ascending by child `AgentId`, `AgentId`, and relative path respectively. File lengths and
/// SHA-256 digests cover the exact on-disk bytes read under the lease.
// Spec: STR-API-06
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CapturedJsonlSession {
    pub(crate) meta: SessionMeta,
    pub(crate) agents: Vec<CapturedJsonlAgent>,
    pub(crate) turn_metrics: Vec<TurnMetricsRecord>,
    pub(crate) child_conversations: Vec<ChildConversation>,
    /// Sorted ascending by `AgentId` and unique (`STR-API-06`).
    pub(crate) recovery_records: Vec<(AgentId, AgentRecovery)>,
    pub(crate) files: Vec<CapturedJsonlFile>,
    /// Exact bytes for every managed file in `files`, sorted by relative path (`STR-API-06`).
    pub(crate) file_bytes: Vec<(String, Vec<u8>)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CapturedJsonlAgent {
    pub(crate) agent_id: AgentId,
    pub(crate) messages: Vec<DialogMessage>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CapturedJsonlFile {
    pub(crate) relative_path: String,
    pub(crate) byte_len: u64,
    pub(crate) sha256: [u8; 32],
}

/// Session-bound JSONL lease (`PROTO-API-06`, `STR-API-05`).
pub(crate) struct JsonlSessionLease {
    session_id: SessionId,
    store: Arc<JsonlSessionStore>,
    validated_meta: Option<SessionMeta>,
    state: RwLock<JsonlLeaseState>,
    journal_lock: Arc<tokio::sync::Mutex<()>>,
    cache_update_lock: Arc<tokio::sync::Mutex<()>>,
    route_metadata_lock: Arc<tokio::sync::Mutex<()>>,
    #[cfg(test)]
    cache_lock_waiting: std::sync::Mutex<Option<Arc<tokio::sync::Notify>>>,

}

struct JsonlLeaseState {
    released: bool,
    hold: Option<Arc<JsonlLeaseHold>>,
}

impl JsonlSessionLease {
    fn new(
        session_id: SessionId,
        store: Arc<JsonlSessionStore>,
        hold: Arc<JsonlLeaseHold>,
    ) -> Self {
        Self {
            session_id,
            store,
            validated_meta: None,
            state: RwLock::new(JsonlLeaseState { released: false, hold: Some(hold) }),
            journal_lock: Arc::new(tokio::sync::Mutex::new(())),
            cache_update_lock: Arc::new(tokio::sync::Mutex::new(())),
            route_metadata_lock: Arc::new(tokio::sync::Mutex::new(())),
            #[cfg(test)]
            cache_lock_waiting: std::sync::Mutex::new(None),
        }
    }

    #[cfg(test)]
    pub(crate) fn set_cache_lock_waiting(&self, waiting: Arc<tokio::sync::Notify>) {
        *crate::locks::lock_or_recover(&self.cache_lock_waiting) = Some(waiting);
    }

    /// Admits one operation, rejecting every operation after `release` (`STR-API-05`).
    async fn begin_operation(&self) -> CoreResult<LeaseOperation> {
        let state = self.state.read().await;
        if state.released {
            return Err(released_lease(&self.session_id));
        }
        state
            .hold
            .as_ref()
            .map(|hold| hold.begin())
            .ok_or_else(|| released_lease(&self.session_id))
    }

    fn context_key(&self, agent_id: &AgentId) -> ContextKey {
        context_lock_key(&self.session_id, agent_id)
    }

    /// Appends one message under the same serialized lease/context locks and history
    /// transaction; official histories preserve complete messages and report no removals.
    async fn append_message_impl(
        &self,
        agent_id: &AgentId,
        message: DialogMessage,
    ) -> CoreResult<MessageAppendReceipt> {
        id::validate_agent_id(agent_id)?;
        let store = Arc::clone(&self.store);
        let key = self.context_key(agent_id);
        let context_lock = store.context_locks.lock(&key);
        let marker_path = store.named_admission_marker_path(&self.session_id, agent_id);
        let agents_dir = store.agents_dir(&self.session_id);
        let path = store.agent_path(&self.session_id, agent_id);
        let encoded = serialize_messages(std::slice::from_ref(&message))?;
        let hot = store.runtime.hot();
        loop {
            let operation = self.begin_operation().await?;
            self.resolve_pending_named_admission_markers(std::slice::from_ref(&marker_path))
                .await?;
            let context_guard = Arc::clone(&context_lock).lock_owned().await;
            if marker_exists(&marker_path)? {
                drop(context_guard);
                continue;
            }
            #[cfg(test)]
            let pause = store.test_pause();
            // One blocking transaction owns the fresh handle and its flush/fsync, so no writer
            // can survive a lease gap or a rename performed while no lease is held
            // (`STR-API-05`, `STR-ACC-10`).
            return run_blocking(operation, move || {
                let _context_guard = context_guard;
                #[cfg(test)]
                let appended = append_message_sync(
                    &path,
                    &agents_dir,
                    &encoded,
                    hot,
                    &pause,
                    None,
                );
                #[cfg(not(test))]
                let appended = append_message_sync(&path, &agents_dir, &encoded, hot);
                appended?;
                Ok(MessageAppendReceipt { removed_positions: Vec::new() })
            })
            .await;
        }
    }


    async fn fork_history(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
        history: ForkHistory,
    ) -> CoreResult<()> {
        id::validate_agent_id(source_agent)?;
        id::validate_agent_id(target_agent)?;
        let store = Arc::clone(&self.store);
        let source_key = self.context_key(source_agent);
        let target_key = self.context_key(target_agent);
        let source_marker = store.named_admission_marker_path(&self.session_id, source_agent);
        let target_marker = store.named_admission_marker_path(&self.session_id, target_agent);
        loop {
            let operation = self.begin_operation().await?;
            self.resolve_pending_named_admission_markers(&[
                source_marker.clone(),
                target_marker.clone(),
            ])
            .await?;
            if source_key == target_key {
                let context_lock = store.context_locks.lock(&source_key);
                let context_guard = context_lock.lock_owned().await;
                if marker_exists(&source_marker)? || marker_exists(&target_marker)? {
                    drop(context_guard);
                    continue;
                }
                let source_path = store.agent_path(&self.session_id, source_agent);
                let target_path = store.agent_path(&self.session_id, target_agent);
                let source_agent = source_agent.clone();
                let target_agent = target_agent.clone();
                let fsync = store.runtime.hot().fsync_on_append;
                #[cfg(test)]
                let pause = store.test_pause();
                return run_blocking(operation, move || {
                    let _context_guard = context_guard;
                    #[cfg(test)]
                    let replaced = replace_folded_history_sync(
                        &source_path,
                        &target_path,
                        &source_agent,
                        &target_agent,
                        fsync,
                        history,
                        &pause,
                    );
                    #[cfg(not(test))]
                    let replaced = replace_folded_history_sync(
                        &source_path,
                        &target_path,
                        &source_agent,
                        &target_agent,
                        fsync,
                        history,
                    );
                    replaced
                })
                .await;
            }
            let source_lock = store.context_locks.lock(&source_key);
            let target_lock = store.context_locks.lock(&target_key);
            let source_path = store.agent_path(&self.session_id, source_agent);
            let target_path = store.agent_path(&self.session_id, target_agent);
            let fsync = store.runtime.hot().fsync_on_append;
            #[cfg(test)]
            let pause = store.test_pause();

            if lock_order(&source_key) < lock_order(&target_key) {
                let source_guard = source_lock.lock_owned().await;
                let target_guard = target_lock.lock_owned().await;
                if marker_exists(&source_marker)? || marker_exists(&target_marker)? {
                    drop(source_guard);
                    drop(target_guard);
                    continue;
                }
                return run_blocking(operation, move || {
                    let _source_guard = source_guard;
                    let _target_guard = target_guard;
                    #[cfg(test)]
                    let replaced =
                        replace_history_sync(&source_path, &target_path, fsync, history, &pause);
                    #[cfg(not(test))]
                    let replaced = replace_history_sync(&source_path, &target_path, fsync, history);
                    replaced
                })
                .await;
            } else {
                let target_guard = target_lock.lock_owned().await;
                let source_guard = source_lock.lock_owned().await;
                if marker_exists(&source_marker)? || marker_exists(&target_marker)? {
                    drop(target_guard);
                    drop(source_guard);
                    continue;
                }
                return run_blocking(operation, move || {
                    let _target_guard = target_guard;
                    let _source_guard = source_guard;
                    #[cfg(test)]
                    let replaced =
                        replace_history_sync(&source_path, &target_path, fsync, history, &pause);
                    #[cfg(not(test))]
                    let replaced = replace_history_sync(&source_path, &target_path, fsync, history);
                    replaced
                })
                .await;
            }
        }
    }

    /// Resolves any interrupted named child admission markers among `marker_paths` under the
    /// lease's registry serialization boundary before affected state is exposed.
    async fn resolve_pending_named_admission_markers(
        &self,
        marker_paths: &[PathBuf],
    ) -> CoreResult<()> {
        let mut existing = Vec::new();
        for path in marker_paths {
            if marker_exists(path)? && !existing.iter().any(|seen| seen == path) {
                existing.push(path.clone());
            }
        }
        if existing.is_empty() {
            return Ok(());
        }
        let operation = self.begin_operation().await?;
        let journal_guard = Arc::clone(&self.journal_lock).lock_owned().await;
        let session_dir = self.store.layout.session_dir(&self.session_id);
        let fsync = self.store.runtime.hot().fsync_on_append;
        run_blocking(operation, move || {
            let _journal_guard = journal_guard;
            for marker_path in existing {
                if marker_exists(&marker_path)? {
                    #[cfg(test)]
                    let rolled_back =
                        rollback_named_admission_sync(&session_dir, &marker_path, fsync, None);
                    #[cfg(not(test))]
                    let rolled_back =
                        rollback_named_admission_sync(&session_dir, &marker_path, fsync);
                    rolled_back?;
                }
            }
            Ok(())
        })
        .await
    }

    /// Reads and fingerprints the complete authoritative session state under this lease
    /// (`STR-API-06`). Read-only: no metadata, history, or lock file content is modified.
    // Spec: STR-API-06
    pub(crate) async fn capture_checkpoint(&self) -> CoreResult<CapturedJsonlSession> {
        let operation = self.begin_operation().await?;
        let journal_guard = Arc::clone(&self.journal_lock).lock_owned().await;
        let session_id = self.session_id.clone();
        let meta_path = self.store.meta_path(&session_id);
        let agents_dir = self.store.agents_dir(&session_id);
        let turn_metrics_path = self.store.turn_metrics_path(&session_id);
        let child_conversations_path = self.store.child_conversations_path(&session_id);
        run_blocking(operation, move || {
            let _journal_guard = journal_guard;
            capture_checkpoint_sync(
                &session_id,
                &meta_path,
                &agents_dir,
                &turn_metrics_path,
                &child_conversations_path,
            )
        })
        .await
    }
}

#[async_trait::async_trait]
impl SessionLease for JsonlSessionLease {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    async fn route_metadata(&self) -> CoreResult<SessionMeta> {
        let lock = Arc::clone(&self.route_metadata_lock).lock_owned().await;
        let operation = self.begin_operation().await?;
        let path = self.store.meta_path(&self.session_id);
        let session_id = self.session_id.clone();
        run_blocking(operation, move || {
            let _lock = lock;
            let bytes = std::fs::read(path)?;
            let meta: SessionMeta = serde_json::from_slice(&bytes)
                .map_err(|_| data_error("invalid session metadata"))?;
            if meta.session_id != session_id { return Err(unknown_session(&session_id)); }
            Ok(meta)
        }).await
    }

    async fn patch_route_preference(
        &self,
        expected: Option<rcode_protocol::RoutePreference>,
        replacement: rcode_protocol::RoutePreference,
    ) -> CoreResult<(SessionMeta, bool)> {
        let lock = Arc::clone(&self.route_metadata_lock).lock_owned().await;
        let operation = self.begin_operation().await?;
        let path = self.store.meta_path(&self.session_id);
        let session_id = self.session_id.clone();
        let fsync = self.store.runtime.hot().fsync_on_append;
        #[cfg(test)]
        let pause = self.store.test_pause();
        run_blocking(operation, move || {
            let _lock = lock;
            let bytes = std::fs::read(&path)?;
            let mut meta: SessionMeta = serde_json::from_slice(&bytes)
                .map_err(|_| data_error("invalid session metadata"))?;
            if meta.session_id != session_id { return Err(unknown_session(&session_id)); }
            let original = meta.clone();
            let matched = rcode_protocol::patch_route_preference(&mut meta, expected.as_ref(), &replacement)?;
            if matched {
                let encoded = serde_json::to_vec_pretty(&meta)
                    .map_err(|_| data_error("failed to encode session metadata"))?;
                if meta != original {
                    #[cfg(test)]
                    write_atomic_sync(&path, &encoded, fsync, &pause)?;
                    #[cfg(not(test))]
                    write_atomic_sync(&path, &encoded, fsync)?;
                }
            }
            Ok((meta, matched))
        }).await
    }

    async fn restore_route_preference(
        &self,
        expected: rcode_protocol::RoutePreference,
        replacement: Option<rcode_protocol::RoutePreference>,
    ) -> CoreResult<(SessionMeta, bool)> {
        let lock = Arc::clone(&self.route_metadata_lock).lock_owned().await;
        let operation = self.begin_operation().await?;
        let path = self.store.meta_path(&self.session_id);
        let session_id = self.session_id.clone();
        let fsync = self.store.runtime.hot().fsync_on_append;
        #[cfg(test)]
        let pause = self.store.test_pause();
        run_blocking(operation, move || {
            let _lock = lock;
            let bytes = std::fs::read(&path)?;
            let mut meta: SessionMeta = serde_json::from_slice(&bytes).map_err(|_| data_error("invalid session metadata"))?;
            if meta.session_id != session_id { return Err(unknown_session(&session_id)); }
            let original = meta.clone();
            let matched = rcode_protocol::restore_route_preference(&mut meta, &expected, replacement.as_ref())?;
            if matched && meta != original {
                let encoded = serde_json::to_vec_pretty(&meta).map_err(|_| data_error("failed to encode session metadata"))?;
                #[cfg(test)]
                write_atomic_sync(&path, &encoded, fsync, &pause)?;
                #[cfg(not(test))]
                write_atomic_sync(&path, &encoded, fsync)?;
            }
            Ok((meta, matched))
        }).await
    }

    async fn append_message(&self, agent_id: &AgentId, message: DialogMessage) -> CoreResult<()> {
        self.append_message_impl(agent_id, message).await.map(|_| ())
    }

    async fn append_message_with_receipt(
        &self,
        agent_id: &AgentId,
        message: DialogMessage,
    ) -> CoreResult<MessageAppendReceipt> {
        self.append_message_impl(agent_id, message).await
    }

    async fn load_messages(&self, agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
        id::validate_agent_id(agent_id)?;
        let store = Arc::clone(&self.store);
        let key = self.context_key(agent_id);
        let context_lock = store.context_locks.lock(&key);
        let marker_path = store.named_admission_marker_path(&self.session_id, agent_id);
        let path = store.agent_path(&self.session_id, agent_id);
        loop {
            let operation = self.begin_operation().await?;
            self.resolve_pending_named_admission_markers(std::slice::from_ref(&marker_path))
                .await?;
            let context_guard = Arc::clone(&context_lock).lock_owned().await;
            if marker_exists(&marker_path)? {
                drop(context_guard);
                continue;
            }
            return run_blocking(operation, move || {
                let _context_guard = context_guard;
                read_messages_sync(&path)
            })
            .await;
        }
    }

    async fn fork_messages(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
    ) -> CoreResult<()> {
        self.fork_history(source_agent, target_agent, ForkHistory::Exact).await
    }

    async fn fork_child_messages(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
        active_call_ids: Option<Arc<[String]>>,
    ) -> CoreResult<()> {
        self.fork_history(
            source_agent,
            target_agent,
            ForkHistory::Child(active_call_ids),
        )
        .await
    }
    async fn load_prompt_cache(&self, agent_id: &AgentId) -> CoreResult<Vec<SessionPromptCache>> {
        let operation = self.begin_operation().await?;
        id::validate_agent_id(agent_id)?;
        let cache_update_lock = Arc::clone(&self.cache_update_lock);
        let path = self.store.prompt_cache_path(&self.session_id);
        let agent_id = agent_id.clone();
        #[cfg(test)]
        let cache_lock_waiting =
            crate::locks::lock_or_recover(&self.cache_lock_waiting).as_ref().map(Arc::clone);
        let task = tokio::spawn(async move {
            #[cfg(test)]
            if let Some(waiting) = cache_lock_waiting {
                waiting.notify_one();
            }
            let cache_guard = cache_update_lock.lock_owned().await;
            run_blocking(operation, move || {
                let _cache_guard = cache_guard;
                let cache = read_prompt_cache_sync(&path)?;
                Ok(cache.records(&agent_id))
            })
            .await
        });
        task.await.map_err(|_| data_error("prompt cache operation task failed"))?
    }

    async fn store_prompt_cache(
        &self,
        agent_id: &AgentId,
        records: &[SessionPromptCache],
    ) -> CoreResult<bool> {
        let operation = self.begin_operation().await?;
        id::validate_agent_id(agent_id)?;
        validate_prompt_cache_records(records)?;
        let cache_update_lock = Arc::clone(&self.cache_update_lock);
        let path = self.store.prompt_cache_path(&self.session_id);
        let agent_id = agent_id.clone();
        let records = records.to_vec();
        let fsync = self.store.runtime.hot().fsync_on_append;
        #[cfg(test)]
        let pause = self.store.test_pause();
        #[cfg(test)]
        let cache_lock_waiting =
            crate::locks::lock_or_recover(&self.cache_lock_waiting).as_ref().map(Arc::clone);
        let task = tokio::spawn(async move {
            #[cfg(test)]
            if let Some(waiting) = cache_lock_waiting {
                waiting.notify_one();
            }
            let cache_guard = cache_update_lock.lock_owned().await;
            run_blocking(operation, move || {
                let _cache_guard = cache_guard;
                let mut cache = read_prompt_cache_sync(&path)?;
                let changed = cache
                    .merge(&agent_id, &records)
                    .map_err(|_| data_error("prompt cache update was rejected"))?;
                if !changed {
                    return Ok(true);
                }
                #[cfg(test)]
                let written = write_prompt_cache_sync(&path, &cache, fsync, &pause);
                #[cfg(not(test))]
                let written = write_prompt_cache_sync(&path, &cache, fsync);
                written?;
                Ok(true)
            })
            .await
        });
        task.await.map_err(|_| data_error("prompt cache operation task failed"))?
    }

    async fn record_turn_metrics(&self, record: &TurnMetricsRecord) -> CoreResult<bool> {
        let operation = self.begin_operation().await?;
        id::validate_agent_id(&record.agent_id)?;
        if record.validate_intervals().is_err() {
            return Err(data_error("turn metrics intervals are invalid"));
        }
        let journal_guard = Arc::clone(&self.journal_lock).lock_owned().await;
        let path = self.store.turn_metrics_path(&self.session_id);
        let encoded = serde_json::to_vec(record)
            .map_err(|error| data_error(format!("failed to encode turn metrics: {error}")))?;
        let record_id = record.record_id.clone();
        let fsync = self.store.runtime.hot().fsync_on_append;
        run_blocking(operation, move || {
            let _journal_guard = journal_guard;
            #[cfg(test)]
            let result = append_turn_metrics_sync(&path, &encoded, &record_id, fsync, None);
            #[cfg(not(test))]
            let result = append_turn_metrics_sync(&path, &encoded, &record_id, fsync);
            result
        })
        .await
    }

    async fn summarize_turn_metrics(&self) -> CoreResult<Option<TurnMetricsSummary>> {
        let operation = self.begin_operation().await?;
        let journal_guard = Arc::clone(&self.journal_lock).lock_owned().await;
        let path = self.store.turn_metrics_path(&self.session_id);
        run_blocking(operation, move || {
            let _journal_guard = journal_guard;
            let mut summary = TurnMetricsSummary {
                subagent_totals: Some(TurnMetricsTotals::default()),
                ..TurnMetricsSummary::default()
            };
            scan_turn_metrics_sync(&path, false, |record| {
                summary.push(&record);
                Ok(())
            })?;
            Ok(Some(summary))
        })
        .await
    }

    // Spec: STR-API-05
    async fn load_turn_metrics_page(
        &self,
        after_record_id: Option<&str>,
        limit: usize,
    ) -> CoreResult<Option<TurnMetricsPage>> {
        let operation = self.begin_operation().await?;
        if !(1..=TURN_METRICS_PAGE_MAX_LIMIT).contains(&limit) {
            return Err(data_error("turn metrics page limit is outside the supported range"));
        }
        let journal_guard = Arc::clone(&self.journal_lock).lock_owned().await;
        let path = self.store.turn_metrics_path(&self.session_id);
        let after_record_id = after_record_id.map(str::to_owned);
        run_blocking(operation, move || {
            let _journal_guard = journal_guard;

            let mut page_records = Vec::with_capacity(limit);
            let mut cursor_found = after_record_id.is_none();
            let mut has_more = false;
            scan_turn_metrics_sync(&path, false, |record| {
                if !cursor_found {
                    if after_record_id.as_deref() == Some(record.record_id.as_str()) {
                        cursor_found = true;
                    }
                    return Ok(());
                }
                if page_records.len() < limit {
                    page_records.push(TurnMetricsView::from(record));
                } else {
                    has_more = true;
                }
                Ok(())
            })?;
            if !cursor_found {
                return Err(data_error("turn metrics cursor was not found"));
            }
            let next_cursor = if has_more {
                Some(
                    page_records
                        .last()
                        .expect("a later journal row requires a nonempty page")
                        .record
                        .record_id
                        .clone(),
                )
            } else {
                None
            };
            Ok(Some(TurnMetricsPage { records: page_records, next_cursor }))
        })
        .await
    }

    // Spec: STR-API-05
    async fn load_turn_metrics_by_record_ids(
        &self,
        record_ids: &[String],
    ) -> CoreResult<Option<Vec<TurnMetricsView>>> {
        let operation = self.begin_operation().await?;
        if record_ids.len() > 2_000 {
            return Err(data_error(
                "turn metrics record ID batch exceeds the supported limit",
            ));
        }
        let journal_guard = Arc::clone(&self.journal_lock).lock_owned().await;
        let path = self.store.turn_metrics_path(&self.session_id);
        let requested = record_ids.iter().cloned().collect::<HashSet<_>>();
        run_blocking(operation, move || {
            let _journal_guard = journal_guard;

            let mut views = Vec::with_capacity(requested.len());
            scan_turn_metrics_sync(&path, false, |record| {
                if requested.contains(record.record_id.as_str()) {
                    views.push(TurnMetricsView::from(record));
                }
                Ok(())
            })?;
            Ok(Some(views))
        })
        .await
    }


    // Spec: PROTO-API-06, STR-API-05
    async fn register_child_conversation(
        &self,
        conversation: &ChildConversation,
    ) -> CoreResult<bool> {
        let operation = self.begin_operation().await?;
        id::validate_agent_id(&conversation.child_agent_id)?;
        id::validate_agent_id(&conversation.parent_agent_id)?;
        let journal_guard = Arc::clone(&self.journal_lock).lock_owned().await;
        let path = self.store.child_conversations_path(&self.session_id);
        let session_dir = self.store.layout.session_dir(&self.session_id);
        let encoded = serde_json::to_vec(conversation)
            .map_err(|error| data_error(format!("failed to encode child conversation: {error}")))?;
        let conversation = conversation.clone();
        let fsync = self.store.runtime.hot().fsync_on_append;
        run_blocking(operation, move || {
            let _journal_guard = journal_guard;
            resolve_pending_named_admissions_sync(&session_dir, fsync)?;
            #[cfg(test)]
            let appended =
                append_child_conversation_sync(&path, &encoded, &conversation, fsync, None);
            #[cfg(not(test))]
            let appended = append_child_conversation_sync(&path, &encoded, &conversation, fsync);
            appended
        })
        .await
    }

    // Spec: PROTO-API-06, STR-API-05
    async fn register_named_child_conversation(
        &self,
        child: &ChildConversation,
        fork: Option<(&AgentId, Option<Arc<[String]>>)>,
    ) -> CoreResult<bool> {
        let operation = self.begin_operation().await?;
        id::validate_agent_id(&child.child_agent_id)?;
        id::validate_agent_id(&child.parent_agent_id)?;
        if let Some((source_agent, _)) = fork {
            id::validate_agent_id(source_agent)?;
        }
        let store = Arc::clone(&self.store);
        let session_id = self.session_id.clone();
        let session_dir = store.layout.session_dir(&session_id);
        let agents_dir = store.agents_dir(&session_id);
        let children_path = store.child_conversations_path(&session_id);
        let encoded = serde_json::to_vec(child)
            .map_err(|error| data_error(format!("failed to encode child conversation: {error}")))?;
        let conversation = child.clone();
        let fsync = store.runtime.hot().fsync_on_append;
        let journal_guard = Arc::clone(&self.journal_lock).lock_owned().await;
        #[cfg(test)]
        let pause = store.test_pause();

        let fork_owned = fork.map(|(source_agent, active_call_ids)| {
            (source_agent.clone(), active_call_ids.clone())
        });
        match fork_owned {
            None => {
                run_blocking(operation, move || {
                    let _journal_guard = journal_guard;
                    #[cfg(test)]
                    let result = register_named_child_sync(
                        &session_dir,
                        &agents_dir,
                        &children_path,
                        &conversation,
                        &encoded,
                        None,
                        fsync,
                        &pause,
                    );
                    #[cfg(not(test))]
                    let result = register_named_child_sync(
                        &session_dir,
                        &agents_dir,
                        &children_path,
                        &conversation,
                        &encoded,
                        None,
                        fsync,
                    );
                    result
                })
                .await
            }
            Some((source_agent, active_call_ids)) => {
                let source_key = context_lock_key(&session_id, &source_agent);
                let target_key = context_lock_key(&session_id, &conversation.child_agent_id);
                if source_key == target_key {
                    let context_lock = store.context_locks.lock(&source_key);
                    let context_guard = context_lock.lock_owned().await;
                    return run_blocking(operation, move || {
                        let _journal_guard = journal_guard;
                        let _context_guard = context_guard;
                        #[cfg(test)]
                        let result = register_named_child_sync(
                            &session_dir,
                            &agents_dir,
                            &children_path,
                            &conversation,
                            &encoded,
                            Some((&source_agent, active_call_ids.as_deref())),
                            fsync,
                            &pause,
                        );
                        #[cfg(not(test))]
                        let result = register_named_child_sync(
                            &session_dir,
                            &agents_dir,
                            &children_path,
                            &conversation,
                            &encoded,
                            Some((&source_agent, active_call_ids.as_deref())),
                            fsync,
                        );
                        result
                    })
                    .await;
                }
                let source_lock = store.context_locks.lock(&source_key);
                let target_lock = store.context_locks.lock(&target_key);
                if lock_order(&source_key) < lock_order(&target_key) {
                    let source_guard = source_lock.lock_owned().await;
                    let target_guard = target_lock.lock_owned().await;
                    return run_blocking(operation, move || {
                        let _journal_guard = journal_guard;
                        let _source_guard = source_guard;
                        let _target_guard = target_guard;
                        #[cfg(test)]
                        let result = register_named_child_sync(
                            &session_dir,
                            &agents_dir,
                            &children_path,
                            &conversation,
                            &encoded,
                            Some((&source_agent, active_call_ids.as_deref())),
                            fsync,
                            &pause,
                        );
                        #[cfg(not(test))]
                        let result = register_named_child_sync(
                            &session_dir,
                            &agents_dir,
                            &children_path,
                            &conversation,
                            &encoded,
                            Some((&source_agent, active_call_ids.as_deref())),
                            fsync,
                        );
                        result
                    })
                    .await;
                } else {
                    let target_guard = target_lock.lock_owned().await;
                    let source_guard = source_lock.lock_owned().await;
                    return run_blocking(operation, move || {
                        let _journal_guard = journal_guard;
                        let _target_guard = target_guard;
                        let _source_guard = source_guard;
                        #[cfg(test)]
                        let result = register_named_child_sync(
                            &session_dir,
                            &agents_dir,
                            &children_path,
                            &conversation,
                            &encoded,
                            Some((&source_agent, active_call_ids.as_deref())),
                            fsync,
                            &pause,
                        );
                        #[cfg(not(test))]
                        let result = register_named_child_sync(
                            &session_dir,
                            &agents_dir,
                            &children_path,
                            &conversation,
                            &encoded,
                            Some((&source_agent, active_call_ids.as_deref())),
                            fsync,
                        );
                        result
                    })
                    .await;
                }
            }
        }
    }

    // Spec: PROTO-API-06, STR-API-05
    async fn record_child_resume(
        &self,
        child_agent_id: &AgentId,
        resumed_at: u64,
    ) -> CoreResult<bool> {
        let operation = self.begin_operation().await?;
        id::validate_agent_id(child_agent_id)?;
        let journal_guard = Arc::clone(&self.journal_lock).lock_owned().await;
        let path = self.store.child_conversations_path(&self.session_id);
        let session_dir = self.store.layout.session_dir(&self.session_id);
        let child_agent_id = child_agent_id.clone();
        let encoded = serde_json::to_vec(&ChildConversationJournalRecord::Resume {
            child_agent_id: child_agent_id.clone(),
            resumed_at,
        })
        .map_err(|error| data_error(format!("failed to encode child resume update: {error}")))?;
        let fsync = self.store.runtime.hot().fsync_on_append;
        run_blocking(operation, move || {
            let _journal_guard = journal_guard;
            resolve_pending_named_admissions_sync(&session_dir, fsync)?;
            #[cfg(test)]
            let appended = append_child_resume_sync(
                &path,
                &encoded,
                &child_agent_id,
                fsync,
                None,
            );
            #[cfg(not(test))]
            let appended =
                append_child_resume_sync(&path, &encoded, &child_agent_id, fsync);
            appended
        })
        .await
    }

    async fn load_child_conversation(
        &self,
        child_agent_id: &AgentId,
    ) -> CoreResult<Option<ChildConversation>> {
        let operation = self.begin_operation().await?;
        id::validate_agent_id(child_agent_id)?;
        let journal_guard = Arc::clone(&self.journal_lock).lock_owned().await;
        let path = self.store.child_conversations_path(&self.session_id);
        let session_dir = self.store.layout.session_dir(&self.session_id);
        let fsync = self.store.runtime.hot().fsync_on_append;
        let child_agent_id = child_agent_id.clone();
        run_blocking(operation, move || {
            let _journal_guard = journal_guard;
            resolve_pending_named_admissions_sync(&session_dir, fsync)?;
            let mut found = None;
            scan_child_conversations_sync(&path, false, |conversation| {
                if conversation.child_agent_id == child_agent_id {
                    found = Some(conversation);
                }
                Ok(())
            })?;
            Ok(found)
        })
        .await
    }

    // Spec: STR-API-05
    async fn list_child_conversations(&self) -> CoreResult<Option<Vec<ChildConversation>>> {
        let operation = self.begin_operation().await?;
        let journal_guard = Arc::clone(&self.journal_lock).lock_owned().await;
        let path = self.store.child_conversations_path(&self.session_id);
        let session_dir = self.store.layout.session_dir(&self.session_id);
        let fsync = self.store.runtime.hot().fsync_on_append;
        run_blocking(operation, move || {
            let _journal_guard = journal_guard;
            resolve_pending_named_admissions_sync(&session_dir, fsync)?;

            let mut conversations = Vec::new();
            scan_child_conversations_sync(&path, false, |conversation| {
                conversations.push(conversation);
                Ok(())
            })?;
            conversations.sort_by(|left, right| {
                left.child_agent_id.0.cmp(&right.child_agent_id.0)
            });
            Ok(Some(conversations))
        })
        .await
    }


    // Spec: PROTO-API-06, STR-API-03
    async fn load_agent_recovery(
        &self,
        agent_id: &AgentId,
    ) -> CoreResult<Option<AgentRecovery>> {
        id::validate_agent_id(agent_id)?;
        let store = Arc::clone(&self.store);
        let key = self.context_key(agent_id);
        let context_lock = store.context_locks.lock(&key);
        let marker_path = store.named_admission_marker_path(&self.session_id, agent_id);
        let path = store.recovery_path(&self.session_id, agent_id);
        let history_path = store.agent_path(&self.session_id, agent_id);
        let session_id = self.session_id.clone();
        let agent_id = agent_id.clone();
        let configured_strong_sync = store.runtime.hot().fsync_on_append;
        let replacement_durable = store.recovery_replacement_is_durable();
        loop {
            let operation = self.begin_operation().await?;
            self.resolve_pending_named_admission_markers(std::slice::from_ref(&marker_path))
                .await?;
            let context_guard = Arc::clone(&context_lock).lock_owned().await;
            if marker_exists(&marker_path)? {
                drop(context_guard);
                continue;
            }
            let recovery_store = Arc::clone(&store);
            let session_id = session_id.clone();
            let agent_id = agent_id.clone();
            return run_blocking(operation, move || {
                let _context_guard = context_guard;
                ensure_no_history_pending(&history_path)?;
                let encoded = match std::fs::read(&path) {
                    Ok(encoded) => encoded,
                    Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
                    Err(error) => return Err(error.into()),
                };
                let (record, durability) = decode_stored_agent_recovery(&encoded)?;
                validate_recovery_record(&session_id, &agent_id, &record)?;
                let durable_write = durability == RecoveryDurability::Verified
                    && configured_strong_sync
                    && replacement_durable;
                if !durable_write
                    && !recovery_store.recovery_write_matches(&session_id, &agent_id, &encoded)
                {
                    return Ok(Some(crate::common::invalidate_restored_recovery(record)));
                }
                Ok(Some(record))
            })
            .await;
        }
    }

    // Spec: PROTO-API-06, STR-API-03
    async fn store_agent_recovery(
        &self,
        agent_id: &AgentId,
        recovery: &AgentRecovery,
    ) -> CoreResult<bool> {
        id::validate_agent_id(agent_id)?;
        validate_recovery_record(&self.session_id, agent_id, recovery)?;
        // Durability is explicit typed store-local metadata. Weak-configured or legacy records
        // never gain crash-retry freshness after a later config switch, while same-process
        // writes still use the live-instance byte digest below (`STR-API-03`).
        let durability = if self.store.runtime.hot().fsync_on_append {
            RecoveryDurability::Verified
        } else {
            RecoveryDurability::Unverified
        };
        let encoded = encode_stored_agent_recovery(recovery, durability)?;
        let store = Arc::clone(&self.store);
        let key = self.context_key(agent_id);
        let context_lock = store.context_locks.lock(&key);
        let marker_path = store.named_admission_marker_path(&self.session_id, agent_id);
        let path = store.recovery_path(&self.session_id, agent_id);
        let history_path = store.agent_path(&self.session_id, agent_id);
        let agents_dir = store.agents_dir(&self.session_id);
        let session_id = self.session_id.clone();
        let agent_id = agent_id.clone();
        loop {
            let operation = self.begin_operation().await?;
            self.resolve_pending_named_admission_markers(std::slice::from_ref(&marker_path))
                .await?;
            let context_guard = Arc::clone(&context_lock).lock_owned().await;
            if marker_exists(&marker_path)? {
                drop(context_guard);
                continue;
            }
            #[cfg(test)]
            let pause = store.test_pause();
            let recovery_store = Arc::clone(&store);
            let encoded = encoded.clone();
            let session_id = session_id.clone();
            let agent_id = agent_id.clone();
            return run_blocking(operation, move || {
                let _context_guard = context_guard;
                ensure_no_history_pending(&history_path)?;
                std::fs::create_dir_all(&agents_dir)?;
                // No-replay barriers and the history they bind are synchronized independently of
                // hot configuration. The history is durable before the barrier becomes visible.
                #[cfg(test)]
                sync_recovery_required_history_sync(&history_path, &pause)?;
                #[cfg(not(test))]
                sync_recovery_required_history_sync(&history_path)?;
                #[cfg(test)]
                write_recovery_atomic_sync(&path, &encoded, &pause)?;
                #[cfg(not(test))]
                write_recovery_atomic_sync(&path, &encoded)?;
                recovery_store.remember_recovery_write(&session_id, &agent_id, &encoded);
                Ok(true)
            })
            .await;
        }
    }

    async fn release(&self) -> CoreResult<()> {
        // Mark the lease closed while holding the state write lock, then wait for the
        // in-flight transactions without keeping that lock. A racing operation therefore
        // observes `released` immediately instead of stalling behind the wait, and a
        // cancelled release leaves the resumable hold in the state for a later idempotent
        // release (`STR-ACC-09`).
        let in_flight = {
            let mut state = self.state.write().await;
            state.released = true;
            state.hold.as_ref().map(|hold| Arc::clone(&hold.in_flight))
        };
        let Some(in_flight) = in_flight else {
            return Ok(());
        };
        in_flight.wait_idle().await;

        // Every admitted operation drops its lease-hold reference before its counter
        // contribution, so zero means the state now owns the sole reference. Take it under
        // the write lock, unlock it, and synchronously drop it (closing the file and
        // releasing the session gate) before releasing that lock or returning
        // (`STR-ACC-09`).
        let mut state = self.state.write().await;
        let Some(hold) = state.hold.take() else {
            return Ok(());
        };
        debug_assert_eq!(
            Arc::strong_count(&hold),
            1,
            "release must own the sole lease hold after wait_idle"
        );
        let unlocked = hold.unlock();
        drop(hold);
        drop(state);
        unlocked
    }
}



fn validate_prompt_cache_records(records: &[SessionPromptCache]) -> CoreResult<()> {
    if records.is_empty() {
        return Ok(());
    }
    if records.len() == 1 {
        return prompt_cache_record_is_valid(&records[0])
            .then_some(())
            .ok_or_else(|| data_error("invalid prompt cache records"));
    }
    let mut bindings = HashSet::with_capacity(records.len());
    for record in records {
        if !prompt_cache_record_is_valid(record)
            || !bindings.insert((record.binding.version, record.binding.digest.as_str()))
        {
            return Err(data_error("invalid prompt cache records"));
        }
    }
    Ok(())
}

fn prompt_cache_record_is_valid(record: &SessionPromptCache) -> bool {
    record.version == 1
        && record.binding.version == 1
        && is_cache_digest(&record.binding.digest)
        && match &record.strategy {
            PromptCacheStrategy::OpenaiResponses { affinity } => is_cache_digest(affinity),
            PromptCacheStrategy::AnthropicMessagesAuto | PromptCacheStrategy::Implicit => true,
        }
}

fn is_cache_digest(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}


fn session_meta_matches_id(meta: &SessionMeta, session_id: &SessionId) -> bool {
    &meta.session_id == session_id
}
fn read_session_meta_sync(
    session_id: &SessionId,
    session_root: &Path,
    meta_path: &Path,
) -> CoreResult<Option<SessionMeta>> {
    match std::fs::metadata(session_root) {
        Ok(metadata) if metadata.is_dir() => {}
        Ok(_) => return Err(data_error("session directory is not a directory")),
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    }

    let encoded = std::fs::read(meta_path)?;
    let meta = serde_json::from_slice::<SessionMeta>(&encoded).map_err(|error| {
        data_error(format!("failed to decode {}: {error}", meta_path.display()))
    })?;
    if !session_meta_matches_id(&meta, session_id) {
        return Err(unknown_session(session_id));
    }
    Ok(Some(meta))
}


fn read_prompt_cache_sync(path: &Path) -> CoreResult<SessionPromptCacheState> {
    let metadata = match std::fs::symlink_metadata(path) {
        Ok(metadata) if metadata.file_type().is_file() => metadata,
        Ok(_) => return Err(data_error("prompt cache sidecar is not a regular file")),
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return Ok(SessionPromptCacheState::default())
        }
        Err(_) => return Err(data_error("failed to inspect prompt cache sidecar")),
    };
    if metadata.len() > MAX_PROMPT_CACHE_BYTES as u64 {
        return Err(data_error("prompt cache sidecar exceeds its size limit"));
    }
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return Ok(SessionPromptCacheState::default())
        }
        Err(_) => return Err(data_error("failed to read prompt cache sidecar")),
    };
    let size = file
        .metadata()
        .map_err(|_| data_error("failed to inspect prompt cache sidecar"))?
        .len();
    if size > MAX_PROMPT_CACHE_BYTES as u64 {
        return Err(data_error("prompt cache sidecar exceeds its size limit"));
    }
    let mut encoded =
        Vec::with_capacity(usize::try_from(size).unwrap_or(MAX_PROMPT_CACHE_BYTES));
    let mut reader = file.take(MAX_PROMPT_CACHE_BYTES as u64 + 1);
    reader
        .read_to_end(&mut encoded)
        .map_err(|_| data_error("failed to read prompt cache sidecar"))?;
    if encoded.len() > MAX_PROMPT_CACHE_BYTES {
        return Err(data_error("prompt cache sidecar exceeds its size limit"));
    }
    let cache = serde_json::from_slice::<SessionPromptCacheState>(&encoded)
        .map_err(|_| data_error("prompt cache sidecar is invalid"))?;
    if !cache.is_supported() {
        return Err(data_error("prompt cache sidecar is unsupported"));
    }
    if cache.agent_ids().any(|agent_id| id::validate_agent_id(agent_id).is_err()) {
        return Err(data_error("prompt cache sidecar contains an invalid agent id"));
    }
    Ok(cache)
}

fn write_prompt_cache_sync(
    path: &Path,
    cache: &SessionPromptCacheState,
    fsync: bool,
    #[cfg(test)] pause: &TestPause,
) -> CoreResult<()> {
    let encoded = serde_json::to_vec(cache)
        .map_err(|_| data_error("failed to encode prompt cache sidecar"))?;
    if encoded.len() > MAX_PROMPT_CACHE_BYTES {
        return Err(data_error("prompt cache sidecar exceeds its size limit"));
    }
    #[cfg(test)]
    write_prompt_cache_atomic_sync(path, &encoded, fsync, pause)?;
    #[cfg(not(test))]
    write_prompt_cache_atomic_sync(path, &encoded, fsync)?;
    if fsync {
        #[cfg(test)]
        let sync_failed = pause.fail_parent_directory_sync()
            || sync_append_transaction_parent_directory_sync(path).is_err();
        #[cfg(not(test))]
        let sync_failed = sync_append_transaction_parent_directory_sync(path).is_err();
        if sync_failed {
            tracing::warn!(
                "prompt cache sidecar committed; parent-directory sync failed, durability is uncertain"
            );
        }
    }
    Ok(())
}

fn write_prompt_cache_atomic_sync(
    path: &Path,
    encoded: &[u8],
    fsync: bool,
    #[cfg(test)] pause: &TestPause,
) -> CoreResult<()> {
    let temporary = temporary_path(path);
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary)
        .map_err(|_| data_error("failed to create prompt cache temporary file"))?;
    let written = (|| -> std::io::Result<()> {
        file.write_all(encoded)?;
        file.flush()?;
        if fsync {
            file.sync_all()?;
        }
        Ok(())
    })();
    drop(file);
    if written.is_err() {
        let _ = std::fs::remove_file(&temporary);
        return Err(data_error("failed to write prompt cache temporary file"));
    }
    #[cfg(test)]
    pause.point();
    if std::fs::rename(&temporary, path).is_err() {
        let _ = std::fs::remove_file(&temporary);
        return Err(data_error("failed to install prompt cache sidecar"));
    }
    Ok(())
}


/// Explicit durability evidence stored beside a JSONL recovery record. Legacy sidecars and
/// typed sidecars that omit the field fail closed as `Unverified` (`STR-API-03`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize, Default)]
#[serde(rename_all = "snake_case")]
enum RecoveryDurability {
    #[default]
    Unverified,
    Verified,
}

/// Store-local JSONL recovery sidecar envelope. The checkpoint payload and protocol contract
/// continue to carry the inner `AgentRecovery` (`STR-API-03`, `STR-API-06`).
#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredAgentRecovery {
    #[serde(default)]
    durability: RecoveryDurability,
    recovery: AgentRecovery,
}

#[derive(serde::Serialize)]
struct StoredAgentRecoveryRef<'a> {
    durability: RecoveryDurability,
    recovery: &'a AgentRecovery,
}

fn encode_stored_agent_recovery(
    recovery: &AgentRecovery,
    durability: RecoveryDurability,
) -> CoreResult<Vec<u8>> {
    serde_json::to_vec(&StoredAgentRecoveryRef { durability, recovery })
        .map_err(|_| data_error("failed to encode agent recovery record"))
}

fn decode_stored_agent_recovery(
    encoded: &[u8],
) -> CoreResult<(AgentRecovery, RecoveryDurability)> {
    if let Ok(stored) = serde_json::from_slice::<StoredAgentRecovery>(encoded) {
        return Ok((stored.recovery, stored.durability));
    }
    let recovery = serde_json::from_slice::<AgentRecovery>(encoded)
        .map_err(|_| data_error("agent recovery record is malformed"))?;
    Ok((recovery, RecoveryDurability::Unverified))
}

/// Decodes the protocol-visible recovery record from either the current typed sidecar envelope
/// or a legacy raw `AgentRecovery` (`STR-API-03`, `STR-API-06`).
pub(crate) fn decode_agent_recovery_record(encoded: &[u8]) -> CoreResult<AgentRecovery> {
    decode_stored_agent_recovery(encoded).map(|(recovery, _)| recovery)
}

/// Synchronizes the committed history bound by a recovery barrier before that barrier is
/// staged, independently of hot `fsync_on_append`. File content is synced everywhere; the
/// containing directory is synced on Unix so a first-created or atomically replaced history
/// or removed append marker cannot roll back behind the barrier (`STR-API-03`).
fn sync_recovery_required_history_sync(
    path: &Path,
    #[cfg(test)] pause: &TestPause,
) -> CoreResult<()> {
    match std::fs::OpenOptions::new().read(true).write(true).open(path) {
        Ok(file) => {
            file.sync_all()
                .map_err(|_| data_error("agent recovery required history sync failed"))?;
            drop(file);
        }
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error.into()),
    }
    #[cfg(test)]
    if pause.fail_parent_directory_sync() {
        return Err(data_error(
            "agent recovery required history directory sync failed",
        ));
    }
    sync_append_transaction_parent_directory_sync(path).map_err(|_| {
        data_error("agent recovery required history directory sync failed")
    })?;
    Ok(())
}

/// Atomically replaces one agent recovery record through a unique same-directory staging file
/// (`STR-API-03`). The staged content is always synchronized before rename and the containing
/// directory is synchronized after rename on Unix, independently of hot durability settings;
/// every failure is surfaced rather than hidden.
fn write_recovery_atomic_sync(
    path: &Path,
    encoded: &[u8],
    #[cfg(test)] pause: &TestPause,
) -> CoreResult<()> {
    let temporary = temporary_path(path);
    let staged = (|| -> std::io::Result<()> {
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(encoded)?;
        file.flush()?;
        file.sync_all()?;
        drop(file);
        std::fs::rename(&temporary, path)?;
        Ok(())
    })();
    if staged.is_err() {
        let _ = std::fs::remove_file(&temporary);
        return Err(data_error("failed to store agent recovery record"));
    }
    #[cfg(test)]
    if pause.fail_parent_directory_sync() {
        return Err(data_error("agent recovery record directory sync failed"));
    }
    sync_append_transaction_parent_directory_sync(path)
        .map_err(|_| data_error("agent recovery record directory sync failed"))?;
    Ok(())
}

fn serialize_messages(messages: &[DialogMessage]) -> CoreResult<Vec<u8>> {
    let mut encoded = Vec::with_capacity(messages.len().saturating_mul(64));
    for message in messages {
        serde_json::to_writer(&mut encoded, message)
            .map_err(|error| data_error(format!("failed to encode dialog message: {error}")))?;
        encoded.push(b'\n');
    }
    Ok(encoded)
}

/// Decodes JSONL records. JSON Lines permits the final record to omit its terminating newline,
/// so a parseable trailing record is accepted as-is; an invalid or incomplete trailing record
/// is an error. The caller never repairs, truncates, or rewrites the file (`STR-API-02`).
fn decode_messages(encoded: &[u8], path: &Path) -> CoreResult<Vec<DialogMessage>> {
    if encoded.is_empty() {
        return Ok(Vec::new());
    }
    let mut messages = Vec::new();
    let mut start = 0;
    while start < encoded.len() {
        match encoded[start..].iter().position(|byte| *byte == b'\n') {
            Some(relative_end) => {
                let end = start + relative_end;
                let record = &encoded[start..end];
                if record.is_empty() {
                    return Err(data_error(format!(
                        "corrupt JSONL record in {}: empty record",
                        path.display()
                    )));
                }
                messages.push(decode_record(record, path)?);
                start = end + 1;
            }
            None => {
                messages.push(decode_trailing_record(&encoded[start..], path)?);
                break;
            }
        }
    }
    Ok(messages)
}

fn decode_record(record: &[u8], path: &Path) -> CoreResult<DialogMessage> {
    serde_json::from_slice(record).map_err(|error| {
        data_error(format!("corrupt JSONL record in {}: {error}", path.display()))
    })
}

fn decode_trailing_record(record: &[u8], path: &Path) -> CoreResult<DialogMessage> {
    serde_json::from_slice(record).map_err(|error| {
        data_error(format!(
            "incomplete or corrupt trailing JSONL record in {}: {error}",
            path.display()
        ))
    })
}


fn read_messages_sync(path: &Path) -> CoreResult<Vec<DialogMessage>> {
    ensure_no_history_pending(path)?;
    read_messages_contents_sync(path)
}

fn read_messages_contents_sync(path: &Path) -> CoreResult<Vec<DialogMessage>> {
    let encoded = match std::fs::read(path) {
        Ok(encoded) => encoded,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    decode_messages(&encoded, path)
}

/// Reads the exact durable session state under the held lease (`STR-API-06`).
///
/// The managed set is `meta.json`, every valid `agents/<agent_id>.jsonl` and
/// `agents/<agent_id>.recovery.json` entry, and `turns.jsonl` or `children.jsonl` when present.
/// Other entries under `agents/` are ignored. Every captured file is fingerprinted over the
/// exact bytes parsed here; corrupt histories, recovery records, journals, or registrations are
/// errors and are never repaired.
fn capture_checkpoint_sync(
    session_id: &SessionId,
    meta_path: &Path,
    agents_dir: &Path,
    turn_metrics_path: &Path,
    child_conversations_path: &Path,
) -> CoreResult<CapturedJsonlSession> {
    if let Some(session_dir) = child_conversations_path.parent() {
        ensure_no_named_admission_pending_sync(session_dir)?;
    }
    let meta_bytes = match std::fs::read(meta_path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return Err(unknown_session(session_id))
        }
        Err(error) => return Err(error.into()),
    };
    let meta = serde_json::from_slice::<SessionMeta>(&meta_bytes).map_err(|error| {
        data_error(format!("failed to decode {}: {error}", meta_path.display()))
    })?;
    if meta.session_id != *session_id {
        return Err(data_error(format!(
            "session metadata in {} does not match session '{}'",
            meta_path.display(),
            session_id.0
        )));
    }

    let mut agents = Vec::new();
    let mut recovery_records = Vec::new();
    let mut turn_metrics = Vec::new();
    let mut files = vec![checkpoint_file("meta.json".to_string(), &meta_bytes)];
    let mut file_bytes = vec![("meta.json".to_string(), meta_bytes)];
    match std::fs::read_dir(agents_dir) {
        Ok(entries) => {
            for entry in entries {
                let entry = entry?;
                let file_name = entry.file_name();
                let Some(file_name) = file_name.to_str() else {
                    continue;
                };
                if file_name.ends_with(".jsonl.pending") {
                    let agent_name = file_name
                        .strip_suffix(".jsonl.pending")
                        .expect("suffix checked above");
                    let agent_id = AgentId::new(agent_name);
                    id::validate_agent_id(&agent_id).map_err(|_| {
                        data_error(format!(
                            "invalid pending history marker in {}: {:?}",
                            agents_dir.display(),
                            file_name
                        ))
                    })?;
                    return Err(data_error(format!(
                        "agent history {}.jsonl: append transaction is pending",
                        agent_name
                    )));
                }
                if let Some(agent_name) = file_name.strip_suffix(".recovery.json") {
                    let agent_id = AgentId::new(agent_name);
                    id::validate_agent_id(&agent_id).map_err(|_| {
                        data_error(format!(
                            "invalid recovery file name in {}: {:?}",
                            agents_dir.display(),
                            file_name
                        ))
                    })?;
                    let path = entry.path();
                    let encoded = std::fs::read(&path).map_err(|error| {
                        data_error(format!("failed to read {}: {error}", path.display()))
                    })?;
                    let record = decode_agent_recovery_record(&encoded)?;
                    validate_recovery_record(session_id, &agent_id, &record)?;
                    let relative = format!("agents/{agent_name}.recovery.json");
                    files.push(checkpoint_file(relative.clone(), &encoded));
                    file_bytes.push((relative, encoded));
                    recovery_records.push((agent_id, record));
                    continue;
                }
                let Some(agent_name) = file_name.strip_suffix(".jsonl") else {
                    continue;
                };
                let agent_id = AgentId::new(agent_name);
                id::validate_agent_id(&agent_id).map_err(|_| {
                    data_error(format!(
                        "invalid agent file name in {}: {:?}",
                        agents_dir.display(),
                        file_name
                    ))
                })?;
                let path = entry.path();
                ensure_no_history_pending(&path)?;
                let encoded = std::fs::read(&path).map_err(|error| {
                    data_error(format!("failed to read {}: {error}", path.display()))
                })?;
                let messages = decode_messages(&encoded, &path)?;
                let relative = format!("agents/{agent_name}.jsonl");
                files.push(checkpoint_file(relative.clone(), &encoded));
                file_bytes.push((relative, encoded));
                agents.push(CapturedJsonlAgent { agent_id, messages });
            }
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    let journal = scan_turn_metrics_sync(turn_metrics_path, true, |record| {
        turn_metrics.push(record);
        Ok(())
    })?;
    if let Some(file) = journal.fingerprint {
        let encoded = std::fs::read(turn_metrics_path).map_err(|error| {
            data_error(format!("failed to read {}: {error}", turn_metrics_path.display()))
        })?;
        file_bytes.push((file.relative_path.clone(), encoded));
        files.push(file);
    }
    let mut child_conversations = Vec::new();
    if let Some(file) = scan_child_conversations_sync(
        child_conversations_path,
        true,
        |conversation| {
            child_conversations.push(conversation);
            Ok(())
        },
    )? {
        let encoded = std::fs::read(child_conversations_path).map_err(|error| {
            data_error(format!(
                "failed to read {}: {error}",
                child_conversations_path.display()
            ))
        })?;
        file_bytes.push((file.relative_path.clone(), encoded));
        files.push(file);
    }
    agents.sort_by(|left, right| left.agent_id.0.cmp(&right.agent_id.0));
    recovery_records.sort_by(|left, right| left.0 .0.cmp(&right.0 .0));
    child_conversations.sort_by(|left, right| {
        left.child_agent_id.0.cmp(&right.child_agent_id.0)
    });
    files.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
    file_bytes.sort_by(|left, right| left.0.cmp(&right.0));
    Ok(CapturedJsonlSession {
        meta,
        agents,
        turn_metrics,
        child_conversations,
        recovery_records,
        files,
        file_bytes,
    })
}

const CHILD_CONVERSATIONS_PENDING_FILE: &str = ".children.jsonl.pending";

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum ChildConversationJournalRecord {
    Resume {
        child_agent_id: AgentId,
        resumed_at: u64,
    },
}

fn scan_child_conversations_sync<F>(
    path: &Path,
    fingerprint: bool,
    observe: F,
) -> CoreResult<Option<CapturedJsonlFile>>
where
    F: FnMut(ChildConversation) -> CoreResult<()>,
{
    ensure_no_journal_pending(path, CHILD_CONVERSATIONS_PENDING_FILE, "children.jsonl")?;
    scan_child_conversations_contents_sync(path, fingerprint, observe)
}

fn scan_child_conversations_contents_sync<F>(
    path: &Path,
    fingerprint: bool,
    mut observe: F,
) -> CoreResult<Option<CapturedJsonlFile>>
where
    F: FnMut(ChildConversation) -> CoreResult<()>,
{
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(data_error("children.jsonl: cannot open registry")),
    };
    let mut reader = BufReader::new(file);
    let mut conversations = HashMap::<AgentId, ChildConversation>::new();
    let mut line = Vec::new();
    let mut byte_len = 0u64;
    let mut digest = fingerprint.then(Sha256::new);

    loop {
        line.clear();
        let read = reader
            .read_until(b'\n', &mut line)
            .map_err(|_| data_error("children.jsonl: cannot read registry"))?;
        if read == 0 {
            break;
        }
        byte_len += read as u64;
        if let Some(digest) = &mut digest {
            digest.update(&line);
        }
        if line.last() != Some(&b'\n') {
            return Err(data_error("children.jsonl: incomplete trailing record"));
        }
        line.pop();
        if line.is_empty() {
            return Err(data_error("children.jsonl: empty record"));
        }

        let record = serde_json::from_slice::<serde_json::Value>(&line)
            .map_err(|_| data_error("children.jsonl: invalid record"))?;
        if record.get("kind").is_some() {
            let ChildConversationJournalRecord::Resume { child_agent_id, resumed_at } =
                serde_json::from_value(record)
                    .map_err(|_| data_error("children.jsonl: invalid resume update"))?;
            id::validate_agent_id(&child_agent_id)
                .map_err(|_| data_error("children.jsonl: invalid child agent id"))?;
            let conversation = conversations.get_mut(&child_agent_id).ok_or_else(|| {
                data_error("children.jsonl: resume update references an unregistered child")
            })?;
            conversation.resumed_at = Some(resumed_at);
        } else {
            let conversation = serde_json::from_value::<ChildConversation>(record)
                .map_err(|_| data_error("children.jsonl: invalid record"))?;
            id::validate_agent_id(&conversation.child_agent_id)
                .map_err(|_| data_error("children.jsonl: invalid child agent id"))?;
            id::validate_agent_id(&conversation.parent_agent_id)
                .map_err(|_| data_error("children.jsonl: invalid parent agent id"))?;
            if conversations.contains_key(&conversation.child_agent_id) {
                return Err(data_error("children.jsonl: duplicate child agent id"));
            }
            conversations.insert(conversation.child_agent_id.clone(), conversation);
        }
    }

    for conversation in conversations.into_values() {
        observe(conversation)?;
    }

    Ok(digest.map(|digest| CapturedJsonlFile {
        relative_path: "children.jsonl".to_string(),
        byte_len,
        sha256: digest.finalize().into(),
    }))
}

fn child_conversation_registration_matches(
    existing: &ChildConversation,
    candidate: &ChildConversation,
) -> bool {
    child_registration_matches(existing, candidate)
}

fn append_child_conversation_sync(
    path: &Path,
    encoded: &[u8],
    conversation: &ChildConversation,
    fsync: bool,
    #[cfg(test)] failure: Option<TurnMetricsAppendFailure>,
) -> CoreResult<bool> {
    let mut existing = None;
    let original = scan_child_conversations_sync(path, true, |registered| {
        if registered.child_agent_id == conversation.child_agent_id {
            existing = Some(registered);
        }
        Ok(())
    })?;
    if let Some(existing) = existing {
        return if child_conversation_registration_matches(&existing, conversation) {
            Ok(true)
        } else {
            Err(data_error(format!(
                "conflicting child conversation registration for '{}'",
                conversation.child_agent_id.0
            )))
        };
    }
    let scan_contents = |path: &Path| {
        scan_child_conversations_contents_sync(path, true, |_| Ok(()))
    };
    #[cfg(test)]
    let appended = append_journal_record_sync(
        path,
        CHILD_CONVERSATIONS_PENDING_FILE,
        "children.jsonl",
        "registry",
        encoded,
        fsync,
        original,
        scan_contents,
        failure,
    );
    #[cfg(not(test))]
    let appended = append_journal_record_sync(
        path,
        CHILD_CONVERSATIONS_PENDING_FILE,
        "children.jsonl",
        "registry",
        encoded,
        fsync,
        original,
        scan_contents,
    );
    appended
}

fn append_child_resume_sync(
    path: &Path,
    encoded: &[u8],
    child_agent_id: &AgentId,
    fsync: bool,
    #[cfg(test)] failure: Option<TurnMetricsAppendFailure>,
) -> CoreResult<bool> {
    let mut registered = false;
    let original = scan_child_conversations_sync(path, true, |conversation| {
        if conversation.child_agent_id == *child_agent_id {
            registered = true;
        }
        Ok(())
    })?;
    if !registered {
        return Err(data_error(format!(
            "child conversation '{}' is not registered",
            child_agent_id.0
        )));
    }
    let scan_contents = |path: &Path| {
        scan_child_conversations_contents_sync(path, true, |_| Ok(()))
    };
    #[cfg(test)]
    let appended = append_journal_record_sync(
        path,
        CHILD_CONVERSATIONS_PENDING_FILE,
        "children.jsonl",
        "registry",
        encoded,
        fsync,
        original,
        scan_contents,
        failure,
    );
    #[cfg(not(test))]
    let appended = append_journal_record_sync(
        path,
        CHILD_CONVERSATIONS_PENDING_FILE,
        "children.jsonl",
        "registry",
        encoded,
        fsync,
        original,
        scan_contents,
    );
    appended
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct NamedAdmissionFileState {
    byte_len: u64,
    sha256: [u8; 32],
}

impl NamedAdmissionFileState {
    fn from_bytes(bytes: &[u8]) -> Self {
        let sha256: [u8; 32] = Sha256::digest(bytes).into();
        Self { byte_len: bytes.len() as u64, sha256 }
    }

    fn matches(&self, bytes: &[u8]) -> bool {
        let Ok(byte_len) = u64::try_from(bytes.len()) else {
            return false;
        };
        if byte_len != self.byte_len {
            return false;
        }
        let sha256: [u8; 32] = Sha256::digest(bytes).into();
        sha256 == self.sha256
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct NamedAdmissionPending {
    version: u32,
    child_agent_id: AgentId,
    original_target: Option<NamedAdmissionFileState>,
    original_children: Option<NamedAdmissionFileState>,
}

fn named_admission_marker_path(session_dir: &Path, agent_id: &AgentId) -> PathBuf {
    session_dir.join(format!(
        ".named-admission-{}.pending",
        agent_id.0.to_ascii_lowercase()
    ))
}

fn named_admission_backup_path_from_marker(marker_path: &Path) -> CoreResult<PathBuf> {
    let name = marker_path
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| data_error("named child admission: invalid pending marker path"))?;
    let stem = name
        .strip_suffix(".pending")
        .ok_or_else(|| data_error("named child admission: invalid pending marker path"))?;
    Ok(marker_path.with_file_name(format!("{stem}.backup")))
}

fn marker_exists(path: &Path) -> CoreResult<bool> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(_) => Err(data_error(
            "named child admission: cannot inspect pending marker",
        )),
    }
}

fn pending_named_admission_marker_paths(session_dir: &Path) -> CoreResult<Vec<PathBuf>> {
    let entries = match std::fs::read_dir(session_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    let mut markers = Vec::new();
    for entry in entries {
        let entry = entry?;
        let file_name = entry.file_name();
        let Some(file_name) = file_name.to_str() else {
            continue;
        };
        if file_name.starts_with(".named-admission-") && file_name.ends_with(".pending") {
            markers.push(entry.path());
        }
    }
    markers.sort();
    Ok(markers)
}

fn ensure_no_named_admission_pending_sync(session_dir: &Path) -> CoreResult<()> {
    if !pending_named_admission_marker_paths(session_dir)?.is_empty() {
        return Err(data_error("named child admission is pending"));
    }
    Ok(())
}

fn resolve_pending_named_admissions_sync(session_dir: &Path, fsync: bool) -> CoreResult<()> {
    for marker_path in pending_named_admission_marker_paths(session_dir)? {
        #[cfg(test)]
        let rolled_back = rollback_named_admission_sync(session_dir, &marker_path, fsync, None);
        #[cfg(not(test))]
        let rolled_back = rollback_named_admission_sync(session_dir, &marker_path, fsync);
        rolled_back?;
    }
    Ok(())
}

fn remove_file_if_exists(path: &Path) -> CoreResult<()> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn write_atomic_restore_sync(path: &Path, encoded: &[u8], fsync: bool) -> CoreResult<()> {
    #[cfg(test)]
    {
        write_atomic_sync(path, encoded, fsync, &TestPause { gate: None })
    }
    #[cfg(not(test))]
    {
        write_atomic_sync(path, encoded, fsync)
    }
}

fn restore_children_registry_sync(
    children_path: &Path,
    original: Option<&NamedAdmissionFileState>,
    fsync: bool,
) -> CoreResult<()> {
    let pending_path = journal_pending_path(children_path, CHILD_CONVERSATIONS_PENDING_FILE);
    let mut changed = false;
    match original {
        None => match std::fs::remove_file(children_path) {
            Ok(()) => changed = true,
            Err(error) if error.kind() == ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        },
        Some(original) => {
            let encoded = match std::fs::read(children_path) {
                Ok(encoded) => encoded,
                Err(error) if error.kind() == ErrorKind::NotFound => {
                    return Err(data_error(
                        "children.jsonl: cannot restore missing registry",
                    ))
                }
                Err(error) => return Err(error.into()),
            };
            if (encoded.len() as u64) < original.byte_len {
                return Err(data_error(
                    "children.jsonl: cannot restore truncated registry",
                ));
            }
            let len = usize::try_from(original.byte_len)
                .map_err(|_| data_error("children.jsonl: invalid registry length"))?;
            let digest: [u8; 32] = Sha256::digest(&encoded[..len]).into();
            if digest != original.sha256 {
                return Err(data_error(
                    "children.jsonl: cannot restore changed registry prefix",
                ));
            }
            if (encoded.len() as u64) > original.byte_len {
                let mut file =
                    std::fs::OpenOptions::new().write(true).open(children_path)?;
                file.set_len(original.byte_len)?;
                file.flush()?;
                if fsync {
                    file.sync_data()?;
                }
                changed = true;
            }
        }
    }
    match std::fs::remove_file(&pending_path) {
        Ok(()) => changed = true,
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    if fsync && changed {
        sync_append_transaction_parent_directory_sync(children_path)?;
    }
    Ok(())
}

fn restore_named_target_history_sync(
    target_path: &Path,
    backup_path: &Path,
    original: Option<&NamedAdmissionFileState>,
    fsync: bool,
) -> CoreResult<()> {
    match original {
        None => {
            let removed = match std::fs::remove_file(target_path) {
                Ok(()) => true,
                Err(error) if error.kind() == ErrorKind::NotFound => false,
                Err(error) => return Err(error.into()),
            };
            if fsync && removed {
                sync_append_transaction_parent_directory_sync(target_path)?;
            }
        }
        Some(original) => {
            let backup = match std::fs::read(backup_path) {
                Ok(bytes) => Some(bytes),
                Err(error) if error.kind() == ErrorKind::NotFound => None,
                Err(error) => return Err(error.into()),
            };
            let Some(backup) = backup else {
                let current = std::fs::read(target_path).map_err(|_| {
                    data_error("named child admission: backup history is missing")
                })?;
                if !original.matches(&current) {
                    return Err(data_error(
                        "named child admission: backup history is missing",
                    ));
                }
                return Ok(());
            };
            if !original.matches(&backup) {
                return Err(data_error(
                    "named child admission: backup history does not match marker",
                ));
            }
            let current = match std::fs::read(target_path) {
                Ok(bytes) => Some(bytes),
                Err(error) if error.kind() == ErrorKind::NotFound => None,
                Err(error) => return Err(error.into()),
            };
            if current.as_deref() != Some(backup.as_slice()) {
                if let Some(parent) = target_path.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                write_atomic_restore_sync(target_path, &backup, fsync)?;
                if fsync {
                    sync_append_transaction_parent_directory_sync(target_path)?;
                }
            }
        }
    }
    Ok(())
}

fn cleanup_named_admission_marker_sync(
    marker_path: &Path,
    backup_path: &Path,
    pending: &NamedAdmissionPending,
    fsync: bool,
    #[cfg(test)] pause: Option<&TestPause>,
) -> CoreResult<()> {
    remove_file_if_exists(marker_path)
        .map_err(|_| data_error("named child admission: cannot clear pending marker"))?;
    if fsync {
        #[cfg(test)]
        let sync_failed = pause.is_some_and(|pause| pause.fail_cleanup_directory_sync())
            || sync_append_transaction_parent_directory_sync(marker_path).is_err();
        #[cfg(not(test))]
        let sync_failed = sync_append_transaction_parent_directory_sync(marker_path).is_err();
        if sync_failed {
            // Keep the backup and restore the pending marker so the transaction stays visibly
            // unresolved and fails closed on later access. No fsync is needed because the
            // restored state itself was already synchronized before cleanup.
            let _ = write_named_admission_marker_sync(marker_path, pending, false);
            return Err(data_error(
                "named child admission: cannot durably clear pending marker",
            ));
        }
    }
    let _ = remove_file_if_exists(backup_path);
    Ok(())
}

fn rollback_named_admission_sync(
    session_dir: &Path,
    marker_path: &Path,
    fsync: bool,
    #[cfg(test)] pause: Option<&TestPause>,
) -> CoreResult<()> {
    let encoded = match std::fs::read(marker_path) {
        Ok(encoded) => encoded,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(()),
        Err(_) => return Err(data_error("named child admission: cannot read pending marker")),
    };
    let pending = serde_json::from_slice::<NamedAdmissionPending>(&encoded).map_err(|_| {
        data_error("named child admission: pending marker is malformed")
    })?;
    if pending.version != 1 {
        return Err(data_error(
            "named child admission: pending marker version is unsupported",
        ));
    }
    id::validate_agent_id(&pending.child_agent_id)
        .map_err(|_| data_error("named child admission: pending marker has invalid child id"))?;
    let expected_name = format!(
        ".named-admission-{}.pending",
        pending.child_agent_id.0.to_ascii_lowercase()
    );
    if marker_path.file_name().and_then(|name| name.to_str()) != Some(expected_name.as_str()) {
        return Err(data_error(
            "named child admission: pending marker identity mismatch",
        ));
    }
    let backup_path = named_admission_backup_path_from_marker(marker_path)?;
    let children_path = session_dir.join("children.jsonl");
    let target_path = session_dir
        .join("agents")
        .join(format!("{}.jsonl", pending.child_agent_id.0));
    restore_children_registry_sync(
        &children_path,
        pending.original_children.as_ref(),
        fsync,
    )?;
    restore_named_target_history_sync(
        &target_path,
        &backup_path,
        pending.original_target.as_ref(),
        fsync,
    )?;
    #[cfg(test)]
    let cleanup = cleanup_named_admission_marker_sync(
        marker_path,
        &backup_path,
        &pending,
        fsync,
        pause,
    );
    #[cfg(not(test))]
    let cleanup =
        cleanup_named_admission_marker_sync(marker_path, &backup_path, &pending, fsync);
    cleanup
}

#[cfg(test)]
pub(crate) fn write_interrupted_named_admission_for_test(
    session_dir: &Path,
    child_agent_id: &AgentId,
    original_target: Option<&[u8]>,
    original_children: Option<&[u8]>,
) -> CoreResult<PathBuf> {
    let marker_path = named_admission_marker_path(session_dir, child_agent_id);
    let backup_path = named_admission_backup_path_from_marker(&marker_path)?;
    if let Some(bytes) = original_target {
        std::fs::write(&backup_path, bytes)?;
    }
    let pending = NamedAdmissionPending {
        version: 1,
        child_agent_id: child_agent_id.clone(),
        original_target: original_target.map(NamedAdmissionFileState::from_bytes),
        original_children: original_children.map(NamedAdmissionFileState::from_bytes),
    };
    write_named_admission_marker_sync(&marker_path, &pending, false)?;
    Ok(marker_path)
}

fn write_named_admission_marker_sync(
    path: &Path,
    pending: &NamedAdmissionPending,
    fsync: bool,
) -> CoreResult<()> {
    let encoded = serde_json::to_vec(pending)
        .map_err(|_| data_error("named child admission: cannot encode pending marker"))?;
    let mut marker = match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
    {
        Ok(marker) => marker,
        Err(_) => {
            return Err(data_error(
                "named child admission: cannot create pending marker",
            ))
        }
    };
    let written = (|| -> std::io::Result<()> {
        marker.write_all(&encoded)?;
        marker.flush()?;
        if fsync {
            marker.sync_all()?;
        }
        Ok(())
    })();
    drop(marker);
    if written.is_err() {
        let _ = std::fs::remove_file(path);
        return Err(data_error("named child admission: cannot write pending marker"));
    }
    if fsync && sync_append_transaction_parent_directory_sync(path).is_err() {
        let _ = std::fs::remove_file(path);
        return Err(data_error(
            "named child admission: cannot sync pending marker directory",
        ));
    }
    Ok(())
}

fn register_named_child_sync(
    session_dir: &Path,
    agents_dir: &Path,
    children_path: &Path,
    conversation: &ChildConversation,
    encoded_registration: &[u8],
    fork: Option<(&AgentId, Option<&[String]>)>,
    fsync: bool,
    #[cfg(test)] pause: &TestPause,
) -> CoreResult<bool> {
    resolve_pending_named_admissions_sync(session_dir, fsync)?;
    let mut registered = Vec::new();
    let original_children =
        scan_child_conversations_sync(children_path, true, |conversation| {
            registered.push(conversation);
            Ok(())
        })?;
    if let Some(existing) = registered
        .iter()
        .find(|existing| existing.child_agent_id == conversation.child_agent_id)
    {
        if child_registration_matches(existing, conversation) {
            return Ok(true);
        }
        return Err(data_error(format!(
            "conflicting child conversation registration for '{}'",
            conversation.child_agent_id.0
        )));
    }
    if registered
        .iter()
        .any(|existing| child_name_conflicts(existing, conversation))
    {
        return Err(data_error(
            "child conversation name conflicts with an existing registration",
        ));
    }

    let Some((source_agent, active_call_ids)) = fork else {
        #[cfg(test)]
        let appended =
            append_child_conversation_sync(children_path, encoded_registration, conversation, fsync, None);
        #[cfg(not(test))]
        let appended =
            append_child_conversation_sync(children_path, encoded_registration, conversation, fsync);
        return appended;
    };

    let source_path = agents_dir.join(format!("{}.jsonl", source_agent.0));
    let target_path = agents_dir.join(format!("{}.jsonl", conversation.child_agent_id.0));
    ensure_no_history_pending(&source_path)?;
    ensure_no_history_pending(&target_path)?;
    if source_agent.0.eq_ignore_ascii_case(&conversation.child_agent_id.0) {
        if source_agent == &conversation.child_agent_id {
            return Err(data_error("child history cannot be forked onto itself"));
        }
        let source_metadata = history_metadata_sync(&source_path)?;
        let target_metadata = history_metadata_sync(&target_path)?;
        if source_metadata.is_none() && target_metadata.is_none() {
            return Err(data_error("case-variant agent histories are both missing"));
        }
        if let (Some(source_metadata), Some(target_metadata)) =
            (source_metadata.as_ref(), target_metadata.as_ref())
        {
            if same_history_entry_sync(
                &source_path,
                &target_path,
                source_metadata,
                target_metadata,
            )? {
                return Err(data_error("child history cannot be forked onto itself"));
            }
        }
    }
    let messages = read_messages_contents_sync(&source_path)?;
    let retained = child_history_prefix(&messages, active_call_ids).map_err(data_error)?;
    let encoded_target = serialize_messages(retained)?;
    let original_target_bytes = match std::fs::read(&target_path) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => return Err(error.into()),
    };
    let original_target = original_target_bytes
        .as_deref()
        .map(NamedAdmissionFileState::from_bytes);
    let original_children_state = original_children.map(|file| NamedAdmissionFileState {
        byte_len: file.byte_len,
        sha256: file.sha256,
    });
    let marker_path = named_admission_marker_path(session_dir, &conversation.child_agent_id);
    let backup_path = named_admission_backup_path_from_marker(&marker_path)?;
    std::fs::create_dir_all(agents_dir)?;
    remove_file_if_exists(&backup_path)?;
    if let Some(bytes) = original_target_bytes.as_deref() {
        #[cfg(test)]
        let backed_up = write_atomic_sync(&backup_path, bytes, fsync, pause);
        #[cfg(not(test))]
        let backed_up = write_atomic_sync(&backup_path, bytes, fsync);
        backed_up?;
    }
    let pending = NamedAdmissionPending {
        version: 1,
        child_agent_id: conversation.child_agent_id.clone(),
        original_target,
        original_children: original_children_state,
    };
    if let Err(error) = write_named_admission_marker_sync(&marker_path, &pending, fsync) {
        let _ = remove_file_if_exists(&backup_path);
        return Err(error);
    }
    let outcome = (|| -> CoreResult<()> {
        #[cfg(test)]
        write_atomic_sync(&target_path, &encoded_target, fsync, pause)?;
        #[cfg(not(test))]
        write_atomic_sync(&target_path, &encoded_target, fsync)?;
        if fsync {
            #[cfg(test)]
            let sync_failed = pause.fail_parent_directory_sync()
                || sync_append_transaction_parent_directory_sync(&target_path).is_err();
            #[cfg(not(test))]
            let sync_failed = sync_append_transaction_parent_directory_sync(&target_path).is_err();
            if sync_failed {
                return Err(data_error(
                    "named child admission: cannot sync target history directory",
                ));
            }
        }
        #[cfg(test)]
        let appended = append_child_conversation_sync(
            children_path,
            encoded_registration,
            conversation,
            fsync,
            None,
        );
        #[cfg(not(test))]
        let appended = append_child_conversation_sync(
            children_path,
            encoded_registration,
            conversation,
            fsync,
        );
        appended?;
        #[cfg(test)]
        let cleanup = cleanup_named_admission_marker_sync(
            &marker_path,
            &backup_path,
            &pending,
            fsync,
            Some(pause),
        );
        #[cfg(not(test))]
        let cleanup = cleanup_named_admission_marker_sync(
            &marker_path,
            &backup_path,
            &pending,
            fsync,
        );
        cleanup
    })();
    match outcome {
        Ok(()) => Ok(true),
        Err(error) => {
            #[cfg(test)]
            let rolled_back =
                rollback_named_admission_sync(session_dir, &marker_path, fsync, Some(pause));
            #[cfg(not(test))]
            let rolled_back = rollback_named_admission_sync(session_dir, &marker_path, fsync);
            match rolled_back {
                Ok(()) => Err(error),
                Err(_) => Err(data_error(
                    "named child admission failed; state unresolved",
                )),
            }
        }
    }
}

#[derive(Default)]
struct TurnMetricsScan {
    fingerprint: Option<CapturedJsonlFile>,
}

const TURN_METRICS_PENDING_FILE: &str = ".turns.jsonl.pending";

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TurnMetricsAppendFailure {
    PartialWrite,
    Flush,
    Sync,
    DirectorySync,
    Rollback,
    MarkerCleanup,
}
#[cfg(test)]
fn turn_metrics_pending_path(path: &Path) -> PathBuf {
    journal_pending_path(path, TURN_METRICS_PENDING_FILE)
}



fn ensure_no_turn_metrics_pending(path: &Path) -> CoreResult<()> {
    ensure_no_journal_pending(path, TURN_METRICS_PENDING_FILE, "turns.jsonl")
}


#[cfg(unix)]
fn sync_append_transaction_parent_directory_sync(path: &Path) -> std::io::Result<()> {
    match path.parent() {
        Some(parent) => std::fs::File::open(parent)?.sync_all(),
        None => Ok(()),
    }
}

#[cfg(windows)]
fn sync_append_transaction_parent_directory_sync(_path: &Path) -> std::io::Result<()> {
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn sync_append_transaction_parent_directory_sync(_path: &Path) -> std::io::Result<()> {
    Err(std::io::Error::new(
        ErrorKind::Unsupported,
        "directory sync is unavailable",
    ))
}
fn journal_pending_path(path: &Path, pending_file: &str) -> PathBuf {
    path.with_file_name(pending_file)
}
fn history_pending_path(path: &Path) -> PathBuf {
    let mut marker_path = path.as_os_str().to_os_string();
    marker_path.push(".pending");
    PathBuf::from(marker_path)
}

fn ensure_no_history_pending(path: &Path) -> CoreResult<()> {
    match std::fs::symlink_metadata(history_pending_path(path)) {
        Ok(_) => Err(data_error("agent history: append transaction is pending")),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(_) => Err(data_error("agent history: cannot inspect append state")),
    }
}

fn create_history_pending_sync(path: &Path, fsync: bool) -> CoreResult<()> {
    let marker_path = history_pending_path(path);
    let marker = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&marker_path)
        .map_err(|_| data_error("agent history: cannot create pending append marker"))?;
    if fsync {
        marker
            .sync_all()
            .map_err(|_| data_error("agent history: cannot sync pending append marker"))?;
        drop(marker);
        sync_append_transaction_parent_directory_sync(path)
            .map_err(|_| data_error("agent history: cannot sync pending append marker"))?;
    }
    Ok(())
}

fn clear_history_pending_sync(path: &Path) -> CoreResult<()> {
    std::fs::remove_file(history_pending_path(path))
        .map_err(|_| data_error("agent history: cannot remove pending append marker"))
}

fn ensure_no_journal_pending(
    path: &Path,
    pending_file: &str,
    journal_name: &str,
) -> CoreResult<()> {
    match std::fs::symlink_metadata(journal_pending_path(path, pending_file)) {
        Ok(_) => Err(data_error(format!("{journal_name}: append transaction is pending"))),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(_) => Err(data_error(format!("{journal_name}: cannot inspect append state"))),
    }
}

fn create_journal_pending_sync(
    path: &Path,
    pending_file: &str,
    journal_name: &str,
    fsync: bool,
) -> CoreResult<()> {
    let marker_path = journal_pending_path(path, pending_file);
    let marker = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&marker_path)
        .map_err(|_| {
            data_error(format!("{journal_name}: cannot create pending append marker"))
        })?;
    if fsync {
        if marker.sync_all().is_err() {
            drop(marker);
            let _ = std::fs::remove_file(&marker_path);
            return Err(data_error(format!("{journal_name}: cannot sync pending append marker")));
        }
        if sync_append_transaction_parent_directory_sync(path).is_err() {
            drop(marker);
            let _ = std::fs::remove_file(&marker_path);
            return Err(data_error(format!("{journal_name}: cannot sync pending append marker")));
        }
    }
    Ok(())
}

fn clear_journal_pending_sync(
    path: &Path,
    pending_file: &str,
    journal_name: &str,
) -> CoreResult<()> {
    std::fs::remove_file(journal_pending_path(path, pending_file))
        .map_err(|_| data_error(format!("{journal_name}: cannot remove pending append marker")))
}

fn append_journal_record_sync<F>(
    path: &Path,
    pending_file: &str,
    journal_name: &str,
    state_name: &str,
    encoded: &[u8],
    fsync: bool,
    original: Option<CapturedJsonlFile>,
    scan_contents: F,
    #[cfg(test)] failure: Option<TurnMetricsAppendFailure>,
) -> CoreResult<bool>
where
    F: Fn(&Path) -> CoreResult<Option<CapturedJsonlFile>>,
{
    create_journal_pending_sync(path, pending_file, journal_name, fsync)?;
    let write_result = (|| -> std::io::Result<()> {
        let mut writer = std::fs::OpenOptions::new().create(true).append(true).open(path)?;
        #[cfg(test)]
        if failure == Some(TurnMetricsAppendFailure::PartialWrite) {
            writer.write_all(&encoded[..encoded.len().min(1)])?;
            return Err(std::io::Error::new(ErrorKind::Other, "injected append failure"));
        }
        #[cfg(test)]
        if failure == Some(TurnMetricsAppendFailure::Rollback) {
            writer.write_all(encoded)?;
            writer.write_all(b"\n")?;
            return Err(std::io::Error::new(ErrorKind::Other, "injected append failure"));
        }
        writer.write_all(encoded)?;
        writer.write_all(b"\n")?;
        #[cfg(test)]
        if failure == Some(TurnMetricsAppendFailure::Flush) {
            return Err(std::io::Error::new(ErrorKind::Other, "injected flush failure"));
        }
        writer.flush()?;
        if fsync {
            #[cfg(test)]
            if failure == Some(TurnMetricsAppendFailure::Sync) {
                return Err(std::io::Error::new(ErrorKind::Other, "injected sync failure"));
            }
            writer.sync_data()?;
            #[cfg(test)]
            if failure == Some(TurnMetricsAppendFailure::DirectorySync) {
                return Err(std::io::Error::new(ErrorKind::Other, "injected directory sync failure"));
            }
            sync_append_transaction_parent_directory_sync(path)?;
        }
        Ok(())
    })();
    if write_result.is_err() {
        #[cfg(test)]
        let rollback_failure = failure == Some(TurnMetricsAppendFailure::Rollback);
        #[cfg(test)]
        let rolled_back = rollback_journal_sync(
            path,
            journal_name,
            original.as_ref(),
            fsync,
            &scan_contents,
            rollback_failure,
        );
        #[cfg(not(test))]
        let rolled_back = rollback_journal_sync(
            path,
            journal_name,
            original.as_ref(),
            fsync,
            &scan_contents,
        );
        if !rolled_back {
            return Err(data_error(format!(
                "{journal_name}: append failed; {state_name} state unresolved"
            )));
        }
        return match clear_journal_pending_sync(path, pending_file, journal_name) {
            Ok(()) => Err(data_error(format!(
                "{journal_name}: append failed; original {state_name} restored"
            ))),
            Err(_) => Err(data_error(format!(
                "{journal_name}: append failed; marker cleanup failed"
            ))),
        };
    }

    #[cfg(test)]
    if failure == Some(TurnMetricsAppendFailure::MarkerCleanup) {
        return Err(data_error(format!(
            "{journal_name}: append committed; marker cleanup failed"
        )));
    }
    // Successful unlink is the commit point; no fallible append work follows it.
    clear_journal_pending_sync(path, pending_file, journal_name)
        .map_err(|_| {
            data_error(format!("{journal_name}: append committed; marker cleanup failed"))
        })?;
    Ok(true)
}

fn rollback_journal_sync<F>(
    path: &Path,
    journal_name: &str,
    original: Option<&CapturedJsonlFile>,
    fsync: bool,
    scan_contents: &F,
    #[cfg(test)] failure: bool,
) -> bool
where
    F: Fn(&Path) -> CoreResult<Option<CapturedJsonlFile>>,
{
    #[cfg(test)]
    if failure {
        return false;
    }
    let rollback = (|| -> CoreResult<Option<CapturedJsonlFile>> {
        match original {
            Some(original) => {
                let mut file = std::fs::OpenOptions::new().write(true).open(path)?;
                file.set_len(original.byte_len)?;
                file.flush()?;
                if fsync {
                    file.sync_data()?;
                }
            }
            None => {
                match std::fs::remove_file(path) {
                    Ok(()) => {}
                    Err(error) if error.kind() == ErrorKind::NotFound => {}
                    Err(_) => {
                        return Err(data_error(format!(
                            "{journal_name}: cannot remove failed append"
                        )))
                    }
                }
                if fsync {
                    sync_append_transaction_parent_directory_sync(path)
                        .map_err(|_| data_error(format!("{journal_name}: cannot sync rollback")))?;
                }
            }
        }
        scan_contents(path)
    })();
    match rollback {
        Ok(restored) => restored.as_ref() == original,
        Err(_) => false,
    }
}

/// Streams the terminal journal once, rejecting pending appends, incomplete records, and
/// duplicate IDs. When requested, the digest covers the exact bytes without buffering the file.
fn scan_turn_metrics_sync<F>(
    path: &Path,
    fingerprint: bool,
    observe: F,
) -> CoreResult<TurnMetricsScan>
where
    F: FnMut(TurnMetricsRecord) -> CoreResult<()>,
{
    ensure_no_turn_metrics_pending(path)?;
    scan_turn_metrics_contents_sync(path, fingerprint, observe)
}

/// Reads journal contents without checking the sentinel; only rollback verification may call
/// this while its own append marker is held.
fn scan_turn_metrics_contents_sync<F>(
    path: &Path,
    fingerprint: bool,
    mut observe: F,
) -> CoreResult<TurnMetricsScan>
where
    F: FnMut(TurnMetricsRecord) -> CoreResult<()>,
{
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => {
            return Ok(TurnMetricsScan::default())
        }
        Err(_) => return Err(data_error("turns.jsonl: cannot open journal")),
    };
    let mut reader = BufReader::new(file);
    let mut record_ids = HashSet::new();
    let mut line = Vec::new();
    let mut byte_len = 0u64;
    let mut digest = fingerprint.then(Sha256::new);

    loop {
        line.clear();
        let read = reader
            .read_until(b'\n', &mut line)
            .map_err(|_| data_error("turns.jsonl: cannot read journal"))?;
        if read == 0 {
            break;
        }
        byte_len += read as u64;
        if let Some(digest) = &mut digest {
            digest.update(&line);
        }
        if line.last() != Some(&b'\n') {
            return Err(data_error("turns.jsonl: incomplete trailing record"));
        }
        line.pop();
        if line.is_empty() {
            return Err(data_error("turns.jsonl: empty record"));
        }
        let record = serde_json::from_slice::<TurnMetricsRecord>(&line)
            .map_err(|_| data_error("turns.jsonl: invalid record"))?;
        id::validate_agent_id(&record.agent_id)
            .map_err(|_| data_error("turns.jsonl: invalid agent id"))?;
        if record.validate_intervals().is_err() {
            return Err(data_error("turns.jsonl: invalid interval record"));
        }
        if !record_ids.insert(record.record_id.clone()) {
            return Err(data_error("turns.jsonl: duplicate execution record ID"));
        }
        observe(record)?;
    }

    let fingerprint = digest.map(|digest| CapturedJsonlFile {
        relative_path: "turns.jsonl".to_string(),
        byte_len,
        sha256: digest.finalize().into(),
    });
    Ok(TurnMetricsScan { fingerprint })
}

/// Appends one terminal execution under the lease's journal lock. A private marker blocks
/// readers until commit or an exact rollback is confirmed.
fn append_turn_metrics_sync(
    path: &Path,
    encoded: &[u8],
    record_id: &str,
    fsync: bool,
    #[cfg(test)] failure: Option<TurnMetricsAppendFailure>,
) -> CoreResult<bool> {
    let mut duplicate = false;
    let scan = scan_turn_metrics_sync(path, true, |existing| {
        duplicate |= existing.record_id.as_str() == record_id;
        Ok(())
    })?;
    if duplicate {
        return Ok(true);
    }

    let scan_contents = |path: &Path| {
        Ok(scan_turn_metrics_contents_sync(path, true, |_| Ok(()))?.fingerprint)
    };
    #[cfg(test)]
    let appended = append_journal_record_sync(
        path,
        TURN_METRICS_PENDING_FILE,
        "turns.jsonl",
        "journal",
        encoded,
        fsync,
        scan.fingerprint,
        scan_contents,
        failure,
    );
    #[cfg(not(test))]
    let appended = append_journal_record_sync(
        path,
        TURN_METRICS_PENDING_FILE,
        "turns.jsonl",
        "journal",
        encoded,
        fsync,
        scan.fingerprint,
        scan_contents,
    );
    appended
}

#[cfg(test)]
mod turn_metrics_append_tests {
    use super::*;
    use rcode_protocol::{TurnCompletionStatus, TurnId, TurnMetricsTotals};

    fn record(record_id: &str) -> TurnMetricsRecord {
        TurnMetricsRecord {
            record_id: record_id.to_string(),
            parent_record_id: None,
            agent_id: AgentId::new("metrics-root"),
            turn_id: TurnId::new(format!("turn-{record_id}")),
            status: TurnCompletionStatus::Completed,
            completed_at_ms: 100,
            duration_ms: 5,
            totals: TurnMetricsTotals::default(),
            intervals: Vec::new(),
            response_ledger: false,
        }
    }

    #[test]
    fn failed_appends_restore_exact_bytes_or_leave_readers_blocked() {
        let temp = tempfile::tempdir().expect("temp dir");
        let session_dir = temp.path().join("rollback-session");
        std::fs::create_dir_all(&session_dir).expect("session dir");
        let path = session_dir.join("turns.jsonl");
        let initial = record("initial");
        let encoded = serde_json::to_vec(&initial).expect("encode initial record");
        assert!(append_turn_metrics_sync(
            &path,
            &encoded,
            &initial.record_id,
            false,
            None,
        )
        .expect("append initial record"));
        let before = std::fs::read(&path).expect("read initial journal");
        assert!(!turn_metrics_pending_path(&path).exists());
        assert!(append_turn_metrics_sync(
            &path,
            &encoded,
            &initial.record_id,
            false,
            None,
        )
        .expect("deduplicate initial record"));
        assert_eq!(std::fs::read(&path).expect("read deduplicated journal"), before);

        let partial = record("partial");
        let encoded = serde_json::to_vec(&partial).expect("encode partial record");
        assert!(
            append_turn_metrics_sync(
                &path,
                &encoded,
                &partial.record_id,
                false,
                Some(TurnMetricsAppendFailure::PartialWrite),
            )
            .is_err()
        );
        assert_eq!(
            std::fs::read(&path).expect("read rolled-back journal"),
            before,
            "a failed partial append restores the exact prior bytes"
        );
        assert!(!turn_metrics_pending_path(&path).exists());
        let flush_failure = record("flush-failure");
        let encoded = serde_json::to_vec(&flush_failure).expect("encode flush failure record");
        assert!(
            append_turn_metrics_sync(
                &path,
                &encoded,
                &flush_failure.record_id,
                false,
                Some(TurnMetricsAppendFailure::Flush),
            )
            .is_err()
        );
        assert_eq!(
            std::fs::read(&path).expect("read after flush failure"),
            before,
            "a flush failure restores the exact prior bytes"
        );
        assert!(!turn_metrics_pending_path(&path).exists());

        let sync_failure = record("sync-failure");
        let encoded = serde_json::to_vec(&sync_failure).expect("encode sync failure record");
        assert!(
            append_turn_metrics_sync(
                &path,
                &encoded,
                &sync_failure.record_id,
                true,
                Some(TurnMetricsAppendFailure::Sync),
            )
            .is_err()
        );
        assert_eq!(
            std::fs::read(&path).expect("read after sync failure"),
            before,
            "a sync failure restores the exact prior bytes"
        );
        assert!(!turn_metrics_pending_path(&path).exists());
        let directory_sync_failure = record("directory-sync-failure");
        let encoded = serde_json::to_vec(&directory_sync_failure)
            .expect("encode directory sync failure record");
        assert!(
            append_turn_metrics_sync(
                &path,
                &encoded,
                &directory_sync_failure.record_id,
                true,
                Some(TurnMetricsAppendFailure::DirectorySync),
            )
            .is_err()
        );
        assert_eq!(
            std::fs::read(&path).expect("read after directory sync failure"),
            before,
            "a precommit directory sync failure restores the original journal"
        );
        assert!(!turn_metrics_pending_path(&path).exists());

        let unresolved = record("unresolved");
        let encoded = serde_json::to_vec(&unresolved).expect("encode unresolved record");
        assert!(
            append_turn_metrics_sync(
                &path,
                &encoded,
                &unresolved.record_id,
                false,
                Some(TurnMetricsAppendFailure::Rollback),
            )
            .is_err()
        );
        assert!(turn_metrics_pending_path(&path).exists());
        assert!(
            scan_turn_metrics_sync(&path, false, |_| Ok(())).is_err(),
            "an unresolved append marker blocks journal readers"
        );
        let mut observed = 0;
        assert!(
            scan_turn_metrics_contents_sync(&path, false, |_| {
                observed += 1;
                Ok(())
            })
            .is_ok()
        );
        assert_eq!(observed, 2, "the uncommitted append is otherwise parseable");

        let cleanup_dir = temp.path().join("cleanup-session");
        std::fs::create_dir_all(&cleanup_dir).expect("cleanup session dir");
        let cleanup_path = cleanup_dir.join("turns.jsonl");
        let committed = record("committed");
        let encoded = serde_json::to_vec(&committed).expect("encode committed record");
        assert!(
            append_turn_metrics_sync(
                &cleanup_path,
                &encoded,
                &committed.record_id,
                false,
                Some(TurnMetricsAppendFailure::MarkerCleanup),
            )
            .is_err()
        );
        assert!(turn_metrics_pending_path(&cleanup_path).exists());
        assert!(
            scan_turn_metrics_sync(&cleanup_path, false, |_| Ok(())).is_err(),
            "a committed journal with unconfirmed marker cleanup remains unreadable"
        );
    }
    #[test]
    fn child_registry_append_uses_the_fail_closed_journal_boundary() {
        let temp = tempfile::tempdir().expect("temp dir");
        let session_dir = temp.path().join("child-registry");
        std::fs::create_dir_all(&session_dir).expect("session dir");
        let path = session_dir.join("children.jsonl");
        let initial = ChildConversation {
            child_agent_id: AgentId::new("child-one"),
            parent_agent_id: AgentId::new("root-agent"),
            role: Some("worker".to_string()),
            title: Some("Initial child".to_string()),
            context_mode: rcode_protocol::ContextMode::Isolated,
            created_at: None,
            resumed_at: None,
        };
        let encoded = serde_json::to_vec(&initial).expect("encode initial child");
        assert!(append_child_conversation_sync(&path, &encoded, &initial, false, None)
            .expect("append initial child"));
        let before = std::fs::read(&path).expect("read initial registry");

        let partial = ChildConversation {
            child_agent_id: AgentId::new("child-two"),
            ..initial.clone()
        };
        let encoded = serde_json::to_vec(&partial).expect("encode partial child");
        assert!(
            append_child_conversation_sync(
                &path,
                &encoded,
                &partial,
                false,
                Some(TurnMetricsAppendFailure::PartialWrite),
            )
            .is_err()
        );
        assert_eq!(
            std::fs::read(&path).expect("read rolled-back registry"),
            before,
            "a failed child append restores the exact prior bytes"
        );
        assert!(
            !journal_pending_path(&path, CHILD_CONVERSATIONS_PENDING_FILE).exists(),
            "a confirmed rollback clears the child sentinel"
        );

        let unresolved = ChildConversation {
            child_agent_id: AgentId::new("child-three"),
            ..initial
        };
        let encoded = serde_json::to_vec(&unresolved).expect("encode unresolved child");
        assert!(
            append_child_conversation_sync(
                &path,
                &encoded,
                &unresolved,
                false,
                Some(TurnMetricsAppendFailure::Rollback),
            )
            .is_err()
        );
        assert!(
            journal_pending_path(&path, CHILD_CONVERSATIONS_PENDING_FILE).exists(),
            "an unresolved child rollback retains the sentinel"
        );
        assert!(
            scan_child_conversations_sync(&path, false, |_| Ok(())).is_err(),
            "the unresolved append blocks child readers"
        );
    }

}


fn checkpoint_file(relative_path: String, bytes: &[u8]) -> CapturedJsonlFile {
    let sha256: [u8; 32] = Sha256::digest(bytes).into();
    CapturedJsonlFile { relative_path, byte_len: bytes.len() as u64, sha256 }
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MessageAppendFailure {
    AfterWrite,
    Sync,
    MarkerCleanup,
}

/// Complete synchronous append transaction: boundary validation, fresh handle, separator,
/// record, flush/fsync, and marker cleanup; existing history is never rewritten.
fn append_message_sync(
    path: &Path,
    agents_dir: &Path,
    encoded: &[u8],
    hot: HotSettings,
    #[cfg(test)] pause: &TestPause,
    #[cfg(test)] failure: Option<MessageAppendFailure>,
) -> CoreResult<()> {
    ensure_no_history_pending(path)?;
    std::fs::create_dir_all(agents_dir)?;
    let needs_separator = append_boundary_sync(path)?;
    create_history_pending_sync(path, hot.fsync_on_append)?;
    let mut writer =
        std::fs::OpenOptions::new().create(true).append(true).open(path)?;
    if needs_separator {
        writer.write_all(b"\n")?;
    }
    writer.write_all(encoded)?;
    #[cfg(test)]
    pause.point();
    #[cfg(test)]
    if failure == Some(MessageAppendFailure::AfterWrite) {
        return Err(std::io::Error::new(ErrorKind::Other, "injected history append failure").into());
    }
    writer.flush()?;
    if hot.fsync_on_append {
        #[cfg(test)]
        if failure == Some(MessageAppendFailure::Sync) {
            return Err(std::io::Error::new(ErrorKind::Other, "injected history sync failure").into());
        }
        writer.sync_data()?;
    }
    drop(writer);
    if hot.fsync_on_append {
        sync_append_transaction_parent_directory_sync(path)?;
    }
    #[cfg(test)]
    if failure == Some(MessageAppendFailure::MarkerCleanup) {
        return Err(data_error("injected history marker cleanup failure"));
    }
    clear_history_pending_sync(path)
}

/// Complete synchronous point-in-time history replace used by `fork_messages`.
fn replace_history_sync(
    source_path: &Path,
    target_path: &Path,
    fsync: bool,
    history: ForkHistory,
    #[cfg(test)] pause: &TestPause,
) -> CoreResult<()> {
    ensure_no_history_pending(source_path)?;
    ensure_no_history_pending(target_path)?;
    #[cfg(test)]
    let replaced = replace_history_contents_sync(source_path, target_path, fsync, history, pause);
    #[cfg(not(test))]
    let replaced = replace_history_contents_sync(source_path, target_path, fsync, history);
    replaced
}

/// Applies exact self-fork and ASCII-case-alias rules while holding the single folded context
/// lock. Both marker paths are checked before self/alias classification or history inspection.
fn replace_folded_history_sync(
    source_path: &Path,
    target_path: &Path,
    source_agent: &AgentId,
    target_agent: &AgentId,
    fsync: bool,
    history: ForkHistory,
    #[cfg(test)] pause: &TestPause,
) -> CoreResult<()> {
    ensure_no_history_pending(source_path)?;
    ensure_no_history_pending(target_path)?;

    if source_agent == target_agent {
        return same_history_fork_result(history);
    }

    let source_metadata = history_metadata_sync(source_path)?;
    let target_metadata = history_metadata_sync(target_path)?;
    if source_metadata.is_none() && target_metadata.is_none() {
        return Err(data_error("case-variant agent histories are both missing"));
    }
    if let (Some(source_metadata), Some(target_metadata)) =
        (source_metadata.as_ref(), target_metadata.as_ref())
    {
        if same_history_entry_sync(
            source_path,
            target_path,
            source_metadata,
            target_metadata,
        )? {
            return same_history_fork_result(history);
        }
    }

    #[cfg(test)]
    let replaced = replace_history_contents_sync(source_path, target_path, fsync, history, pause);
    #[cfg(not(test))]
    let replaced = replace_history_contents_sync(source_path, target_path, fsync, history);
    replaced
}

fn same_history_fork_result(history: ForkHistory) -> CoreResult<()> {
    match history {
        ForkHistory::Exact => Ok(()),
        ForkHistory::Child(_) => Err(data_error("child history cannot be forked onto itself")),
    }
}

fn history_metadata_sync(path: &Path) -> CoreResult<Option<std::fs::Metadata>> {
    match std::fs::metadata(path) {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn same_history_entry_sync(
    _source_path: &Path,
    _target_path: &Path,
    _source_metadata: &std::fs::Metadata,
    _target_metadata: &std::fs::Metadata,
) -> CoreResult<bool> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        Ok(_source_metadata.dev() == _target_metadata.dev()
            && _source_metadata.ino() == _target_metadata.ino())
    }

    #[cfg(windows)]
    {
        // canonicalize uses Windows' normalized name, preserving the on-disk spelling. Do not
        // ASCII-fold these paths: a case-sensitive directory may contain distinct histories.
        let source_canonical = std::fs::canonicalize(_source_path)?;
        let target_canonical = std::fs::canonicalize(_target_path)?;
        Ok(source_canonical.as_os_str() == target_canonical.as_os_str())
    }

    #[cfg(not(any(unix, windows)))]
    {
        let _ = (_source_path, _target_path, _source_metadata, _target_metadata);
        Err(std::io::Error::new(
            ErrorKind::Unsupported,
            "cannot establish agent history identity on this platform",
        )
        .into())
    }
}

fn replace_history_contents_sync(
    source_path: &Path,
    target_path: &Path,
    fsync: bool,
    history: ForkHistory,
    #[cfg(test)] pause: &TestPause,
) -> CoreResult<()> {
    let messages = read_messages_contents_sync(source_path)?;
    let retained = match history {
        ForkHistory::Exact => messages.as_slice(),
        ForkHistory::Child(active_call_ids) => {
            child_history_prefix(&messages, active_call_ids.as_deref())
                .map_err(data_error)?
        }
    };
    if let Some(parent) = target_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let encoded = serialize_messages(retained)?;
    #[cfg(test)]
    let replaced = write_atomic_sync(target_path, &encoded, fsync, pause);
    #[cfg(not(test))]
    let replaced = write_atomic_sync(target_path, &encoded, fsync);
    replaced
}

/// Validates the final stored record before opening a fresh append handle and reports whether
/// the new record needs a separating newline. A valid final record may omit its newline
/// (JSON Lines), so one is appended before the next record; an invalid or incomplete final
/// record is rejected before the handle is opened, leaving the file bytes untouched.
fn append_boundary_sync(path: &Path) -> CoreResult<bool> {
    let mut file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error.into()),
    };
    let length = file.metadata()?.len();
    if length == 0 {
        return Ok(false);
    }
    file.seek(SeekFrom::Start(length - 1))?;
    let mut last = [0u8; 1];
    file.read_exact(&mut last)?;
    let terminated = last[0] == b'\n';
    let record_end = if terminated { length - 1 } else { length };
    let record_start =
        last_newline_before_sync(&mut file, record_end)?.map_or(0, |offset| offset + 1);
    let record_length = record_end - record_start;
    let mut record = vec![0u8; record_length as usize];
    file.seek(SeekFrom::Start(record_start))?;
    file.read_exact(&mut record)?;
    if record.is_empty() {
        return Err(data_error(format!(
            "corrupt JSONL record in {}: empty trailing record",
            path.display()
        )));
    }
    serde_json::from_slice::<DialogMessage>(&record).map_err(|error| {
        data_error(format!(
            "incomplete or corrupt trailing JSONL record in {}: {error}",
            path.display()
        ))
    })?;
    Ok(!terminated)
}

/// Finds the offset of the last newline in `[0, before)`, scanning backwards in chunks.
fn last_newline_before_sync(file: &mut std::fs::File, before: u64) -> CoreResult<Option<u64>> {
    const CHUNK: u64 = 8 * 1024;
    let mut end = before;
    while end > 0 {
        let start = end.saturating_sub(CHUNK);
        let mut chunk = vec![0u8; (end - start) as usize];
        file.seek(SeekFrom::Start(start))?;
        file.read_exact(&mut chunk)?;
        if let Some(index) = chunk.iter().rposition(|byte| *byte == b'\n') {
            return Ok(Some(start + index as u64));
        }
        end = start;
    }
    Ok(None)
}

/// Same-directory temporary path unique to one atomic rewrite.
fn temporary_path(path: &Path) -> PathBuf {
    static TEMPORARY_COUNTER: AtomicU64 = AtomicU64::new(1);
    let unique = TEMPORARY_COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut name = path.as_os_str().to_os_string();
    name.push(".tmp.");
    name.push(unique.to_string());
    PathBuf::from(name)
}

/// Replaces `path` with `encoded` through a unique same-directory temporary file plus an
/// atomic rename, so readers never observe a half-written file and a failed rewrite leaves
/// the original untouched.
fn write_atomic_sync(
    path: &Path,
    encoded: &[u8],
    fsync: bool,
    #[cfg(test)] pause: &TestPause,
) -> CoreResult<()> {
    let temporary = temporary_path(path);
    let result = (|| -> std::io::Result<()> {
        let mut file = std::fs::File::create(&temporary)?;
        file.write_all(encoded)?;
        file.flush()?;
        if fsync {
            file.sync_data()?;
        }
        drop(file);
        #[cfg(test)]
        pause.point();
        std::fs::rename(&temporary, path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temporary);
    }
    result.map_err(CoreError::from)
}

/// Per-instance pause seam for deterministic cancellation tests. It exists only in unit-test
/// builds; production transaction signatures and call sites carry no pause parameter.
#[cfg(test)]
struct TestPause {
    gate: Option<Arc<TransactionGate>>,
}

#[cfg(test)]
impl TestPause {
    fn point(&self) {
        if let Some(gate) = &self.gate {
            gate.enter();
        }
    }

    fn fail_parent_directory_sync(&self) -> bool {
        self.gate.as_ref().is_some_and(|gate| gate.directory_sync_should_fail())
    }

    fn fail_cleanup_directory_sync(&self) -> bool {
        self.gate.as_ref().is_some_and(|gate| gate.cleanup_directory_sync_should_fail())
    }
}

#[cfg(test)]
mod message_history_pending_tests {
    use super::*;

    fn message(content: &str, timestamp_ms: u64) -> DialogMessage {
        DialogMessage::user(content, timestamp_ms)
    }

    fn append(
        path: &Path,
        message: DialogMessage,
        hot: HotSettings,
        failure: Option<MessageAppendFailure>,
    ) -> CoreResult<()> {
        let encoded = serialize_messages(std::slice::from_ref(&message))?;
        append_message_sync(
            path,
            path.parent().expect("history parent"),
            &encoded,
            hot,
            &TestPause { gate: None },
            failure,
        )
    }

    #[test]
    fn failed_message_appends_leave_agent_barriers() {
        let cases = [
            (MessageAppendFailure::AfterWrite, HotSettings { fsync_on_append: false }),
            (MessageAppendFailure::Sync, HotSettings { fsync_on_append: true }),
            (MessageAppendFailure::MarkerCleanup, HotSettings { fsync_on_append: true }),
        ];
        let temp = tempfile::tempdir().expect("history temp dir");
        for (index, (failure, hot)) in cases.into_iter().enumerate() {
            let path = temp.path().join(format!("agent-{index}.jsonl"));
            append(&path, message("committed", 1), hot, None)
                .expect("commit initial history");
            assert!(
                !history_pending_path(&path).exists(),
                "a successful append clears its marker"
            );
            let previously_committed = std::fs::read(&path).expect("read committed history");

            assert!(
                append(&path, message("unresolved", 2), hot, Some(failure)).is_err(),
                "injected failure {failure:?} must fail the append"
            );
            assert!(history_pending_path(&path).exists());
            let raw = std::fs::read(&path).expect("read unresolved history");
            assert!(
                raw.starts_with(&previously_committed),
                "failed append preserves the previously successful record"
            );
            assert!(read_messages_sync(&path).is_err());

            assert!(
                append(&path, message("must not append", 3), hot, None).is_err(),
                "a subsequent append must be blocked"
            );
            assert_eq!(std::fs::read(&path).expect("history after blocked append"), raw);
        }
    }

    #[test]
    fn failed_append_returns_error_without_success_receipt() {
        let cases = [
            (MessageAppendFailure::AfterWrite, HotSettings { fsync_on_append: false }),
            (MessageAppendFailure::MarkerCleanup, HotSettings { fsync_on_append: false }),
        ];
        let temp = tempfile::tempdir().expect("history temp dir");
        for (index, (failure, hot)) in cases.into_iter().enumerate() {
            let path = temp.path().join(format!("receipt-failure-{index}.jsonl"));
            append(&path, message("committed", 1), hot, None)
                .expect("commit initial history");
            let encoded = serialize_messages(std::slice::from_ref(&message("unresolved", 2)))
                .expect("encode unresolved history");
            assert!(
                append_message_sync(
                    &path,
                    temp.path(),
                    &encoded,
                    hot,
                    &TestPause { gate: None },
                    Some(failure),
                )
                .is_err(),
                "injected failure {failure:?} must not report a successful receipt"
            );
            assert!(history_pending_path(&path).exists());
        }
    }

    #[test]
    fn invalid_trailing_history_is_rejected_before_marker_creation() {
        let temp = tempfile::tempdir().expect("history temp dir");
        let path = temp.path().join("invalid.jsonl");
        let original = b"{\"invalid\":\n".to_vec();
        std::fs::write(&path, &original).expect("write invalid history");

        assert!(
            append(
                &path,
                message("must not append", 1),
                HotSettings { fsync_on_append: false },
                None,
            )
            .is_err()
        );
        assert_eq!(std::fs::read(&path).expect("read invalid history"), original);
        assert!(!history_pending_path(&path).exists());
    }

    #[test]
    fn history_pending_markers_block_forks_as_source_or_target() {
        let temp = tempfile::tempdir().expect("history temp dir");
        let source = temp.path().join("source.jsonl");
        let target = temp.path().join("target.jsonl");
        append(
            &source,
            message("source", 1),
            HotSettings { fsync_on_append: false },
            None,
        )
        .expect("commit source history");
        std::fs::write(history_pending_path(&target), b"").expect("create target-only marker");
        assert!(replace_history_sync(
            &source,
            &target,
            false,
            ForkHistory::Exact,
            &TestPause { gate: None },
        )
        .is_err());
        assert!(!target.exists(), "a pending target is never created or replaced");

        std::fs::remove_file(history_pending_path(&target)).expect("remove test marker");
        std::fs::write(history_pending_path(&source), b"").expect("create source marker");
        assert!(replace_history_sync(
            &source,
            &target,
            false,
            ForkHistory::Child(None),
            &TestPause { gate: None },
        )
        .is_err());
        assert!(!target.exists(), "a pending source is never forked");
    }
}

/// State shared by the test thread and the blocking transaction it releases.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TransactionGateState {
    Idle,
    Entered,
    Released,
}

/// One-shot, per-store transaction gate: the first transaction to reach the seam announces
/// itself and blocks until the test releases it; later transactions pass through.
#[cfg(test)]
pub(crate) struct TransactionGate {
    state: std::sync::Mutex<TransactionGateState>,
    changed: std::sync::Condvar,
    watch: watch::Sender<TransactionGateState>,
    fail_directory_sync: std::sync::atomic::AtomicBool,
    fail_cleanup_directory_sync: std::sync::atomic::AtomicBool,
}

#[cfg(test)]
impl TransactionGate {
    pub(crate) fn new() -> Self {
        let (watch, _) = watch::channel(TransactionGateState::Idle);
        Self {
            state: std::sync::Mutex::new(TransactionGateState::Idle),
            changed: std::sync::Condvar::new(),
            watch,
            fail_directory_sync: std::sync::atomic::AtomicBool::new(false),
            fail_cleanup_directory_sync: std::sync::atomic::AtomicBool::new(false),
        }
    }


    pub(crate) fn fail_next_directory_sync(&self) {
        self.fail_directory_sync.store(true, Ordering::Relaxed);
    }

    pub(crate) fn fail_cleanup_directory_sync(&self) {
        self.fail_cleanup_directory_sync
            .store(true, Ordering::Relaxed);
    }

    fn directory_sync_should_fail(&self) -> bool {
        self.fail_directory_sync.load(Ordering::Relaxed)
    }

    fn cleanup_directory_sync_should_fail(&self) -> bool {
        self.fail_cleanup_directory_sync.load(Ordering::Relaxed)
    }

    /// Waits until a transaction reaches the seam (or the gate was already released).
    pub(crate) async fn wait_entered(&self) {
        let mut watch = self.watch.subscribe();
        let _ = watch
            .wait_for(|state| {
                matches!(
                    *state,
                    TransactionGateState::Entered | TransactionGateState::Released
                )
            })
            .await;
    }

    pub(crate) fn release(&self) {
        let mut state = crate::locks::lock_or_recover(&self.state);
        if *state == TransactionGateState::Released {
            return;
        }
        *state = TransactionGateState::Released;
        self.watch.send_replace(*state);
        self.changed.notify_all();
    }

    fn enter(&self) {
        let mut state = crate::locks::lock_or_recover(&self.state);
        if *state == TransactionGateState::Released {
            return;
        }
        if *state == TransactionGateState::Idle {
            *state = TransactionGateState::Entered;
            self.watch.send_replace(*state);
            self.changed.notify_all();
        }
        while *state != TransactionGateState::Released {
            state = self
                .changed
                .wait(state)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }
}

/// One-shot, per-store listing seam for the configured session entry. It pauses after
/// `read_dir` enumerated that entry and before its file type or metadata is read, letting a
/// test delete it through an independent store during the exact vanish window (`STR-ACC-16`).
#[cfg(test)]
pub(crate) struct ListingGate {
    session: SessionId,
    entered: tokio::sync::Semaphore,
    released: tokio::sync::Semaphore,
}

#[cfg(test)]
impl ListingGate {
    pub(crate) fn new(session: SessionId) -> Arc<Self> {
        Arc::new(Self {
            session,
            entered: tokio::sync::Semaphore::new(0),
            released: tokio::sync::Semaphore::new(0),
        })
    }

    async fn point(&self, entry: &tokio::fs::DirEntry) {
        if entry.file_name().as_os_str().to_str() != Some(self.session.0.as_str()) {
            return;
        }
        self.entered.add_permits(1);
        let permit = self
            .released
            .acquire()
            .await
            .expect("listing gate semaphore was closed");
        permit.forget();
    }

    pub(crate) async fn wait_entered(&self) {
        let permit = self
            .entered
            .acquire()
            .await
            .expect("listing gate semaphore was closed");
        permit.forget();
    }

    pub(crate) fn release(&self) {
        self.released.add_permits(1);
    }
}

#[cfg(test)]
mod in_flight_tests {
    use super::InFlightOperations;
    use std::future::Future;
    use std::pin::Pin;
    use std::time::Duration;

    /// Polls exactly once, so a wait that returns before the lease is idle fails
    /// deterministically without timing dependence.
    async fn assert_still_waiting<F: Future>(wait: &mut Pin<Box<F>>) {
        tokio::select! {
            biased;
            _ = &mut *wait => panic!("in-flight wait completed with guards still active"),
            _ = std::future::ready(()) => {}
        }
    }

    /// A wake that does not correspond to zero must not complete the wait; the final guard's
    /// drop must wake it even if an earlier drop's notification was already consumed
    /// (`STR-ACC-09`).
    #[tokio::test]
    async fn in_flight_wait_rechecks_count_and_wakes_on_last_guard() {
        let in_flight = InFlightOperations::new();
        let first = in_flight.begin();
        let second = in_flight.begin();
        let mut wait = Box::pin(in_flight.wait_idle());

        assert_still_waiting(&mut wait).await;
        drop(first);
        assert_still_waiting(&mut wait).await;
        drop(second);
        tokio::time::timeout(Duration::from_secs(10), wait)
            .await
            .expect("wait_idle must wake after the last guard drops");
    }

    /// Multiple guard drops can publish before the waiter is polled again; the accumulated
    /// change notification must still wake the final zero wait.
    #[tokio::test]
    async fn in_flight_wait_wakes_after_multiple_guards_drop_before_poll() {
        let in_flight = InFlightOperations::new();
        let first = in_flight.begin();
        let second = in_flight.begin();
        let mut wait = Box::pin(in_flight.wait_idle());

        assert_still_waiting(&mut wait).await;
        drop(first);
        drop(second);
        tokio::time::timeout(Duration::from_secs(10), wait)
            .await
            .expect("wait_idle must wake after all queued notifications");
    }
}
