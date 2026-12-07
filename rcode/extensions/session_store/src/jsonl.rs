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
//!         └── agents/<agent_id>.jsonl
//!
//! # Explicit data_dir:
//! <data_dir>/sessions/
//! ├── <session_id>.lock            # stable sibling lease lock; never unlinked
//! └── <session_id>/
//!     ├── meta.json
//!     └── agents/<agent_id>.jsonl
//! ```
//!
//! Every `(SessionId, AgentId)` owns one append-only file plus one async write lock, so
//! concurrent sessions and parallel subagents never interleave partial JSON lines
//! (`STR-API-03`, `STR-EXC-04`). Normal appends never rewrite existing records; retention
//! pruning is the only sanctioned rewrite and compacts through a unique same-directory
//! temporary file plus atomic rename. Forks atomically replace the target file with a
//! point-in-time snapshot of the source history.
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
    data_error, duplicate_session, prune_messages, released, released_lease, sort_sessions,
    unknown_session,
};
use crate::id;
use crate::locks::{shared_session_gate, KeyedLocks};
use crate::runtime::{HotSettings, JsonlLayout, StoreRuntime};
use rcode_core::{CoreError, CoreResult};
use rcode_protocol::{
    AgentId, DialogMessage, SessionId, SessionLease, SessionMeta,
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{watch, OwnedMutexGuard, RwLock};

/// Initial and maximum wait between non-blocking kernel-lock attempts (`STR-API-05`).
const LEASE_POLL_INITIAL: Duration = Duration::from_millis(1);
const LEASE_POLL_MAX: Duration = Duration::from_millis(25);

/// Durable JSONL `SessionStore` backend rooted at the layout resolved during `init`.
pub(crate) struct JsonlSessionStore {
    runtime: Arc<StoreRuntime>,
    layout: JsonlLayout,
    sessions_root: PathBuf,
    context_locks: KeyedLocks<ContextKey>,
    #[cfg(test)]
    test_gate: Option<Arc<TransactionGate>>,
    #[cfg(test)]
    test_list_gate: Option<Arc<ListingGate>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct ContextKey {
    session: SessionId,
    agent: AgentId,
}

fn lock_order(key: &ContextKey) -> (&str, &str) {
    (key.session.0.as_str(), key.agent.0.as_str())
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
        Ok(JsonlSessionLease::new(
            session_id.clone(),
            Arc::clone(self),
            Arc::new(JsonlLeaseHold {
                lock_file,
                _gate: gate,
                in_flight: InFlightOperations::new(),
            }),
        ))
    }

    /// Standalone acquisition used by `load_session`/`delete_session` and checkpoint capture:
    /// a missing session is the store's identity error (`PROTO-API-06`, `STR-API-06`).
    pub(crate) async fn existing_lease(
        self: &Arc<Self>,
        session_id: &SessionId,
    ) -> CoreResult<JsonlSessionLease> {
        let lease = self.acquire_lease(session_id).await?;
        let operation = lease.begin_operation().await?;
        let meta_path = self.meta_path(session_id);
        let exists = run_blocking(operation, move || -> CoreResult<bool> {
            session_exists_sync(&meta_path)
        })
        .await;
        match exists {
            Ok(true) => Ok(lease),
            Ok(false) => {
                let _ = lease.release().await;
                Err(unknown_session(session_id))
            }
            Err(error) => {
                let _ = lease.release().await;
                Err(error)
            }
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
        let operation = lease.begin_operation().await?;
        let meta_path = self.meta_path(&session_id);
        let agents_dir = self.agents_dir(&session_id);
        let fsync = self.runtime.hot().fsync_on_append;
        #[cfg(test)]
        let pause = self.test_pause();
        let result = run_blocking(operation, move || -> CoreResult<()> {
            if session_exists_sync(&meta_path)? {
                return Err(duplicate_session(&session_id));
            }
            std::fs::create_dir_all(&agents_dir)?;
            let encoded = serde_json::to_vec_pretty(&meta).map_err(|error| {
                data_error(format!("failed to encode session metadata: {error}"))
            })?;
            #[cfg(test)]
            let written = write_atomic_sync(&meta_path, &encoded, fsync, &pause);
            #[cfg(not(test))]
            let written = write_atomic_sync(&meta_path, &encoded, fsync);
            written
        })
        .await;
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
        let operation = lease.begin_operation().await?;
        let path = self.meta_path(session_id);
        let owned_session = session_id.clone();
        let result = run_blocking(operation, move || -> CoreResult<SessionMeta> {
            let encoded = std::fs::read(&path).map_err(|error| {
                if error.kind() == ErrorKind::NotFound {
                    unknown_session(&owned_session)
                } else {
                    error.into()
                }
            })?;
            serde_json::from_slice::<SessionMeta>(&encoded).map_err(|error| {
                data_error(format!("failed to decode {}: {error}", path.display()))
            })
        })
        .await;
        released(result, lease.release().await)
    }

    /// Atomically replaces only the stored metadata map under the internally acquired session
    /// lease (`STR-API-03`, `STR-API-05`).
    // Spec: STR-API-03, STR-API-05, STR-ACC-17
    pub(crate) async fn update_session_metadata(
        self: &Arc<Self>,
        session_id: &SessionId,
        metadata: BTreeMap<String, String>,
    ) -> CoreResult<SessionMeta> {
        let lease = self.existing_lease(session_id).await?;
        let operation = lease.begin_operation().await?;
        let path = self.meta_path(session_id);
        let owned_session = session_id.clone();
        let fsync = self.runtime.hot().fsync_on_append;
        #[cfg(test)]
        let pause = self.test_pause();
        let result = run_blocking(operation, move || -> CoreResult<SessionMeta> {
            let encoded = std::fs::read(&path).map_err(|error| {
                if error.kind() == ErrorKind::NotFound {
                    unknown_session(&owned_session)
                } else {
                    error.into()
                }
            })?;
            let mut meta = serde_json::from_slice::<SessionMeta>(&encoded).map_err(|error| {
                data_error(format!("failed to decode {}: {error}", path.display()))
            })?;
            meta.metadata = metadata;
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

    /// Standalone delete under the internally acquired lease; removing only
    /// `<sessions_root>/<session_id>/` never touches the sibling lock file (`STR-API-05`,
    /// `STR-ACC-08`). Deleting an unknown session is a no-op.
    pub(crate) async fn delete_session(
        self: &Arc<Self>,
        session_id: &SessionId,
    ) -> CoreResult<()> {
        let lease = self.acquire_lease(session_id).await?;
        let operation = lease.begin_operation().await?;
        let session_root = self.layout.session_root(session_id);
        #[cfg(test)]
        let pause = self.test_pause();
        let result = run_blocking(operation, move || -> CoreResult<()> {
            #[cfg(test)]
            pause.point();
            match std::fs::remove_dir_all(&session_root) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
                Err(error) => Err(error.into()),
            }
        })
        .await;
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
/// Agents and files are sorted ascending by `AgentId` / `relative_path`; the byte lengths and
/// SHA-256 digests cover the exact on-disk bytes read under the lease.
// Spec: STR-API-06
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct CapturedJsonlSession {
    pub(crate) meta: SessionMeta,
    pub(crate) agents: Vec<CapturedJsonlAgent>,
    pub(crate) files: Vec<CapturedJsonlFile>,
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
    state: RwLock<JsonlLeaseState>,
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
            state: RwLock::new(JsonlLeaseState { released: false, hold: Some(hold) }),
        }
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
        ContextKey { session: self.session_id.clone(), agent: agent_id.clone() }
    }

    /// Reads and fingerprints the complete authoritative session state under this lease
    /// (`STR-API-06`). Read-only: no metadata, history, or lock file content is modified.
    // Spec: STR-API-06
    pub(crate) async fn capture_checkpoint(&self) -> CoreResult<CapturedJsonlSession> {
        let operation = self.begin_operation().await?;
        let session_id = self.session_id.clone();
        let meta_path = self.store.meta_path(&session_id);
        let agents_dir = self.store.agents_dir(&session_id);
        run_blocking(operation, move || {
            capture_checkpoint_sync(&session_id, &meta_path, &agents_dir)
        })
        .await
    }
}

#[async_trait::async_trait]
impl SessionLease for JsonlSessionLease {
    fn session_id(&self) -> &SessionId {
        &self.session_id
    }

    async fn append_message(&self, agent_id: &AgentId, message: DialogMessage) -> CoreResult<()> {
        let operation = self.begin_operation().await?;
        id::validate_agent_id(agent_id)?;
        let store = Arc::clone(&self.store);
        let key = self.context_key(agent_id);
        let context_lock = store.context_locks.lock(&key);
        let context_guard = context_lock.lock_owned().await;

        let agents_dir = store.agents_dir(&self.session_id);
        let path = store.agent_path(&self.session_id, agent_id);
        let encoded = serialize_messages(std::slice::from_ref(&message))?;
        let hot = store.runtime.hot();
        #[cfg(test)]
        let pause = store.test_pause();

        // One blocking transaction owns the fresh handle, its flush/fsync, and any retention
        // rewrite, so no writer can survive a lease gap or a rename performed while no lease
        // is held (`STR-API-05`, `STR-ACC-10`).
        run_blocking(operation, move || {
            let _context_guard = context_guard;
            #[cfg(test)]
            let appended = append_message_sync(&path, &agents_dir, &encoded, hot, &pause);
            #[cfg(not(test))]
            let appended = append_message_sync(&path, &agents_dir, &encoded, hot);
            appended
        })
        .await
    }

    async fn load_messages(&self, agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
        let operation = self.begin_operation().await?;
        id::validate_agent_id(agent_id)?;
        let store = Arc::clone(&self.store);
        let key = self.context_key(agent_id);
        let context_lock = store.context_locks.lock(&key);
        let context_guard = context_lock.lock_owned().await;
        let path = store.agent_path(&self.session_id, agent_id);

        run_blocking(operation, move || {
            let _context_guard = context_guard;
            read_messages_sync(&path)
        })
        .await
    }

    async fn fork_messages(
        &self,
        source_agent: &AgentId,
        target_agent: &AgentId,
    ) -> CoreResult<()> {
        let operation = self.begin_operation().await?;
        id::validate_agent_id(source_agent)?;
        id::validate_agent_id(target_agent)?;
        let store = Arc::clone(&self.store);
        let source_key = self.context_key(source_agent);
        let target_key = self.context_key(target_agent);
        if source_key == target_key {
            return Ok(());
        }
        let source_lock = store.context_locks.lock(&source_key);
        let target_lock = store.context_locks.lock(&target_key);
        let source_path = store.agent_path(&self.session_id, source_agent);
        let target_path = store.agent_path(&self.session_id, target_agent);
        let fsync = store.runtime.hot().fsync_on_append;
        #[cfg(test)]
        let pause = store.test_pause();

        // Acquire both context locks in a deterministic key order so two opposite forks can
        // never deadlock; the source read then happens under the same locks as the replace.
        if lock_order(&source_key) < lock_order(&target_key) {
            let source_guard = source_lock.lock_owned().await;
            let target_guard = target_lock.lock_owned().await;
            run_blocking(operation, move || {
                let _source_guard = source_guard;
                let _target_guard = target_guard;
                #[cfg(test)]
                let replaced =
                    replace_history_sync(&source_path, &target_path, fsync, &pause);
                #[cfg(not(test))]
                let replaced = replace_history_sync(&source_path, &target_path, fsync);
                replaced
            })
            .await
        } else {
            let target_guard = target_lock.lock_owned().await;
            let source_guard = source_lock.lock_owned().await;
            run_blocking(operation, move || {
                let _target_guard = target_guard;
                let _source_guard = source_guard;
                #[cfg(test)]
                let replaced =
                    replace_history_sync(&source_path, &target_path, fsync, &pause);
                #[cfg(not(test))]
                let replaced = replace_history_sync(&source_path, &target_path, fsync);
                replaced
            })
            .await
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

/// Synchronous existence probe for one session's committed metadata.
fn session_exists_sync(meta_path: &Path) -> CoreResult<bool> {
    match std::fs::metadata(meta_path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn read_messages_sync(path: &Path) -> CoreResult<Vec<DialogMessage>> {
    let encoded = match std::fs::read(path) {
        Ok(encoded) => encoded,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error.into()),
    };
    decode_messages(&encoded, path)
}

/// Reads the exact durable session state under the held lease (`STR-API-06`).
///
/// The managed set is `meta.json` plus every valid `agents/<agent_id>.jsonl` entry. Other
/// entries under `agents/` are not part of the managed namespace and are ignored. Every
/// captured file is fingerprinted over the exact bytes parsed here; corrupt history is an
/// error and is never repaired.
fn capture_checkpoint_sync(
    session_id: &SessionId,
    meta_path: &Path,
    agents_dir: &Path,
) -> CoreResult<CapturedJsonlSession> {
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
    let mut files = vec![checkpoint_file("meta.json".to_string(), &meta_bytes)];
    match std::fs::read_dir(agents_dir) {
        Ok(entries) => {
            for entry in entries {
                let entry = entry?;
                let file_name = entry.file_name();
                let Some(file_name) = file_name.to_str() else {
                    continue;
                };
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
                let encoded = std::fs::read(&path).map_err(|error| {
                    data_error(format!("failed to read {}: {error}", path.display()))
                })?;
                let messages = decode_messages(&encoded, &path)?;
                files.push(checkpoint_file(
                    format!("agents/{agent_name}.jsonl"),
                    &encoded,
                ));
                agents.push(CapturedJsonlAgent { agent_id, messages });
            }
        }
        Err(error) if error.kind() == ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    agents.sort_by(|left, right| left.agent_id.0.cmp(&right.agent_id.0));
    files.sort_by(|left, right| left.relative_path.cmp(&right.relative_path));
    Ok(CapturedJsonlSession { meta, agents, files })
}

fn checkpoint_file(relative_path: String, bytes: &[u8]) -> CapturedJsonlFile {
    let sha256: [u8; 32] = Sha256::digest(bytes).into();
    CapturedJsonlFile { relative_path, byte_len: bytes.len() as u64, sha256 }
}

/// Complete synchronous append transaction: boundary validation, fresh handle, separator,
/// record, flush/fsync, and optional retention compaction.
fn append_message_sync(
    path: &Path,
    agents_dir: &Path,
    encoded: &[u8],
    hot: HotSettings,
    #[cfg(test)] pause: &TestPause,
) -> CoreResult<()> {
    std::fs::create_dir_all(agents_dir)?;
    let needs_separator = append_boundary_sync(path)?;
    let mut writer =
        std::fs::OpenOptions::new().create(true).append(true).open(path)?;
    if needs_separator {
        writer.write_all(b"\n")?;
    }
    writer.write_all(encoded)?;
    #[cfg(test)]
    pause.point();
    writer.flush()?;
    if hot.fsync_on_append {
        writer.sync_data()?;
    }
    drop(writer);

    if let Some(max_messages) = hot.max_messages_per_context {
        let mut messages = read_messages_sync(path)?;
        if prune_messages(&mut messages, Some(max_messages)) {
            let encoded = serialize_messages(&messages)?;
            #[cfg(test)]
            write_atomic_sync(path, &encoded, hot.fsync_on_append, pause)?;
            #[cfg(not(test))]
            write_atomic_sync(path, &encoded, hot.fsync_on_append)?;
        }
    }
    Ok(())
}

/// Complete synchronous point-in-time history replace used by `fork_messages`.
fn replace_history_sync(
    source_path: &Path,
    target_path: &Path,
    fsync: bool,
    #[cfg(test)] pause: &TestPause,
) -> CoreResult<()> {
    let messages = read_messages_sync(source_path)?;
    if let Some(parent) = target_path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let encoded = serialize_messages(&messages)?;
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

/// Same-directory temporary path unique to one rewrite (`STR-API-02` compaction rule).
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
/// the original untouched (`STR-API-02` compaction rule).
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
}

#[cfg(test)]
impl TransactionGate {
    pub(crate) fn new() -> Self {
        let (watch, _) = watch::channel(TransactionGateState::Idle);
        Self {
            state: std::sync::Mutex::new(TransactionGateState::Idle),
            changed: std::sync::Condvar::new(),
            watch,
        }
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
