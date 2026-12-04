//! Real file-backed checkpoint backend: stable namespace lock, staged generations,
//! atomic publication, fail-closed newest restore, and retention.
//!
//! Spec: CSP-API-01, CSP-API-03, CSP-API-04, CSP-API-05, CSP-API-06, CSP-API-07,
//! CSP-API-08, CSP-INV-01..09

mod clock;
mod fs;
mod home;
mod manifest;
mod namespace;
#[cfg(test)]
mod tests;

pub use clock::{CheckpointClock, SystemCheckpointClock};
pub use fs::{
    CheckpointFile, CheckpointFs, FsEntryKind, FsMetadata, StdCheckpointFs,
};
pub use home::{HomeDir, ProcessHomeDir};
pub use namespace::CheckpointNamespace;

use crate::config::CheckpointConfig;
use async_trait::async_trait;
use manifest::{Manifest, ManifestParticipant, MANIFEST_FILE, MANIFEST_FORMAT, PAYLOADS_DIR};
use rcode_core::{
    CheckpointBackend, CheckpointData, CheckpointStaging, CoreError, CoreResult,
    ParticipantSnapshot, CHECKPOINT_FORMAT_VERSION,
};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fmt;
use std::io;
use std::path::{Component, Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::watch;
use tokio::time::Instant;

const DEFAULT_DIRECTORY: &str = "~/.rcode/checkpoints";
const STAGING_PREFIX: &str = ".staging-";
const LOCK_FILE: &str = "lock";
const GENERATIONS_DIR: &str = "generations";
const DIRECTORY_MODE: u32 = 0o700;
const FILE_MODE: u32 = 0o600;

static NEXT_STAGING_ID: AtomicU64 = AtomicU64::new(0);

/// File-backed checkpoint backend; constructed explicitly by `CheckpointSupport` or tests.
///
/// Spec: CSP-API-04, CSP-API-08
pub struct FileCheckpointBackend {
    inner: Arc<BackendInner>,
}

impl fmt::Debug for FileCheckpointBackend {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.debug_struct("FileCheckpointBackend").finish_non_exhaustive()
    }
}

struct LockLease {
    file: std::fs::File,
}

impl LockLease {
    fn unlock(&self) -> io::Result<()> {
        self.file.unlock()
    }
}

struct BackendInner {
    namespace_dir: PathBuf,
    generations_dir: PathBuf,
    fs: Arc<dyn CheckpointFs>,
    clock: Arc<dyn CheckpointClock>,
    retention: Arc<dyn Fn() -> CoreResult<usize> + Send + Sync>,
    lease: Arc<LockLease>,
    state: Mutex<Lifecycle>,
    // CSP-API-04: an owned permit serializes committed-generation reads with commit and
    // retention pruning. CSP-INV-03: the seal is rechecked after waiting for this permit.
    read_commit_lock: Arc<tokio::sync::Mutex<()>>,
    progress_tx: watch::Sender<u64>,
    progress_rx: watch::Receiver<u64>,
}

struct Lifecycle {
    sealed: bool,
    active_workers: usize,
    slot_busy: bool,
    unlock: UnlockPhase,
}

impl Default for Lifecycle {
    fn default() -> Self {
        Self {
            sealed: false,
            active_workers: 0,
            slot_busy: false,
            unlock: UnlockPhase::Pending,
        }
    }
}

#[derive(Clone)]
enum UnlockPhase {
    Pending,
    Running,
    Done(ReleaseOutcome),
}

#[derive(Clone)]
enum ReleaseOutcome {
    Ok,
    Failed { kind: io::ErrorKind, message: String },
}

impl ReleaseOutcome {
    fn into_result(self) -> CoreResult<()> {
        match self {
            Self::Ok => Ok(()),
            Self::Failed { kind, message } => Err(CoreError::Io(io::Error::new(kind, message))),
        }
    }
}

/// Tracks one admitted blocking transaction; dropping it wakes `release_lock`.
struct WorkerGuard {
    inner: Arc<BackendInner>,
}

impl Drop for WorkerGuard {
    fn drop(&mut self) {
        self.inner.worker_exited();
    }
}

/// The single staging slot, retained until its worker exits or its handle is consumed.
struct SlotPermit {
    inner: Arc<BackendInner>,
}

impl Drop for SlotPermit {
    fn drop(&mut self) {
        self.inner.release_slot();
    }
}

/// Sets the cooperative cancellation flag when a `stage` future is dropped.
struct CancelOnDrop {
    flag: Arc<AtomicBool>,
}

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.flag.store(true, Ordering::SeqCst);
    }
}

struct FileStaging {
    inner: Arc<BackendInner>,
    staging_dir: PathBuf,
    generation: u64,
    deadline: Option<Instant>,
    retention: usize,
    slot: Option<SlotPermit>,
}

impl Drop for FileStaging {
    fn drop(&mut self) {
        // Idle handle drop is strictly local: no filesystem I/O and no spawned task.
        drop(self.slot.take());
    }
}

impl FileCheckpointBackend {
    /// Production constructor used by `CheckpointSupport::init`; samples hot retention from the
    /// current effective `"checkpoint"` section at each `stage` start.
    ///
    /// Spec: CSP-API-04
    pub async fn open_default(
        namespace: CheckpointNamespace,
        config_store: rcode_core::ConfigStore,
    ) -> CoreResult<Self> {
        let config: CheckpointConfig =
            config_store.current().section_or_default("checkpoint")?;
        let store = config_store;
        let retention: Arc<dyn Fn() -> CoreResult<usize> + Send + Sync> =
            Arc::new(move || -> CoreResult<usize> {
                let config: CheckpointConfig =
                    store.current().section_or_default("checkpoint")?;
                Ok(config.retention)
            });
        Self::open(
            namespace,
            config,
            retention,
            Arc::new(ProcessHomeDir),
            Arc::new(StdCheckpointFs),
            Arc::new(SystemCheckpointClock),
        )
        .await
    }

    /// Testable constructor with injected retention, home, filesystem, and clock.
    ///
    /// Spec: CSP-API-04, CSP-API-08
    #[doc(hidden)]
    pub async fn open(
        namespace: CheckpointNamespace,
        config: CheckpointConfig,
        retention: Arc<dyn Fn() -> CoreResult<usize> + Send + Sync>,
        home: Arc<dyn HomeDir>,
        fs: Arc<dyn CheckpointFs>,
        clock: Arc<dyn CheckpointClock>,
    ) -> CoreResult<Self> {
        let root = resolve_checkpoint_root(&config.directory, home.as_ref())?;
        if config.retention < 1 {
            return Err(CoreError::Config(
                "checkpoint.retention must be at least 1".to_string(),
            ));
        }
        let namespace_dir = root.join(namespace.as_str());
        let startup_root = root;
        let startup_fs = Arc::clone(&fs);
        let started = tokio::task::spawn_blocking(move || {
            startup_open(startup_root, namespace_dir, startup_fs, clock, retention)
        })
        .await;
        match started {
            Ok(result) => result,
            Err(_) => Err(worker_failed()),
        }
    }

    /// Atomically seals admission, waits for all tracked blocking workers, then unlocks once.
    /// Idempotent, concurrent-safe, and resumable after cancellation.
    ///
    /// Spec: CSP-API-03, CSP-API-04, CSP-INV-03
    pub async fn release_lock(&self) -> CoreResult<()> {
        {
            let mut state = self.inner.lock();
            state.sealed = true;
        }
        self.inner.bump();
        let mut progress = self.inner.progress_rx.clone();
        loop {
            enum Step {
                Return(ReleaseOutcome),
                Wait,
                Start,
            }
            let step = {
                let mut state = self.inner.lock();
                let phase = state.unlock.clone();
                match phase {
                    UnlockPhase::Done(outcome) => Step::Return(outcome),
                    UnlockPhase::Running => Step::Wait,
                    UnlockPhase::Pending if state.active_workers == 0 => {
                        state.unlock = UnlockPhase::Running;
                        Step::Start
                    }
                    UnlockPhase::Pending => Step::Wait,
                }
            };
            match step {
                Step::Return(outcome) => return outcome.into_result(),
                Step::Start => {
                    let inner = Arc::clone(&self.inner);
                    // The blocking transaction records its own outcome, so cancelling the
                    // caller cannot lose the one final unlock or its result.
                    let _ = tokio::task::spawn_blocking(move || {
                        let outcome = match inner.lease.unlock() {
                            Ok(()) => ReleaseOutcome::Ok,
                            Err(error) => ReleaseOutcome::Failed {
                                kind: error.kind(),
                                message: error.to_string(),
                            },
                        };
                        inner.finish_unlock(outcome);
                    });
                }
                Step::Wait => {
                    if progress.changed().await.is_err() {
                        return Err(CoreError::Checkpoint(
                            "checkpoint release state is unavailable".to_string(),
                        ));
                    }
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn sealed_for_test(&self) -> bool {
        self.inner.is_sealed()
    }

    #[cfg(test)]
    pub(crate) async fn wait_until_sealed_for_test(&self) {
        let mut progress = self.inner.progress_rx.clone();
        loop {
            if self.inner.is_sealed() {
                return;
            }
            if progress.changed().await.is_err() {
                return;
            }
        }
    }

    fn sample_retention(&self) -> CoreResult<usize> {
        let retention = (self.inner.retention)()?;
        if retention < 1 {
            return Err(CoreError::Config(
                "checkpoint.retention must be at least 1".to_string(),
            ));
        }
        Ok(retention)
    }
}

#[async_trait]
impl CheckpointBackend for FileCheckpointBackend {
    async fn load_latest(&self) -> CoreResult<Option<CheckpointData>> {
        if self.inner.is_sealed() {
            return Err(closed_error());
        }
        let permit = Arc::clone(&self.inner.read_commit_lock).lock_owned().await;
        // CSP-API-04 / CSP-INV-03: re-check the seal after waiting for the permit. There is
        // no await between this admission and moving the permit and guard into the blocking
        // transaction, which keeps the read serialized through every validation step.
        let guard = self.inner.begin_operation()?;
        let inner = Arc::clone(&self.inner);
        let result = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            // Declared after the guard so the permit drops before `worker_exited`.
            let _permit = permit;
            load_latest_transaction(inner.as_ref())
        })
        .await;
        match result {
            Ok(result) => result,
            Err(_) => Err(worker_failed()),
        }
    }

    async fn stage(
        &self,
        data: CheckpointData,
        expected_participants: &[String],
        deadline: Option<Instant>,
    ) -> CoreResult<Box<dyn CheckpointStaging>> {
        validate_staged_data(&data, expected_participants)?;
        if self.inner.deadline_elapsed(deadline) {
            return Err(deadline_error());
        }
        let (guard, slot) = self.inner.begin_stage()?;
        let retention = self.sample_retention()?;
        let cancel = Arc::new(AtomicBool::new(false));
        let cancel_for_worker = Arc::clone(&cancel);
        let inner = Arc::clone(&self.inner);
        let prepared = tokio::task::spawn_blocking(move || {
            prepare_transaction(&inner, data, deadline, retention, &cancel_for_worker, guard, slot)
        });
        let cancel_guard = CancelOnDrop { flag: Arc::clone(&cancel) };
        let result = prepared.await;
        drop(cancel_guard);
        match result {
            Ok(result) => result,
            Err(_) => Err(worker_failed()),
        }
    }
}

#[async_trait]
impl CheckpointStaging for FileStaging {
    async fn commit(mut self: Box<Self>) -> CoreResult<u64> {
        let inner = Arc::clone(&self.inner);
        if inner.is_sealed() {
            return Err(closed_error());
        }
        let permit = Arc::clone(&inner.read_commit_lock).lock_owned().await;
        // CSP-API-04 / CSP-INV-03: admission before the seal starts the commit; afterwards it
        // must run to completion. Re-check the seal after waiting for the permit, with no
        // await between admission and moving the permit, slot, and guard into the blocking
        // transaction. CSP-INV-04: the final deadline check runs inside that transaction,
        // before the rename; a commit waiting here past the deadline therefore publishes
        // nothing.
        let guard = match inner.begin_operation() {
            Ok(guard) => guard,
            Err(error) => return Err(error),
        };
        let slot = self.slot.take();
        let staging_dir = std::mem::take(&mut self.staging_dir);
        let generation = self.generation;
        let deadline = self.deadline;
        let retention = self.retention;
        let result = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let _slot = slot;
            // Declared after the guard and slot so the permit drops first.
            let _permit = permit;
            commit_transaction(&inner, staging_dir, generation, deadline, retention)
        })
        .await;
        match result {
            Ok(result) => result,
            Err(_) => Err(worker_failed()),
        }
    }

    async fn abort(mut self: Box<Self>) -> CoreResult<()> {
        let inner = Arc::clone(&self.inner);
        if inner.is_sealed() {
            drop(self.slot.take());
            return Ok(());
        }
        let guard = match inner.begin_operation() {
            Ok(guard) => guard,
            Err(_) => {
                // The seal won the race: no filesystem I/O for a post-seal abort.
                drop(self.slot.take());
                return Ok(());
            }
        };
        let slot = self.slot.take();
        let staging_dir = std::mem::take(&mut self.staging_dir);
        let _ = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            let _slot = slot;
            remove_dir_best_effort(inner.fs.as_ref(), &staging_dir);
        })
        .await;
        Ok(())
    }
}

impl BackendInner {
    fn lock(&self) -> MutexGuard<'_, Lifecycle> {
        self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn is_sealed(&self) -> bool {
        self.lock().sealed
    }

    fn bump(&self) {
        self.progress_tx
            .send_modify(|version| *version = (*version).wrapping_add(1));
    }

    fn begin_operation(self: &Arc<Self>) -> CoreResult<WorkerGuard> {
        let mut state = self.lock();
        if state.sealed {
            return Err(closed_error());
        }
        state.active_workers += 1;
        drop(state);
        Ok(WorkerGuard { inner: Arc::clone(self) })
    }

    fn begin_stage(self: &Arc<Self>) -> CoreResult<(WorkerGuard, SlotPermit)> {
        let mut state = self.lock();
        if state.sealed {
            return Err(closed_error());
        }
        if state.slot_busy {
            return Err(CoreError::Checkpoint("checkpoint staging slot is busy".to_string()));
        }
        state.active_workers += 1;
        state.slot_busy = true;
        drop(state);
        Ok((WorkerGuard { inner: Arc::clone(self) }, SlotPermit { inner: Arc::clone(self) }))
    }

    fn worker_exited(&self) {
        {
            let mut state = self.lock();
            state.active_workers = state.active_workers.saturating_sub(1);
        }
        self.bump();
    }

    fn release_slot(&self) {
        {
            let mut state = self.lock();
            state.slot_busy = false;
        }
        self.bump();
    }

    fn finish_unlock(&self, outcome: ReleaseOutcome) {
        {
            let mut state = self.lock();
            state.unlock = UnlockPhase::Done(outcome);
        }
        self.bump();
    }

    fn deadline_elapsed(&self, deadline: Option<Instant>) -> bool {
        deadline.is_some_and(|deadline| self.clock.now() >= deadline)
    }

    fn validate_namespace_layout(&self) -> CoreResult<()> {
        let mut has_lock = false;
        let mut has_generations = false;
        for name in self.fs.read_dir(&self.namespace_dir)? {
            match name.as_str() {
                LOCK_FILE => has_lock = true,
                GENERATIONS_DIR => has_generations = true,
                _ => {
                    return Err(CoreError::Checkpoint(
                        "checkpoint namespace contains an unknown entry".to_string(),
                    ))
                }
            }
        }
        if !has_lock || !has_generations {
            return Err(CoreError::Checkpoint(
                "checkpoint namespace layout is invalid".to_string(),
            ));
        }
        if !self.fs.metadata(&self.namespace_dir.join(LOCK_FILE))?.is_file() {
            return Err(CoreError::Checkpoint(
                "checkpoint namespace lock is not a regular file".to_string(),
            ));
        }
        if !self.fs.metadata(&self.generations_dir)?.is_dir() {
            return Err(CoreError::Checkpoint(
                "checkpoint generations path is not a directory".to_string(),
            ));
        }
        Ok(())
    }

    fn generation_directories(&self) -> CoreResult<Vec<(u64, PathBuf)>> {
        let mut generations = Vec::new();
        for name in self.fs.read_dir(&self.generations_dir)? {
            if name.starts_with(STAGING_PREFIX) {
                continue;
            }
            let id = parse_generation_name(&name).ok_or_else(|| {
                CoreError::Checkpoint(
                    "checkpoint generation directory name is malformed".to_string(),
                )
            })?;
            let path = self.generations_dir.join(name);
            if !self.fs.metadata(&path)?.is_dir() {
                return Err(CoreError::Checkpoint(
                    "checkpoint generation entry is not a directory".to_string(),
                ));
            }
            generations.push((id, path));
        }
        generations.sort_by_key(|(id, _)| *id);
        Ok(generations)
    }

    fn next_generation(&self) -> CoreResult<u64> {
        let highest = self
            .generation_directories()?
            .into_iter()
            .map(|(id, _)| id)
            .max()
            .unwrap_or(0);
        highest.checked_add(1).ok_or_else(|| {
            CoreError::Checkpoint("checkpoint generation ID space is exhausted".to_string())
        })
    }
}

fn startup_open(
    checkpoint_root: PathBuf,
    namespace_dir: PathBuf,
    fs: Arc<dyn CheckpointFs>,
    clock: Arc<dyn CheckpointClock>,
    retention: Arc<dyn Fn() -> CoreResult<usize> + Send + Sync>,
) -> CoreResult<FileCheckpointBackend> {
    // The configured root is user-owned and may use the process default; only the namespace
    // and generation directories are forced owner-only on Unix (`CSP-API-08`, `CSP-ACC-12`).
    std::fs::create_dir_all(&checkpoint_root)?;
    let generations_dir = namespace_dir.join(GENERATIONS_DIR);
    fs.create_dir_all(&namespace_dir, DIRECTORY_MODE)?;
    fs.create_dir_all(&generations_dir, DIRECTORY_MODE)?;

    let lock_path = namespace_dir.join(LOCK_FILE);
    match std::fs::symlink_metadata(&lock_path) {
        Ok(metadata) if !metadata.file_type().is_file() => {
            return Err(CoreError::Checkpoint(
                "checkpoint namespace lock is not a regular file".to_string(),
            ))
        }
        Ok(_) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(CoreError::Io(error)),
    }
    let file = open_lock_file(&lock_path)?;
    match file.try_lock() {
        Ok(()) => {}
        Err(std::fs::TryLockError::WouldBlock) => {
            return Err(CoreError::Checkpoint(
                "checkpoint namespace is already locked".to_string(),
            ))
        }
        Err(std::fs::TryLockError::Error(error)) => return Err(CoreError::Io(error)),
        #[allow(unreachable_patterns)]
        Err(_) => {
            return Err(CoreError::Checkpoint(
                "checkpoint namespace lock could not be acquired".to_string(),
            ))
        }
    }

    cleanup_staging(fs.as_ref(), &generations_dir);

    let (progress_tx, progress_rx) = watch::channel(0u64);
    let inner = BackendInner {
        namespace_dir,
        generations_dir,
        fs,
        clock,
        retention,
        lease: Arc::new(LockLease { file }),
        state: Mutex::new(Lifecycle::default()),
        read_commit_lock: Arc::new(tokio::sync::Mutex::new(())),
        progress_tx,
        progress_rx,
    };
    Ok(FileCheckpointBackend { inner: Arc::new(inner) })
}

fn open_lock_file(path: &Path) -> io::Result<std::fs::File> {
    let mut options = std::fs::OpenOptions::new();
    options.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(FILE_MODE);
    }
    options.open(path)
}

fn cleanup_staging(fs: &dyn CheckpointFs, generations_dir: &Path) {
    let entries = match fs.read_dir(generations_dir) {
        Ok(entries) => entries,
        Err(_) => {
            tracing::warn!("unable to inspect checkpoint staging leftovers");
            return;
        }
    };
    for name in entries {
        if !name.starts_with(STAGING_PREFIX) {
            continue;
        }
        let path = generations_dir.join(name);
        match fs.metadata(&path) {
            Ok(metadata) if metadata.is_dir() => {
                if fs.remove_dir_all(&path).is_err() {
                    tracing::warn!("failed to remove a checkpoint staging leftover");
                }
            }
            Ok(_) => {
                tracing::warn!("ignoring a non-directory checkpoint staging leftover");
            }
            Err(_) => {
                tracing::warn!("unable to inspect a checkpoint staging leftover");
            }
        }
    }
}

fn prepare_transaction(
    inner: &Arc<BackendInner>,
    data: CheckpointData,
    deadline: Option<Instant>,
    retention: usize,
    cancel: &AtomicBool,
    _guard: WorkerGuard,
    slot: SlotPermit,
) -> CoreResult<Box<dyn CheckpointStaging>> {
    check_stop(inner.as_ref(), cancel, deadline)?;
    inner.validate_namespace_layout()?;
    let generation = inner.next_generation()?;
    check_stop(inner.as_ref(), cancel, deadline)?;

    let staging_name =
        format!("{STAGING_PREFIX}{}-{}", std::process::id(), next_staging_counter());
    let staging_dir = inner.generations_dir.join(&staging_name);
    let payloads_dir = staging_dir.join(PAYLOADS_DIR);
    let mut created = false;
    let outcome = (|| -> CoreResult<()> {
        inner.fs.create_dir(&staging_dir, DIRECTORY_MODE)?;
        created = true;
        check_stop(inner.as_ref(), cancel, deadline)?;
        inner.fs.create_dir(&payloads_dir, DIRECTORY_MODE)?;

        let mut manifest_participants = Vec::with_capacity(data.participants.len());
        for participant in data.participants {
            check_stop(inner.as_ref(), cancel, deadline)?;
            let payload = participant.payload;
            let length = u64::try_from(payload.len()).unwrap_or(u64::MAX);
            let sha256 = digest_hex(&payload);
            let payload_path = payloads_dir.join(format!("{}.bin", participant.participant_id));
            let mut file = inner.fs.create_new(&payload_path, FILE_MODE)?;
            file.write_all(&payload)?;
            file.sync_all()?;
            manifest_participants.push(ManifestParticipant {
                id: participant.participant_id,
                schema_version: participant.schema_version,
                length,
                sha256,
            });
        }

        check_stop(inner.as_ref(), cancel, deadline)?;
        let manifest = Manifest {
            format: MANIFEST_FORMAT,
            generation,
            created_at_ms: inner.clock.unix_ms(),
            participants: manifest_participants,
        };
        let manifest_bytes = manifest.encode()?;
        let mut manifest_file =
            inner.fs.create_new(&staging_dir.join(MANIFEST_FILE), FILE_MODE)?;
        manifest_file.write_all(&manifest_bytes)?;
        manifest_file.sync_all()?;

        check_stop(inner.as_ref(), cancel, deadline)?;
        inner.fs.sync_dir(&staging_dir)?;
        inner.fs.sync_dir(&inner.generations_dir)?;
        if inner.deadline_elapsed(deadline) {
            return Err(deadline_error());
        }
        check_stop(inner.as_ref(), cancel, deadline)
    })();

    match outcome {
        Ok(()) => Ok(Box::new(FileStaging {
            inner: Arc::clone(inner),
            staging_dir,
            generation,
            deadline,
            retention,
            slot: Some(slot),
        })),
        Err(error) => {
            if created {
                remove_dir_best_effort(inner.fs.as_ref(), &staging_dir);
            }
            Err(error)
        }
    }
}

fn commit_transaction(
    inner: &BackendInner,
    staging_dir: PathBuf,
    generation: u64,
    deadline: Option<Instant>,
    retention: usize,
) -> CoreResult<u64> {
    if inner.deadline_elapsed(deadline) {
        remove_dir_best_effort(inner.fs.as_ref(), &staging_dir);
        return Err(deadline_error());
    }
    let target = inner.generations_dir.join(format_generation_name(generation));
    if let Err(error) = inner.fs.rename(&staging_dir, &target) {
        // Before the rename nothing was published; the previous generation is authoritative.
        remove_dir_best_effort(inner.fs.as_ref(), &staging_dir);
        return Err(CoreError::Io(error));
    }
    // After a successful rename the generation is authoritative; maintenance is best effort.
    if let Err(error) = inner.fs.sync_dir(&inner.generations_dir) {
        tracing::warn!(
            reason = ?error.kind(),
            "checkpoint generation directory sync failed after commit"
        );
    }
    prune_retention(inner, retention);
    Ok(generation)
}

fn prune_retention(inner: &BackendInner, retention: usize) {
    let generations = match inner.generation_directories() {
        Ok(generations) => generations,
        Err(_) => {
            tracing::warn!("unable to enumerate checkpoint generations for retention");
            return;
        }
    };
    if generations.len() <= retention {
        return;
    }
    let remove_count = generations.len() - retention;
    for (_, path) in generations.into_iter().take(remove_count) {
        if let Err(error) = inner.fs.remove_dir_all(&path) {
            tracing::warn!(
                reason = ?error.kind(),
                "failed to prune a checkpoint generation"
            );
        }
    }
}

fn load_latest_transaction(inner: &BackendInner) -> CoreResult<Option<CheckpointData>> {
    inner.validate_namespace_layout()?;
    let mut generations = inner.generation_directories()?;
    let Some((generation, generation_dir)) = generations.pop() else {
        return Ok(None);
    };
    load_generation(inner, generation, &generation_dir).map(Some)
}

fn load_generation(
    inner: &BackendInner,
    generation: u64,
    generation_dir: &Path,
) -> CoreResult<CheckpointData> {
    let fs = inner.fs.as_ref();
    if !fs.metadata(generation_dir)?.is_dir() {
        return Err(CoreError::Checkpoint(format!(
            "checkpoint generation {generation} is not a directory"
        )));
    }
    let mut has_manifest = false;
    let mut has_payloads = false;
    for name in fs.read_dir(generation_dir)? {
        match name.as_str() {
            MANIFEST_FILE => {
                has_manifest = true;
                if !fs.metadata(&generation_dir.join(MANIFEST_FILE))?.is_file() {
                    return Err(CoreError::Checkpoint(format!(
                        "checkpoint generation {generation} manifest is not a regular file"
                    )));
                }
            }
            PAYLOADS_DIR => {
                has_payloads = true;
                if !fs.metadata(&generation_dir.join(PAYLOADS_DIR))?.is_dir() {
                    return Err(CoreError::Checkpoint(format!(
                        "checkpoint generation {generation} payloads path is not a directory"
                    )));
                }
            }
            _ => {
                return Err(CoreError::Checkpoint(format!(
                    "checkpoint generation {generation} contains an unknown entry"
                )))
            }
        }
    }
    if !has_manifest {
        return Err(CoreError::Checkpoint(format!(
            "checkpoint generation {generation} is missing its manifest"
        )));
    }
    if !has_payloads {
        return Err(CoreError::Checkpoint(format!(
            "checkpoint generation {generation} is missing its payloads directory"
        )));
    }

    let manifest_bytes = fs.read(&generation_dir.join(MANIFEST_FILE))?;
    let manifest = Manifest::decode(&manifest_bytes)?;
    validate_manifest(&manifest, generation)?;

    let payloads_dir = generation_dir.join(PAYLOADS_DIR);
    let mut expected_names = BTreeSet::new();
    for participant in &manifest.participants {
        expected_names.insert(format!("{}.bin", participant.id));
    }
    let actual_names = fs.read_dir(&payloads_dir)?;
    if actual_names.len() != expected_names.len()
        || actual_names.iter().any(|name| !expected_names.contains(name))
    {
        return Err(CoreError::Checkpoint(format!(
            "checkpoint generation {generation} contains an unknown payload entry"
        )));
    }

    let mut participants = Vec::with_capacity(manifest.participants.len());
    for participant in manifest.participants {
        let payload_path = payloads_dir.join(format!("{}.bin", participant.id));
        let metadata = match fs.metadata(&payload_path) {
            Ok(metadata) => metadata,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Err(CoreError::Checkpoint(format!(
                    "checkpoint participant '{}' payload is missing",
                    participant.id
                )))
            }
            Err(error) => return Err(CoreError::Io(error)),
        };
        if !metadata.is_file() {
            return Err(CoreError::Checkpoint(format!(
                "checkpoint participant '{}' payload is not a regular file",
                participant.id
            )));
        }
        let payload = fs.read(&payload_path)?;
        if u64::try_from(payload.len()).unwrap_or(u64::MAX) != participant.length {
            return Err(CoreError::Checkpoint(format!(
                "checkpoint participant '{}' payload length mismatch",
                participant.id
            )));
        }
        if digest_hex(&payload) != participant.sha256 {
            return Err(CoreError::Checkpoint(format!(
                "checkpoint participant '{}' payload digest mismatch",
                participant.id
            )));
        }
        participants.push(ParticipantSnapshot {
            participant_id: participant.id,
            schema_version: participant.schema_version,
            payload,
        });
    }

    Ok(CheckpointData {
        format_version: CHECKPOINT_FORMAT_VERSION,
        generation,
        participants,
    })
}

fn validate_manifest(manifest: &Manifest, generation: u64) -> CoreResult<()> {
    if manifest.format != MANIFEST_FORMAT {
        return Err(CoreError::Checkpoint(format!(
            "checkpoint generation {generation} manifest format is unsupported"
        )));
    }
    if manifest.generation != generation || manifest.generation == 0 {
        return Err(CoreError::Checkpoint(format!(
            "checkpoint generation {generation} manifest generation does not match"
        )));
    }
    let mut previous: Option<&str> = None;
    for participant in &manifest.participants {
        if !participant_id_is_valid(&participant.id) {
            return Err(CoreError::Checkpoint(format!(
                "checkpoint participant '{}' ID is not path-safe",
                participant.id
            )));
        }
        if let Some(previous) = previous {
            if previous >= participant.id.as_str() {
                return Err(CoreError::Checkpoint(format!(
                    "checkpoint generation {generation} manifest participants are invalid"
                )));
            }
        }
        if !is_lowercase_sha256(&participant.sha256) {
            return Err(CoreError::Checkpoint(format!(
                "checkpoint participant '{}' digest is invalid",
                participant.id
            )));
        }
        previous = Some(&participant.id);
    }
    Ok(())
}

fn validate_staged_data(data: &CheckpointData, expected_participants: &[String]) -> CoreResult<()> {
    if data.format_version != CHECKPOINT_FORMAT_VERSION {
        return Err(CoreError::Checkpoint(
            "unsupported checkpoint format version".to_string(),
        ));
    }
    if data.generation != 0 {
        return Err(CoreError::Checkpoint(
            "staged checkpoint generation must be zero".to_string(),
        ));
    }
    for participant in &data.participants {
        if !participant_id_is_valid(&participant.participant_id) {
            return Err(CoreError::Checkpoint(format!(
                "checkpoint participant ID is not path-safe: {}",
                participant.participant_id
            )));
        }
    }
    for pair in data.participants.windows(2) {
        if pair[0].participant_id >= pair[1].participant_id {
            return Err(CoreError::Checkpoint(
                "checkpoint participants must be sorted by unique ID".to_string(),
            ));
        }
    }
    let expected_valid = expected_participants.windows(2).all(|pair| pair[0] < pair[1])
        && expected_participants.iter().all(|id| participant_id_is_valid(id));
    if !expected_valid {
        return Err(CoreError::Checkpoint(
            "expected checkpoint participants must be sorted, unique, and path-safe".to_string(),
        ));
    }
    if data.participants.len() != expected_participants.len()
        || data
            .participants
            .iter()
            .zip(expected_participants)
            .any(|(participant, id)| &participant.participant_id != id)
    {
        return Err(CoreError::Checkpoint(
            "checkpoint participant set does not match the expected set".to_string(),
        ));
    }
    Ok(())
}

fn check_stop(
    inner: &BackendInner,
    cancel: &AtomicBool,
    deadline: Option<Instant>,
) -> CoreResult<()> {
    if cancel.load(Ordering::SeqCst) || inner.is_sealed() {
        return Err(closed_error());
    }
    if inner.deadline_elapsed(deadline) {
        return Err(deadline_error());
    }
    Ok(())
}

fn resolve_checkpoint_root(
    directory: &Option<PathBuf>,
    home: &dyn HomeDir,
) -> CoreResult<PathBuf> {
    let configured =
        directory.clone().unwrap_or_else(|| PathBuf::from(DEFAULT_DIRECTORY));
    if configured.as_os_str().is_empty() {
        return Err(CoreError::Config(
            "checkpoint.directory must not be empty".to_string(),
        ));
    }
    if configured
        .components()
        .any(|component| matches!(component, Component::ParentDir))
    {
        return Err(CoreError::Config(
            "checkpoint.directory must not contain parent-directory components".to_string(),
        ));
    }
    let tilde_rest = configured.to_str().and_then(|text| {
        if text == "~" {
            Some("")
        } else if text.starts_with("~/") {
            Some(text[2..].trim_start_matches('/'))
        } else if cfg!(windows) && text.starts_with("~\\") {
            Some(text[2..].trim_start_matches(|ch| ch == '/' || ch == '\\'))
        } else {
            None
        }
    });
    let expanded = match tilde_rest {
        Some(rest) => {
            let home_dir = home.home().ok_or_else(|| {
                CoreError::Config(
                    "checkpoint.directory requires a home directory".to_string(),
                )
            })?;
            if rest.is_empty() {
                home_dir
            } else {
                home_dir.join(rest)
            }
        }
        None => configured.clone(),
    };
    if !expanded.is_absolute() {
        return Err(CoreError::Config(
            "checkpoint.directory must be absolute or start with '~'".to_string(),
        ));
    }
    Ok(expanded)
}

fn participant_id_is_valid(id: &str) -> bool {
    !id.is_empty()
        && id != "."
        && id != ".."
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

fn is_lowercase_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || matches!(byte, b'a'..=b'f'))
}

fn format_generation_name(generation: u64) -> String {
    format!("{generation:020}")
}

fn parse_generation_name(name: &str) -> Option<u64> {
    let bytes = name.as_bytes();
    if bytes.len() != 20 || !bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let generation = name.parse::<u64>().ok()?;
    (generation != 0).then_some(generation)
}

fn next_staging_counter() -> u64 {
    NEXT_STAGING_ID.fetch_add(1, Ordering::Relaxed).wrapping_add(1)
}

fn digest_hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let digest = Sha256::digest(bytes);
    let mut encoded = String::with_capacity(64);
    for &byte in digest.iter() {
        encoded.push(HEX[(byte >> 4) as usize] as char);
        encoded.push(HEX[(byte & 0x0f) as usize] as char);
    }
    encoded
}

fn remove_dir_best_effort(fs: &dyn CheckpointFs, path: &Path) {
    if let Err(error) = fs.remove_dir_all(path) {
        tracing::warn!(
            reason = ?error.kind(),
            "failed to remove a checkpoint staging directory"
        );
    }
}

fn closed_error() -> CoreError {
    CoreError::Checkpoint("checkpoint backend is closed".to_string())
}

fn deadline_error() -> CoreError {
    CoreError::Checkpoint("checkpoint preparation deadline elapsed".to_string())
}

fn worker_failed() -> CoreError {
    CoreError::Checkpoint("checkpoint blocking worker failed".to_string())
}
