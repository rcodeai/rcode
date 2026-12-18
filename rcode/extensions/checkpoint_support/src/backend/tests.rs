//! Deterministic backend acceptance tests with injected seams and real temporary filesystems.
//!
//! Spec: CSP-ACC-02..CSP-ACC-12, CSP-ACC-15

use super::manifest::{MANIFEST_FILE, PAYLOADS_DIR};
use super::{
    digest_hex, format_generation_name, CheckpointClock, CheckpointFile, CheckpointFs,
    CheckpointNamespace, FileCheckpointBackend, FsMetadata, HomeDir, StdCheckpointFs,
    GENERATIONS_DIR, LOCK_FILE, STAGING_PREFIX,
};
use crate::config::CheckpointConfig;
use rcode_core::{
    CheckpointBackend, CheckpointData, ConfigStore, CoreError, CoreResult,
    ParticipantSnapshot, CHECKPOINT_FORMAT_VERSION,
};
use std::fs as std_fs;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use tempfile::TempDir;
use tokio::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FsOp {
    CreateDirAll,
    CreateDir,
    CreateNew,
    Write,
    SyncFile,
    Read,
    Metadata,
    ReadDir,
    Rename,
    SyncDir,
    RemoveDirAll,
}

#[derive(Clone)]
enum PathMatch {
    Any,
    Exact(PathBuf),
    EndsWith(String),
}

impl PathMatch {
    fn matches(&self, path: &Path) -> bool {
        match self {
            Self::Any => true,
            Self::Exact(expected) => expected.as_path() == path,
            Self::EndsWith(suffix) => path.to_string_lossy().ends_with(suffix.as_str()),
        }
    }
}

#[derive(Clone)]
enum RuleAction {
    Fail(io::ErrorKind),
    Gate(Arc<TestGate>),
}

struct Rule {
    op: FsOp,
    path: PathMatch,
    action: RuleAction,
}

#[derive(Default)]
struct FaultCore {
    calls: AtomicUsize,
    rules: Mutex<Vec<Rule>>,
    trace: Mutex<Vec<(FsOp, PathBuf)>>,
}

impl FaultCore {
    fn hit(&self, op: FsOp, path: &Path) -> io::Result<()> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.trace
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push((op, path.to_path_buf()));
        let action = {
            let rules = self.rules.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            rules
                .iter()
                .find(|rule| rule.op == op && rule.path.matches(path))
                .map(|rule| rule.action.clone())
        };
        match action {
            None => Ok(()),
            Some(RuleAction::Fail(kind)) => Err(io::Error::new(
                kind,
                "injected checkpoint filesystem fault",
            )),
            Some(RuleAction::Gate(gate)) => {
                gate.block();
                Ok(())
            }
        }
    }
}

struct FaultFs {
    core: Arc<FaultCore>,
    inner: StdCheckpointFs,
}

impl FaultFs {
    fn new() -> Self {
        Self { core: Arc::new(FaultCore::default()), inner: StdCheckpointFs }
    }

    fn calls(&self) -> usize {
        self.core.calls.load(Ordering::SeqCst)
    }

    fn reset_calls(&self) {
        self.core.calls.store(0, Ordering::SeqCst);
    }

    fn reset_trace(&self) {
        self.core
            .trace
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
    }

    fn trace(&self) -> Vec<(FsOp, PathBuf)> {
        self.core
            .trace
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    fn fail(&self, op: FsOp, path: PathMatch, kind: io::ErrorKind) {
        self.core
            .rules
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(Rule { op, path, action: RuleAction::Fail(kind) });
    }

    fn gate(&self, op: FsOp, path: PathMatch) -> Arc<TestGate> {
        let gate = Arc::new(TestGate::new());
        self.core
            .rules
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(Rule { op, path, action: RuleAction::Gate(Arc::clone(&gate)) });
        gate
    }

    fn clear_rules(&self) {
        self.core
            .rules
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clear();
    }
}

struct FaultFile {
    core: Arc<FaultCore>,
    path: PathBuf,
    file: Box<dyn CheckpointFile>,
}

impl CheckpointFile for FaultFile {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.core.hit(FsOp::Write, &self.path)?;
        self.file.write_all(bytes)
    }

    fn sync_all(&mut self) -> io::Result<()> {
        self.core.hit(FsOp::SyncFile, &self.path)?;
        self.file.sync_all()
    }
}

impl CheckpointFs for FaultFs {
    fn create_dir_all(&self, path: &Path, mode: u32) -> io::Result<()> {
        self.core.hit(FsOp::CreateDirAll, path)?;
        self.inner.create_dir_all(path, mode)
    }

    fn create_dir(&self, path: &Path, mode: u32) -> io::Result<()> {
        self.core.hit(FsOp::CreateDir, path)?;
        self.inner.create_dir(path, mode)
    }

    fn create_new(&self, path: &Path, mode: u32) -> io::Result<Box<dyn CheckpointFile>> {
        self.core.hit(FsOp::CreateNew, path)?;
        let file = self.inner.create_new(path, mode)?;
        Ok(Box::new(FaultFile {
            core: Arc::clone(&self.core),
            path: path.to_path_buf(),
            file,
        }))
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.core.hit(FsOp::Read, path)?;
        self.inner.read(path)
    }

    fn metadata(&self, path: &Path) -> io::Result<FsMetadata> {
        self.core.hit(FsOp::Metadata, path)?;
        self.inner.metadata(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<String>> {
        self.core.hit(FsOp::ReadDir, path)?;
        self.inner.read_dir(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.core.hit(FsOp::Rename, from)?;
        self.inner.rename(from, to)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        self.core.hit(FsOp::SyncDir, path)?;
        self.inner.sync_dir(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        self.core.hit(FsOp::RemoveDirAll, path)?;
        self.inner.remove_dir_all(path)
    }
}

#[derive(Default)]
struct GateState {
    entered: usize,
    open: bool,
}

struct TestGate {
    state: Mutex<GateState>,
    cv: Condvar,
}

impl TestGate {
    fn new() -> Self {
        Self { state: Mutex::new(GateState::default()), cv: Condvar::new() }
    }

    fn block(&self) {
        let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        state.entered += 1;
        self.cv.notify_all();
        while !state.open {
            state = self.cv.wait(state).unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    fn wait_entered(&self) {
        let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        while state.entered == 0 {
            state = self.cv.wait(state).unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    fn open(&self) {
        let mut state = self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        state.open = true;
        self.cv.notify_all();
    }
}

struct TestClock {
    base: Instant,
    offset_ms: Mutex<u64>,
    now_gate: Mutex<Option<Arc<TestGate>>>,
}

impl TestClock {
    fn new() -> Self {
        Self {
            base: Instant::now(),
            offset_ms: Mutex::new(0),
            now_gate: Mutex::new(None),
        }
    }

    fn advance(&self, duration: Duration) {
        let mut offset = self.offset_ms.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        *offset = offset.saturating_add(u64::try_from(duration.as_millis()).unwrap_or(u64::MAX));
    }

    fn offset(&self) -> u64 {
        *self.offset_ms.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn gate_now(&self) -> Arc<TestGate> {
        let gate = Arc::new(TestGate::new());
        *self
            .now_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(Arc::clone(&gate));
        gate
    }
}

impl CheckpointClock for TestClock {
    fn now(&self) -> Instant {
        let gate = self
            .now_gate
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .map(|gate| Arc::clone(gate));
        if let Some(gate) = gate {
            gate.block();
        }
        self.base + Duration::from_millis(self.offset())
    }

    fn unix_ms(&self) -> u64 {
        1_760_000_000_000u64.saturating_add(self.offset())
    }
}

struct FixedHome(Option<PathBuf>);

impl HomeDir for FixedHome {
    fn home(&self) -> Option<PathBuf> {
        self.0.clone()
    }
}

struct Harness {
    root: PathBuf,
    namespace_dir: PathBuf,
    generations_dir: PathBuf,
    backend: Arc<FileCheckpointBackend>,
    fs: Arc<FaultFs>,
    clock: Arc<TestClock>,
    retention: Arc<Mutex<usize>>,
    /// Declared last so the backend (and its held lock) drops before the directory.
    _temp: TempDir,
}

impl Harness {
    async fn new(retention: usize) -> Self {
        Self::with_temp(TempDir::new().expect("temporary checkpoint root"), retention).await
    }

    async fn with_temp(temp: TempDir, retention: usize) -> Self {
        let root = temp.path().join("checkpoints");
        let namespace_dir = root.join("chatbot");
        let generations_dir = namespace_dir.join(GENERATIONS_DIR);
        let fs = Arc::new(FaultFs::new());
        let clock = Arc::new(TestClock::new());
        let retention_state = Arc::new(Mutex::new(retention));
        let sampler: Arc<dyn Fn() -> CoreResult<usize> + Send + Sync> = {
            let retention_state = Arc::clone(&retention_state);
            Arc::new(move || {
                Ok(*retention_state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner()))
            })
        };
        let backend = FileCheckpointBackend::open(
            namespace(),
            CheckpointConfig { directory: Some(root.clone()), retention },
            sampler,
            Arc::new(FixedHome(None)),
            fs.clone(),
            clock.clone(),
        )
        .await
        .expect("open test backend");
        Self {
            root,
            namespace_dir,
            generations_dir,
            backend: Arc::new(backend),
            fs,
            clock,
            retention: retention_state,
            _temp: temp,
        }
    }

    fn set_retention(&self, retention: usize) {
        *self.retention.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) =
            retention;
    }
}

#[cfg(unix)]
fn short_tempdir() -> TempDir {
    tempfile::Builder::new()
        .prefix("csp-")
        .tempdir_in("/tmp")
        .expect("short temporary root")
}

fn namespace() -> CheckpointNamespace {
    CheckpointNamespace::new("chatbot").expect("valid namespace")
}

fn config_store(root: &Path) -> ConfigStore {
    let document = serde_json::json!({
        "checkpoint": {
            "directory": root.to_string_lossy(),
            "retention": 3,
        }
    });
    ConfigStore::new(
        document
            .as_object()
            .expect("object root document")
            .clone(),
    )
}

async fn probe_open_root(root: &Path) -> CoreResult<FileCheckpointBackend> {
    FileCheckpointBackend::open_default(namespace(), config_store(root)).await
}

async fn probe_open(harness: &Harness) -> CoreResult<FileCheckpointBackend> {
    probe_open_root(&harness.root).await
}

fn active_workers(backend: &FileCheckpointBackend) -> usize {
    backend.inner.lock().active_workers
}

/// Spawns a future and signals after its first poll. This lets tests prove that a waiting
/// operation has not incremented `active_workers` or entered a blocking filesystem step.
fn spawn_after_first_poll<F>(
    future: F,
) -> (tokio::task::JoinHandle<F::Output>, tokio::sync::oneshot::Receiver<()>)
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    let (polled_tx, polled_rx) = tokio::sync::oneshot::channel();
    let task = tokio::spawn(async move {
        let mut future = Box::pin(future);
        let mut polled_tx = Some(polled_tx);
        std::future::poll_fn(move |cx| {
            let result = future.as_mut().poll(cx);
            if let Some(polled_tx) = polled_tx.take() {
                let _ = polled_tx.send(());
            }
            result
        })
        .await
    });
    (task, polled_rx)
}

fn snapshot(id: &str, schema_version: u32, payload: Vec<u8>) -> ParticipantSnapshot {
    ParticipantSnapshot { participant_id: id.to_string(), schema_version, payload }
}

fn single_participant(payload: &[u8]) -> (CheckpointData, Vec<String>) {
    let participant = snapshot("agent_runtime", 1, payload.to_vec());
    let expected = vec![participant.participant_id.clone()];
    (
        CheckpointData {
            format_version: CHECKPOINT_FORMAT_VERSION,
            generation: 0,
            participants: vec![participant],
        },
        expected,
    )
}

fn empty_generation() -> (CheckpointData, Vec<String>) {
    (
        CheckpointData {
            format_version: CHECKPOINT_FORMAT_VERSION,
            generation: 0,
            participants: Vec::new(),
        },
        Vec::new(),
    )
}

async fn commit_data(
    harness: &Harness,
    data: CheckpointData,
    expected: &[String],
) -> CoreResult<u64> {
    let staging = harness.backend.stage(data, expected, None).await?;
    staging.commit().await
}

async fn commit_single(harness: &Harness, payload: &[u8]) -> u64 {
    let (data, expected) = single_participant(payload);
    commit_data(harness, data, &expected)
        .await
        .expect("commit a single-participant generation")
}

async fn commit_empty(harness: &Harness) -> u64 {
    let (data, expected) = empty_generation();
    commit_data(harness, data, &expected)
        .await
        .expect("commit an empty generation")
}

fn committed_names(generations_dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std_fs::read_dir(generations_dir)
        .expect("read generations")
        .map(|entry| entry.expect("generation entry").file_name().into_string().unwrap())
        .filter(|name| !name.starts_with(STAGING_PREFIX))
        .collect();
    names.sort();
    names
}

fn staging_names(generations_dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = std_fs::read_dir(generations_dir)
        .expect("read generations")
        .map(|entry| entry.expect("generation entry").file_name().into_string().unwrap())
        .filter(|name| name.starts_with(STAGING_PREFIX))
        .collect();
    names.sort();
    names
}

fn generation_dir(harness: &Harness, generation: u64) -> PathBuf {
    harness.generations_dir.join(format!("{generation:020}"))
}

fn seed_generation(generations_dir: &Path, generation: u64, payload: &[u8]) -> PathBuf {
    let dir = generations_dir.join(format!("{generation:020}"));
    std_fs::create_dir_all(dir.join(PAYLOADS_DIR)).expect("seed generation directory");
    let manifest = serde_json::json!({
        "format": 1,
        "generation": generation,
        "created_at_ms": 0,
        "participants": [{
            "id": "agent_runtime",
            "schema_version": 1,
            "length": payload.len(),
            "sha256": digest_hex(payload),
        }],
    });
    std_fs::write(dir.join(MANIFEST_FILE), serde_json::to_vec(&manifest).unwrap())
        .expect("seed manifest");
    std_fs::write(dir.join(PAYLOADS_DIR).join("agent_runtime.bin"), payload)
        .expect("seed payload");
    dir
}

fn participant_value(id: &str, schema_version: u32, payload: &[u8]) -> serde_json::Value {
    serde_json::json!({
        "id": id,
        "schema_version": schema_version,
        "length": payload.len(),
        "sha256": digest_hex(payload),
    })
}

fn write_manifest(
    generation_dir: &Path,
    format: u32,
    generation: u64,
    participants: serde_json::Value,
) {
    let manifest = serde_json::json!({
        "format": format,
        "generation": generation,
        "created_at_ms": 0,
        "participants": participants,
    });
    std_fs::write(
        generation_dir.join(MANIFEST_FILE),
        serde_json::to_vec(&manifest).unwrap(),
    )
    .expect("rewrite manifest");
}

#[cfg(unix)]
#[test]
fn unix_non_utf8_home_path_survives_config_resolution_and_backend_handoff() {
    use std::os::unix::ffi::OsStringExt;

    let home = PathBuf::from(std::ffi::OsString::from_vec(b"/tmp/rcode-home-\xff".to_vec()));
    let context = rcode_core::ConfigResolutionContext::new(Some(home.clone()));
    let resolved = crate::config::resolve_directory(
        Path::new(crate::config::DEFAULT_DIRECTORY_TEMPLATE),
        &context,
    )
    .unwrap();
    let expected = home.join(".rcode/local/checkpoints");
    assert_eq!(resolved, expected);
    assert_eq!(
        super::resolve_checkpoint_root(&Some(resolved), &FixedHome(None)).unwrap(),
        expected
    );
}

#[test]
fn namespace_validation_accepts_and_rejects() {
    for bad in [
        "",
        ".",
        "..",
        "a/b",
        "a\\b",
        "a\0b",
        "a b",
        "a:b",
        "CON",
        "con.txt",
        "LPT9",
        "AUX",
    ] {
        assert!(
            matches!(CheckpointNamespace::new(bad), Err(CoreError::Config(_))),
            "namespace should be rejected: {bad:?}"
        );
    }
    for good in ["chatbot", "daemon", "minimal", ".hidden", "a.b-c_1", "__root__"] {
        assert_eq!(CheckpointNamespace::new(good).unwrap().as_str(), good);
    }
}

#[tokio::test]
async fn config_resolution_uses_injected_home_and_rejects_invalid_paths() {
    let home = TempDir::new().unwrap();
    let home_path = home.path().join("injected-home-sentinel");
    let clock = Arc::new(TestClock::new());
    let fs = Arc::new(FaultFs::new());
    let sampler: Arc<dyn Fn() -> CoreResult<usize> + Send + Sync> = Arc::new(|| Ok(3));

    let backend = FileCheckpointBackend::open(
        namespace(),
        CheckpointConfig { directory: None, retention: 3 },
        Arc::clone(&sampler),
        Arc::new(FixedHome(Some(home_path.clone()))),
        fs.clone(),
        clock.clone(),
    )
    .await
    .expect("tilde-expanded open");
    assert!(home_path
        .join(".rcode/local/checkpoints/chatbot/generations")
        .is_dir());
    drop(backend);

    let missing_home = FileCheckpointBackend::open(
        namespace(),
        CheckpointConfig { directory: None, retention: 3 },
        Arc::clone(&sampler),
        Arc::new(FixedHome(None)),
        fs.clone(),
        clock.clone(),
    )
    .await
    .unwrap_err();
    assert!(matches!(missing_home, CoreError::Config(_)));

    let temp = TempDir::new().unwrap();
    for directory in [
        PathBuf::from("relative/path"),
        PathBuf::from("~user/checkpoints"),
        PathBuf::from(""),
        temp.path().join("child").join("..").join("escape"),
    ] {
        let error = FileCheckpointBackend::open(
            namespace(),
            CheckpointConfig { directory: Some(directory), retention: 3 },
            Arc::clone(&sampler),
            Arc::new(FixedHome(Some(home_path.clone()))),
            fs.clone(),
            clock.clone(),
        )
        .await
        .unwrap_err();
        assert!(matches!(error, CoreError::Config(_)));
    }

    let absolute = FileCheckpointBackend::open(
        namespace(),
        CheckpointConfig { directory: Some(temp.path().join("absolute")), retention: 3 },
        Arc::clone(&sampler),
        Arc::new(FixedHome(None)),
        fs.clone(),
        clock.clone(),
    )
    .await
    .expect("absolute directory does not require home");
    drop(absolute);

    let zero_retention = FileCheckpointBackend::open(
        namespace(),
        CheckpointConfig { directory: Some(temp.path().join("zero")), retention: 0 },
        Arc::clone(&sampler),
        Arc::new(FixedHome(None)),
        fs,
        clock,
    )
    .await
    .unwrap_err();
    assert!(matches!(zero_retention, CoreError::Config(_)));
}

#[tokio::test]
async fn startup_create_dir_all_fault_is_io_and_leaves_no_lock() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("checkpoints");
    let fs = Arc::new(FaultFs::new());
    fs.fail(FsOp::CreateDirAll, PathMatch::Any, io::ErrorKind::PermissionDenied);
    let sampler: Arc<dyn Fn() -> CoreResult<usize> + Send + Sync> = Arc::new(|| Ok(3));

    let error = FileCheckpointBackend::open(
        namespace(),
        CheckpointConfig { directory: Some(root.clone()), retention: 3 },
        sampler,
        Arc::new(FixedHome(None)),
        fs,
        Arc::new(TestClock::new()),
    )
    .await
    .err()
    .expect("startup directory creation fault must fail");
    assert!(matches!(error, CoreError::Io(_)));
    assert!(!root.join("chatbot").join(LOCK_FILE).exists());
}

#[tokio::test]
async fn namespace_lock_is_exclusive_and_stable_across_commits() {
    let harness = Harness::new(3).await;
    let contention = probe_open(&harness).await.unwrap_err();
    assert!(matches!(contention, CoreError::Checkpoint(_)));

    let other_root = TempDir::new().unwrap();
    let other_namespace = FileCheckpointBackend::open_default(
        CheckpointNamespace::new("daemon").unwrap(),
        config_store(&harness.root),
    )
    .await
    .expect("distinct namespace shares the root lock directory independently");
    drop(other_namespace);
    let other_root_backend = FileCheckpointBackend::open_default(
        namespace(),
        config_store(other_root.path()),
    )
    .await
    .expect("distinct configured root uses an independent lock");
    drop(other_root_backend);

    let lock_path = harness.namespace_dir.join(LOCK_FILE);
    let before = std_fs::metadata(&lock_path).expect("lock metadata before commit");
    let generation = commit_single(&harness, b"first").await;
    assert_eq!(generation, 1);
    let after = std_fs::metadata(&lock_path).expect("lock metadata after commit");
    assert_eq!(before.len(), 0);
    assert_eq!(after.len(), 0);
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        assert_eq!(before.ino(), after.ino());
    }
    assert!(!harness.backend.sealed_for_test());

    harness.backend.release_lock().await.expect("release namespace lock");
    assert!(probe_open(&harness).await.is_ok(), "reacquire immediately after release");
}

#[tokio::test]
async fn commit_and_restore_round_trip_is_byte_exact() {
    let harness = Harness::new(3).await;
    let mut participants = vec![
        snapshot("agent_runtime", 7, b"alpha\0beta".to_vec()),
        snapshot(
            "session_store",
            1,
            vec![0, 159, 146, 150, 255, b'\n', b'"', b'\\'],
        ),
    ];
    participants.sort_by(|left, right| left.participant_id.cmp(&right.participant_id));
    let expected: Vec<String> =
        participants.iter().map(|participant| participant.participant_id.clone()).collect();
    let data = CheckpointData {
        format_version: CHECKPOINT_FORMAT_VERSION,
        generation: 0,
        participants: participants.clone(),
    };
    let staging = harness.backend.stage(data.clone(), &expected, None).await.unwrap();
    assert_eq!(harness.backend.load_latest().await.unwrap(), None);
    let generation = staging.commit().await.unwrap();
    assert_eq!(generation, 1);

    let loaded = harness.backend.load_latest().await.unwrap().unwrap();
    assert_eq!(loaded.format_version, CHECKPOINT_FORMAT_VERSION);
    assert_eq!(loaded.generation, 1);
    assert_eq!(loaded.participants, participants);
    let session_payload = std_fs::read(
        generation_dir(&harness, 1)
            .join(PAYLOADS_DIR)
            .join("session_store.bin"),
    )
    .unwrap();
    assert_eq!(session_payload, participants[1].payload);

    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    let loaded_while_staging = harness.backend.load_latest().await.unwrap().unwrap();
    assert_eq!(loaded_while_staging.generation, 1);
    staging.abort().await.unwrap();

    let (empty, expected_empty) = empty_generation();
    let staging = harness.backend.stage(empty, &expected_empty, None).await.unwrap();
    assert_eq!(staging.commit().await.unwrap(), 2);
    let loaded = harness.backend.load_latest().await.unwrap().unwrap();
    assert_eq!(loaded.generation, 2);
    assert!(loaded.participants.is_empty());
}

#[tokio::test]
async fn stage_rejects_invalid_participant_layouts() {
    let harness = Harness::new(3).await;

    let duplicate = CheckpointData {
        format_version: CHECKPOINT_FORMAT_VERSION,
        generation: 0,
        participants: vec![
            snapshot("agent_runtime", 1, b"a".to_vec()),
            snapshot("agent_runtime", 1, b"b".to_vec()),
        ],
    };
    let duplicate_expected = vec!["agent_runtime".to_string(), "agent_runtime".to_string()];
    let error = harness
        .backend
        .stage(duplicate, &duplicate_expected, None)
        .await
        .err()
        .expect("duplicate participants must fail");
    assert!(matches!(error, CoreError::Checkpoint(_)));

    let unsafe_id = CheckpointData {
        format_version: CHECKPOINT_FORMAT_VERSION,
        generation: 0,
        participants: vec![snapshot("../escape", 1, b"a".to_vec())],
    };
    let error = harness
        .backend
        .stage(unsafe_id, &["../escape".to_string()], None)
        .await
        .err()
        .expect("unsafe participant ID must fail");
    assert!(matches!(error, CoreError::Checkpoint(_)));

    let (mut data, expected) = single_participant(b"payload");
    data.format_version = 2;
    let error = harness
        .backend
        .stage(data, &expected, None)
        .await
        .err()
        .expect("unsupported format must fail");
    assert!(matches!(error, CoreError::Checkpoint(_)));
    let (mut data, expected) = single_participant(b"payload");
    data.generation = 1;
    let error = harness
        .backend
        .stage(data, &expected, None)
        .await
        .err()
        .expect("nonzero staging generation must fail");
    assert!(matches!(error, CoreError::Checkpoint(_)));
    let (data, mut expected) = single_participant(b"payload");
    expected.push("session_store".to_string());
    let error = harness
        .backend
        .stage(data, &expected, None)
        .await
        .err()
        .expect("unsorted expected participants must fail");
    assert!(matches!(error, CoreError::Checkpoint(_)));
    let (data, _) = single_participant(b"payload");
    let error = harness
        .backend
        .stage(data, &["session_store".to_string()], None)
        .await
        .err()
        .expect("mismatched participant set must fail");
    assert!(matches!(error, CoreError::Checkpoint(_)));
    assert!(committed_names(&harness.generations_dir).is_empty());
    assert!(staging_names(&harness.generations_dir).is_empty());
}

#[tokio::test]
async fn single_staging_slot_and_idle_drop_is_local() {
    let harness = Harness::new(3).await;
    let (data, expected) = single_participant(b"held");
    let first = harness.backend.stage(data.clone(), &expected, None).await.unwrap();
    let busy = harness
        .backend
        .stage(data.clone(), &expected, None)
        .await
        .err()
        .expect("second live stage must be busy");
    assert!(matches!(&busy, CoreError::Checkpoint(_)));
    assert!(busy.to_string().contains("busy"));

    let calls = harness.fs.calls();
    drop(first);
    assert_eq!(harness.fs.calls(), calls, "idle handle drop performs no I/O");

    let third = harness.backend.stage(data, &expected, None).await.unwrap();
    third.abort().await.unwrap();
    assert!(committed_names(&harness.generations_dir).is_empty());
}

#[tokio::test]
async fn deadline_expiry_prevents_staging_and_publication() {
    let harness = Harness::new(3).await;
    let (data, expected) = single_participant(b"deadline");

    let expired = harness
        .backend
        .stage(data.clone(), &expected, Some(harness.clock.now()))
        .await
        .err()
        .expect("already-expired deadline must fail");
    assert!(matches!(expired, CoreError::Checkpoint(_)));
    assert!(committed_names(&harness.generations_dir).is_empty());
    assert!(staging_names(&harness.generations_dir).is_empty());

    let deadline = harness.clock.now() + Duration::from_secs(30);
    let staging = harness
        .backend
        .stage(data.clone(), &expected, Some(deadline))
        .await
        .unwrap();
    harness.clock.advance(Duration::from_secs(31));
    let expired = staging.commit().await.unwrap_err();
    assert!(matches!(expired, CoreError::Checkpoint(_)));
    assert!(committed_names(&harness.generations_dir).is_empty());
    assert!(staging_names(&harness.generations_dir).is_empty());

    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    assert_eq!(staging.commit().await.unwrap(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn commit_deadline_check_is_gated_inside_the_blocking_transaction() {
    let harness = Harness::new(3).await;
    let deadline = harness.clock.now() + Duration::from_secs(30);
    let (data, expected) = single_participant(b"late commit");
    let staging = harness
        .backend
        .stage(data, &expected, Some(deadline))
        .await
        .unwrap();
    let gate = harness.clock.gate_now();
    let commit = tokio::spawn(async move { staging.commit().await });
    gate.wait_entered();
    harness.clock.advance(Duration::from_secs(31));

    let release_backend = Arc::clone(&harness.backend);
    let release = tokio::spawn(async move { release_backend.release_lock().await });
    harness.backend.wait_until_sealed_for_test().await;
    let locked = probe_open(&harness).await.unwrap_err();
    assert!(matches!(locked, CoreError::Checkpoint(_)));
    assert!(!release.is_finished(), "release waits for the deadline-check worker");

    gate.open();
    let error = commit.await.unwrap().unwrap_err();
    assert!(matches!(error, CoreError::Checkpoint(_)));
    release.await.unwrap().unwrap();
    assert!(committed_names(&harness.generations_dir).is_empty());
    assert!(staging_names(&harness.generations_dir).is_empty());
    let reopened = probe_open(&harness).await.unwrap();
    assert!(reopened.load_latest().await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn commit_deadline_failure_preserves_previous_generation() {
    let harness = Harness::new(3).await;
    assert_eq!(commit_single(&harness, b"durable").await, 1);

    let deadline = harness.clock.now() + Duration::from_secs(30);
    let (data, expected) = single_participant(b"late");
    let staging = harness
        .backend
        .stage(data, &expected, Some(deadline))
        .await
        .unwrap();
    let gate = harness.clock.gate_now();
    let commit = tokio::spawn(async move { staging.commit().await });
    gate.wait_entered();
    harness.clock.advance(Duration::from_secs(31));
    gate.open();

    let error = commit.await.unwrap().unwrap_err();
    assert!(matches!(error, CoreError::Checkpoint(_)));
    assert_eq!(
        committed_names(&harness.generations_dir),
        vec![format_generation_name(1)],
        "deadline failure must not disturb the existing committed generation"
    );
    assert!(staging_names(&harness.generations_dir).is_empty());

    let loaded = harness.backend.load_latest().await.unwrap().unwrap();
    assert_eq!(loaded.generation, 1);
    assert_eq!(loaded.participants[0].payload.as_slice(), b"durable");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stage_rechecks_deadline_after_directory_syncs() {
    let harness = Harness::new(3).await;
    let gate = harness
        .fs
        .gate(FsOp::SyncDir, PathMatch::Exact(harness.generations_dir.clone()));
    let deadline = harness.clock.now() + Duration::from_secs(5);
    let backend = Arc::clone(&harness.backend);
    let (data, expected) = single_participant(b"late");
    let task = tokio::spawn(async move {
        backend.stage(data, &expected, Some(deadline)).await.map(|_| ())
    });
    gate.wait_entered();
    harness.clock.advance(Duration::from_secs(6));
    gate.open();
    let error = task.await.unwrap().unwrap_err();
    assert!(matches!(error, CoreError::Checkpoint(_)));
    assert!(committed_names(&harness.generations_dir).is_empty());
    assert!(staging_names(&harness.generations_dir).is_empty());
}

#[tokio::test]
async fn stage_fault_points_abort_without_publication() {
    let harness = Harness::new(3).await;
    let cases = [
        (FsOp::CreateDir, PathMatch::Any),
        (FsOp::CreateNew, PathMatch::EndsWith(".bin".to_string())),
        (FsOp::Write, PathMatch::EndsWith(".bin".to_string())),
        (FsOp::SyncFile, PathMatch::EndsWith(".bin".to_string())),
        (
            FsOp::CreateNew,
            PathMatch::EndsWith("manifest.json".to_string()),
        ),
        (
            FsOp::Write,
            PathMatch::EndsWith("manifest.json".to_string()),
        ),
        (
            FsOp::SyncFile,
            PathMatch::EndsWith("manifest.json".to_string()),
        ),
        (FsOp::SyncDir, PathMatch::Any),
    ];
    for (op, path) in cases {
        harness.fs.fail(op, path, io::ErrorKind::Other);
        let (data, expected) = single_participant(b"fault");
        let error = harness
            .backend
            .stage(data, &expected, None)
            .await
            .err()
            .expect("injected fault must fail staging");
        assert!(matches!(error, CoreError::Io(_)), "fault {op:?} must be an I/O error");
        assert!(committed_names(&harness.generations_dir).is_empty());
        assert!(
            staging_names(&harness.generations_dir).is_empty(),
            "staging leftovers are cleaned after a {op:?} failure"
        );
        harness.fs.clear_rules();
    }
}

#[tokio::test]
async fn stage_and_commit_observe_payload_manifest_sync_and_rename_order() {
    let harness = Harness::new(3).await;
    harness.fs.reset_trace();
    let (data, expected) = single_participant(b"ordered");
    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    let generation = staging.commit().await.unwrap();
    assert_eq!(generation, 1);

    let trace = harness.fs.trace();
    let find = |op: FsOp, suffix: &str| {
        trace
            .iter()
            .position(|(candidate, path)| {
                *candidate == op && path.to_string_lossy().ends_with(suffix)
            })
            .unwrap_or_else(|| panic!("missing {op:?} for {suffix}"))
    };
    let payload_create = find(FsOp::CreateNew, ".bin");
    let payload_write = find(FsOp::Write, ".bin");
    let payload_sync = find(FsOp::SyncFile, ".bin");
    let manifest_create = find(FsOp::CreateNew, MANIFEST_FILE);
    let manifest_write = find(FsOp::Write, MANIFEST_FILE);
    let manifest_sync = find(FsOp::SyncFile, MANIFEST_FILE);
    let staging_sync = trace
        .iter()
        .position(|(op, path)| {
            *op == FsOp::SyncDir
                && path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with(STAGING_PREFIX))
        })
        .expect("staging directory sync");
    let generations_sync = trace
        .iter()
        .position(|(op, path)| *op == FsOp::SyncDir && path == &harness.generations_dir)
        .expect("pre-rename generations directory sync");
    let generations_sync_after = trace
        .iter()
        .rposition(|(op, path)| *op == FsOp::SyncDir && path == &harness.generations_dir)
        .expect("post-rename generations directory sync");
    let rename = trace
        .iter()
        .position(|(op, _)| *op == FsOp::Rename)
        .expect("staging rename");

    assert!(payload_create < payload_write);
    assert!(payload_write < payload_sync);
    assert!(payload_sync < manifest_create);
    assert!(manifest_create < manifest_write);
    assert!(manifest_write < manifest_sync);
    assert!(manifest_sync < staging_sync);
    assert!(staging_sync < rename);
    assert!(generations_sync < rename);
    assert!(rename < generations_sync_after);
    assert!(
        trace[rename]
            .1
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with(STAGING_PREFIX)),
        "rename source is the staging directory"
    );
}

#[tokio::test]
async fn stage_validation_read_fault_is_io_without_publication() {
    let harness = Harness::new(3).await;
    harness.fs.fail(FsOp::ReadDir, PathMatch::Any, io::ErrorKind::PermissionDenied);
    let (data, expected) = single_participant(b"read fault");
    let error = harness
        .backend
        .stage(data, &expected, None)
        .await
        .err()
        .expect("a read fault during stage validation must fail");
    assert!(matches!(error, CoreError::Io(_)));
    assert!(committed_names(&harness.generations_dir).is_empty());
    assert!(staging_names(&harness.generations_dir).is_empty());

    harness.fs.clear_rules();
    let (data, expected) = single_participant(b"after read fault");
    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    assert_eq!(staging.commit().await.unwrap(), 1);
}

#[tokio::test]
async fn stage_generation_read_fault_is_io_without_publication() {
    let harness = Harness::new(3).await;
    harness.fs.fail(
        FsOp::ReadDir,
        PathMatch::Exact(harness.generations_dir.clone()),
        io::ErrorKind::PermissionDenied,
    );
    let (data, expected) = single_participant(b"generation read fault");
    let error = harness
        .backend
        .stage(data, &expected, None)
        .await
        .err()
        .expect("a read fault while allocating a generation must fail");
    assert!(matches!(error, CoreError::Io(_)));
    assert!(committed_names(&harness.generations_dir).is_empty());
    assert!(staging_names(&harness.generations_dir).is_empty());

    harness.fs.clear_rules();
    let (data, expected) = single_participant(b"after generation read fault");
    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    assert_eq!(staging.commit().await.unwrap(), 1);
}

#[tokio::test]
async fn pre_rename_failure_keeps_previous_generation_authoritative() {
    let harness = Harness::new(3).await;
    assert_eq!(commit_single(&harness, b"first").await, 1);
    let (data, expected) = single_participant(b"second");
    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    harness.fs.fail(FsOp::Rename, PathMatch::Any, io::ErrorKind::Other);
    let error = staging.commit().await.unwrap_err();
    assert!(matches!(error, CoreError::Io(_)));
    assert!(committed_names(&harness.generations_dir).len() == 1);
    assert!(staging_names(&harness.generations_dir).is_empty());
    let loaded = harness.backend.load_latest().await.unwrap().unwrap();
    assert_eq!(loaded.generation, 1);
}

#[tokio::test]
async fn post_rename_sync_failure_keeps_publication() {
    let harness = Harness::new(3).await;
    assert_eq!(commit_single(&harness, b"first").await, 1);
    let (data, expected) = single_participant(b"second");
    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    harness.fs.fail(
        FsOp::SyncDir,
        PathMatch::Exact(harness.generations_dir.clone()),
        io::ErrorKind::Other,
    );
    assert_eq!(staging.commit().await.unwrap(), 2);
    let loaded = harness.backend.load_latest().await.unwrap().unwrap();
    assert_eq!(loaded.generation, 2);
    assert_eq!(loaded.participants[0].payload.as_slice(), b"second");
    assert!(generation_dir(&harness, 1).is_dir());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn canceled_stage_retains_lock_and_slot_until_worker_exits() {
    let harness = Harness::new(3).await;
    let gate = harness.fs.gate(FsOp::CreateDir, PathMatch::Any);
    let backend = Arc::clone(&harness.backend);
    let (data, expected) = single_participant(b"canceled");
    let task = tokio::spawn(async move { backend.stage(data, &expected, None).await });
    gate.wait_entered();
    task.abort();
    let _ = task.await;

    let (data, expected) = single_participant(b"second");
    let busy = harness
        .backend
        .stage(data, &expected, None)
        .await
        .err()
        .expect("canceled preparation still owns the slot");
    assert!(matches!(&busy, CoreError::Checkpoint(_)));
    assert!(busy.to_string().contains("busy"));

    let release_backend = Arc::clone(&harness.backend);
    let release = tokio::spawn(async move { release_backend.release_lock().await });
    harness.backend.wait_until_sealed_for_test().await;
    let locked = probe_open(&harness).await.unwrap_err();
    assert!(matches!(locked, CoreError::Checkpoint(_)));
    assert!(!release.is_finished(), "release waits for the canceled stage worker");

    gate.open();
    release.await.unwrap().unwrap();
    let reopened = probe_open(&harness).await.expect("release unlocked after the worker exited");
    assert!(reopened.load_latest().await.unwrap().is_none());
    assert!(committed_names(&harness.generations_dir).is_empty());
    assert!(staging_names(&harness.generations_dir).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn dropped_backend_keeps_lock_for_canceled_worker_through_gated_cleanup() {
    let harness = Harness::new(3).await;
    let create_gate = harness.fs.gate(FsOp::CreateDir, PathMatch::Any);
    let remove_gate = harness.fs.gate(FsOp::RemoveDirAll, PathMatch::Any);
    let backend = Arc::clone(&harness.backend);
    let (data, expected) = single_participant(b"canceled cleanup");
    let task = tokio::spawn(async move { backend.stage(data, &expected, None).await.map(|_| ()) });
    create_gate.wait_entered();
    task.abort();
    let _ = task.await;

    let Harness { root, namespace_dir, generations_dir, backend, _temp, .. } = harness;
    drop(backend);
    let locked = probe_open_root(&root).await.unwrap_err();
    assert!(matches!(locked, CoreError::Checkpoint(_)));

    create_gate.open();
    let remove_gate_for_wait = Arc::clone(&remove_gate);
    tokio::task::spawn_blocking(move || remove_gate_for_wait.wait_entered())
        .await
        .unwrap();
    assert_eq!(
        staging_names(&generations_dir).len(),
        1,
        "cleanup is gated before removing the staging directory"
    );
    let locked = probe_open_root(&root).await.unwrap_err();
    assert!(
        matches!(locked, CoreError::Checkpoint(_)),
        "the canceled worker retains the namespace lock during cleanup"
    );

    remove_gate.open();
    let lock_path = namespace_dir.join(LOCK_FILE);
    let (released_tx, released_rx) = tokio::sync::oneshot::channel();
    let release_waiter = tokio::task::spawn_blocking(move || -> io::Result<()> {
        let file = std_fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&lock_path)?;
        file.lock()?;
        let _ = released_tx.send(());
        drop(file);
        Ok(())
    });
    released_rx.await.expect("the worker drops the lock after cleanup");
    release_waiter.await.unwrap().unwrap();
    assert!(staging_names(&generations_dir).is_empty());

    let reopened = probe_open_root(&root).await.expect("immediate reopen after the worker exits");
    assert!(reopened.load_latest().await.unwrap().is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn retention_one_load_waits_for_commit_prune() {
    let harness = Harness::new(1).await;
    assert_eq!(commit_single(&harness, b"first").await, 1);
    let (data, expected) = single_participant(b"second");
    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    let payload = generation_dir(&harness, 1)
        .join(PAYLOADS_DIR)
        .join("agent_runtime.bin");
    let load_gate = harness.fs.gate(FsOp::Metadata, PathMatch::Exact(payload));
    let backend = Arc::clone(&harness.backend);
    let load = tokio::spawn(async move { backend.load_latest().await });
    load_gate.wait_entered();

    let (commit, commit_polled) =
        spawn_after_first_poll(async move { staging.commit().await });
    commit_polled.await.expect("commit future is polled once");
    assert_eq!(
        active_workers(&harness.backend),
        1,
        "a commit waiting on the load permit must not enter the operation guard"
    );

    load_gate.open();
    let loaded = load.await.unwrap().unwrap().expect("generation 1");
    assert_eq!(loaded.generation, 1);
    assert_eq!(loaded.participants[0].payload.as_slice(), b"first");
    assert_eq!(commit.await.unwrap().unwrap(), 2);
    assert_eq!(
        committed_names(&harness.generations_dir),
        vec![format_generation_name(2)]
    );
    assert!(staging_names(&harness.generations_dir).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn retention_three_load_waits_for_commit_prune() {
    let harness = Harness::new(3).await;
    assert_eq!(commit_single(&harness, b"first").await, 1);
    assert_eq!(commit_single(&harness, b"second").await, 2);
    assert_eq!(commit_single(&harness, b"third").await, 3);
    let (data, expected) = single_participant(b"fourth");
    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    let oldest = generation_dir(&harness, 1);
    let load_gate = harness.fs.gate(FsOp::Metadata, PathMatch::Exact(oldest));
    let backend = Arc::clone(&harness.backend);
    let load = tokio::spawn(async move { backend.load_latest().await });
    load_gate.wait_entered();

    let (commit, commit_polled) =
        spawn_after_first_poll(async move { staging.commit().await });
    commit_polled.await.expect("commit future is polled once");
    assert_eq!(
        active_workers(&harness.backend),
        1,
        "a commit waiting on the load permit must not enter the operation guard"
    );

    load_gate.open();
    let loaded = load.await.unwrap().unwrap().expect("generation 3");
    assert_eq!(loaded.generation, 3);
    assert_eq!(loaded.participants[0].payload.as_slice(), b"third");
    assert_eq!(commit.await.unwrap().unwrap(), 4);
    assert_eq!(
        committed_names(&harness.generations_dir),
        vec![
            format_generation_name(2),
            format_generation_name(3),
            format_generation_name(4),
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn commit_holds_read_commit_lock_through_rename_and_prune() {
    let harness = Harness::new(1).await;
    assert_eq!(commit_single(&harness, b"first").await, 1);
    let (data, expected) = single_participant(b"second");
    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    let rename_gate = harness.fs.gate(FsOp::Rename, PathMatch::Any);
    let remove_gate = harness.fs.gate(FsOp::RemoveDirAll, PathMatch::Any);
    let commit = tokio::spawn(async move { staging.commit().await });
    rename_gate.wait_entered();

    let backend = Arc::clone(&harness.backend);
    let (load, load_polled) =
        spawn_after_first_poll(async move { backend.load_latest().await });
    load_polled.await.expect("load future is polled once");
    assert_eq!(
        active_workers(&harness.backend),
        1,
        "a load waiting on the commit permit must not enter the operation guard"
    );

    rename_gate.open();
    let remove_gate_for_wait = Arc::clone(&remove_gate);
    tokio::task::spawn_blocking(move || remove_gate_for_wait.wait_entered())
        .await
        .unwrap();
    assert_eq!(
        active_workers(&harness.backend),
        1,
        "the commit retains the permit through retention pruning"
    );
    remove_gate.open();

    assert_eq!(commit.await.unwrap().unwrap(), 2);
    let loaded = load.await.unwrap().unwrap().expect("generation 2");
    assert_eq!(loaded.generation, 2);
    assert_eq!(loaded.participants[0].payload.as_slice(), b"second");
    assert!(staging_names(&harness.generations_dir).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn multiple_loads_serialize_on_read_commit_lock() {
    let harness = Harness::new(3).await;
    assert_eq!(commit_single(&harness, b"first").await, 1);
    let manifest = generation_dir(&harness, 1).join(MANIFEST_FILE);
    let read_gate = harness.fs.gate(FsOp::Read, PathMatch::Exact(manifest));
    let backend = Arc::clone(&harness.backend);
    let first = tokio::spawn(async move { backend.load_latest().await });
    read_gate.wait_entered();

    let backend = Arc::clone(&harness.backend);
    let (second, second_polled) =
        spawn_after_first_poll(async move { backend.load_latest().await });
    second_polled.await.expect("second load future is polled once");
    assert_eq!(
        active_workers(&harness.backend),
        1,
        "loads must serialize on the read-commit permit"
    );

    read_gate.open();
    for load in [first, second] {
        let loaded = load.await.unwrap().unwrap().expect("generation 1");
        assert_eq!(loaded.generation, 1);
        assert_eq!(loaded.participants[0].payload.as_slice(), b"first");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn canceled_blocked_load_retains_permit_until_gate_opens() {
    let harness = Harness::new(1).await;
    assert_eq!(commit_single(&harness, b"first").await, 1);
    let (data, expected) = single_participant(b"second");
    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    let payload = generation_dir(&harness, 1)
        .join(PAYLOADS_DIR)
        .join("agent_runtime.bin");
    let load_gate = harness.fs.gate(FsOp::Metadata, PathMatch::Exact(payload));
    let backend = Arc::clone(&harness.backend);
    let load = tokio::spawn(async move { backend.load_latest().await });
    load_gate.wait_entered();
    load.abort();
    let _ = load.await;
    assert_eq!(
        active_workers(&harness.backend),
        1,
        "the canceled load worker still owns its guard and permit"
    );

    let (commit, commit_polled) =
        spawn_after_first_poll(async move { staging.commit().await });
    commit_polled.await.expect("commit future is polled once");
    assert_eq!(
        active_workers(&harness.backend),
        1,
        "the commit waits for the canceled load worker to release the permit"
    );

    load_gate.open();
    assert_eq!(commit.await.unwrap().unwrap(), 2);
    assert_eq!(
        committed_names(&harness.generations_dir),
        vec![format_generation_name(2)]
    );
    assert!(staging_names(&harness.generations_dir).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn release_seals_waiting_commit_without_publication_io() {
    let harness = Harness::new(1).await;
    assert_eq!(commit_single(&harness, b"first").await, 1);
    let (data, expected) = single_participant(b"second");
    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    let manifest = generation_dir(&harness, 1).join(MANIFEST_FILE);
    let load_gate = harness.fs.gate(FsOp::Read, PathMatch::Exact(manifest));
    let backend = Arc::clone(&harness.backend);
    let load = tokio::spawn(async move { backend.load_latest().await });
    load_gate.wait_entered();

    let (commit, commit_polled) =
        spawn_after_first_poll(async move { staging.commit().await });
    commit_polled.await.expect("commit future is polled once");
    assert_eq!(active_workers(&harness.backend), 1);

    let release_backend = Arc::clone(&harness.backend);
    let release = tokio::spawn(async move { release_backend.release_lock().await });
    harness.backend.wait_until_sealed_for_test().await;
    harness.fs.reset_trace();

    load_gate.open();
    let loaded = load.await.unwrap().unwrap().expect("generation 1");
    assert_eq!(loaded.generation, 1);
    let error = commit.await.unwrap().unwrap_err();
    assert!(matches!(error, CoreError::Checkpoint(_)));
    release.await.unwrap().unwrap();

    let trace = harness.fs.trace();
    assert!(
        trace
            .iter()
            .all(|(op, _)| matches!(*op, FsOp::Read | FsOp::ReadDir | FsOp::Metadata)),
        "after the seal only the already-admitted load may read; the waiting commit performs no I/O"
    );
    assert_eq!(
        committed_names(&harness.generations_dir),
        vec![format_generation_name(1)]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn commit_deadline_expires_after_waiting_for_load() {
    let harness = Harness::new(1).await;
    assert_eq!(commit_single(&harness, b"first").await, 1);
    let deadline = harness.clock.now() + Duration::from_secs(30);
    let (data, expected) = single_participant(b"late");
    let staging = harness
        .backend
        .stage(data, &expected, Some(deadline))
        .await
        .unwrap();
    let payload = generation_dir(&harness, 1)
        .join(PAYLOADS_DIR)
        .join("agent_runtime.bin");
    let load_gate = harness.fs.gate(FsOp::Metadata, PathMatch::Exact(payload));
    let backend = Arc::clone(&harness.backend);
    let load = tokio::spawn(async move { backend.load_latest().await });
    load_gate.wait_entered();

    let (commit, commit_polled) =
        spawn_after_first_poll(async move { staging.commit().await });
    commit_polled.await.expect("commit future is polled once");
    assert_eq!(
        active_workers(&harness.backend),
        1,
        "the commit waits for the load permit before its final deadline check"
    );

    harness.clock.advance(Duration::from_secs(31));
    load_gate.open();
    let loaded = load.await.unwrap().unwrap().expect("generation 1");
    assert_eq!(loaded.generation, 1);
    assert_eq!(loaded.participants[0].payload.as_slice(), b"first");
    let error = commit.await.unwrap().unwrap_err();
    assert!(matches!(error, CoreError::Checkpoint(_)));
    assert_eq!(
        committed_names(&harness.generations_dir),
        vec![format_generation_name(1)]
    );
    assert!(staging_names(&harness.generations_dir).is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn release_is_cancellation_resumable_and_concurrent() {
    let harness = Harness::new(3).await;
    let (data, expected) = single_participant(b"gated commit");
    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    let gate = harness.fs.gate(FsOp::Rename, PathMatch::Any);
    let commit = tokio::spawn(async move { staging.commit().await });
    gate.wait_entered();

    let first_release = Arc::clone(&harness.backend);
    let release = tokio::spawn(async move { first_release.release_lock().await });
    harness.backend.wait_until_sealed_for_test().await;
    release.abort();
    let _ = release.await;

    let second = Arc::clone(&harness.backend);
    let second_release = tokio::spawn(async move { second.release_lock().await });
    let third = Arc::clone(&harness.backend);
    let third_release = tokio::spawn(async move { third.release_lock().await });

    let locked = probe_open(&harness).await.unwrap_err();
    assert!(matches!(locked, CoreError::Checkpoint(_)));
    assert!(!second_release.is_finished());
    assert!(!third_release.is_finished());

    gate.open();
    assert_eq!(commit.await.unwrap().unwrap(), 1);
    second_release.await.unwrap().unwrap();
    third_release.await.unwrap().unwrap();
    let reopened = probe_open(&harness).await.expect("lock reacquirable after concurrent release");
    assert_eq!(reopened.load_latest().await.unwrap().unwrap().generation, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn started_commit_survives_deadline_and_release() {
    let harness = Harness::new(3).await;
    let deadline = harness.clock.now() + Duration::from_secs(30);
    let (data, expected) = single_participant(b"non cancelable");
    let staging = harness
        .backend
        .stage(data, &expected, Some(deadline))
        .await
        .unwrap();
    let gate = harness.fs.gate(FsOp::Rename, PathMatch::Any);
    let commit = tokio::spawn(async move { staging.commit().await });
    gate.wait_entered();
    harness.clock.advance(Duration::from_secs(120));

    let release_backend = Arc::clone(&harness.backend);
    let release = tokio::spawn(async move { release_backend.release_lock().await });
    harness.backend.wait_until_sealed_for_test().await;
    let locked = probe_open(&harness).await.unwrap_err();
    assert!(matches!(locked, CoreError::Checkpoint(_)));

    gate.open();
    assert_eq!(commit.await.unwrap().unwrap(), 1);
    release.await.unwrap().unwrap();
    let reopened = probe_open(&harness).await.unwrap();
    assert_eq!(reopened.load_latest().await.unwrap().unwrap().generation, 1);
}

#[tokio::test]
async fn post_seal_abort_has_zero_io_and_releases_slot() {
    let harness = Harness::new(3).await;
    let (data, expected) = single_participant(b"aborted");
    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    harness.backend.release_lock().await.unwrap();
    harness.fs.reset_calls();
    let calls = harness.fs.calls();
    staging.abort().await.unwrap();
    assert_eq!(harness.fs.calls(), calls, "post-seal abort performs no filesystem I/O");

    let (data, expected) = single_participant(b"closed");
    let error = harness
        .backend
        .stage(data, &expected, None)
        .await
        .err()
        .expect("sealed backend rejects stage");
    assert!(matches!(error, CoreError::Checkpoint(_)));
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));
}

#[tokio::test]
async fn post_seal_commit_is_rejected_without_io() {
    let harness = Harness::new(3).await;
    let (data, expected) = single_participant(b"aborted");
    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    harness.backend.release_lock().await.unwrap();
    harness.fs.reset_calls();
    let calls = harness.fs.calls();
    let error = staging.commit().await.unwrap_err();
    assert!(matches!(error, CoreError::Checkpoint(_)));
    assert_eq!(harness.fs.calls(), calls, "post-seal commit performs no filesystem I/O");
}

#[tokio::test]
async fn fixed20_boundaries_and_u64_max_overflow() {
    let harness = Harness::new(10).await;
    let boundary = 10u64.pow(16);
    seed_generation(&harness.generations_dir, boundary - 1, b"before");
    seed_generation(&harness.generations_dir, boundary, b"boundary");
    let loaded = harness.backend.load_latest().await.unwrap().unwrap();
    assert_eq!(loaded.generation, boundary);
    assert_eq!(loaded.participants[0].payload.as_slice(), b"boundary");

    let next = commit_single(&harness, b"after boundary").await;
    assert_eq!(next, boundary + 1);
    assert_eq!(format_generation_name(next), format!("{:020}", boundary + 1));
    assert!(generation_dir(&harness, boundary + 1).is_dir());

    let maximum = Harness::new(10).await;
    seed_generation(&maximum.generations_dir, u64::MAX - 1, b"penultimate");
    let generation = commit_single(&maximum, b"maximum").await;
    assert_eq!(generation, u64::MAX);
    assert_eq!(
        generation_dir(&maximum, u64::MAX)
            .file_name()
            .and_then(|name| name.to_str()),
        Some("18446744073709551615")
    );
    let loaded = maximum.backend.load_latest().await.unwrap().unwrap();
    assert_eq!(loaded.generation, u64::MAX);

    let before: Vec<String> = committed_names(&maximum.generations_dir);
    let (data, expected) = single_participant(b"overflow");
    let error = maximum
        .backend
        .stage(data, &expected, None)
        .await
        .err()
        .expect("u64::MAX cannot be incremented");
    assert!(matches!(error, CoreError::Checkpoint(_)));
    assert_eq!(committed_names(&maximum.generations_dir), before);
    assert!(staging_names(&maximum.generations_dir).is_empty());
}

#[tokio::test]
async fn fixed20_literal_boundary_is_lexically_and_numerically_ordered() {
    let harness = Harness::new(5).await;
    let below = 10u64.pow(16) - 1;
    let boundary = 10u64.pow(16);
    let below_name = "00009999999999999999";
    let boundary_name = "00010000000000000000";
    assert_eq!(format_generation_name(below).as_str(), below_name);
    assert_eq!(format_generation_name(boundary).as_str(), boundary_name);
    assert!(below < boundary);
    assert!(below_name < boundary_name);
    for name in [below_name, boundary_name] {
        assert_eq!(name.len(), 20);
        assert!(name.bytes().all(|byte| byte.is_ascii_digit()));
    }

    let below_dir = seed_generation(&harness.generations_dir, below, b"below");
    let boundary_dir = seed_generation(&harness.generations_dir, boundary, b"boundary");
    assert_eq!(below_dir.file_name().and_then(|name| name.to_str()), Some(below_name));
    assert_eq!(
        boundary_dir.file_name().and_then(|name| name.to_str()),
        Some(boundary_name)
    );
    assert_eq!(
        committed_names(&harness.generations_dir),
        vec![below_name.to_string(), boundary_name.to_string()]
    );

    let loaded = harness.backend.load_latest().await.unwrap().unwrap();
    assert_eq!(loaded.generation, boundary);
    assert_eq!(loaded.participants[0].payload.as_slice(), b"boundary");
}

#[tokio::test]
async fn malformed_generation_names_fail_closed() {
    let malformed = [
        "000000000000000",
        "0000000000000001",
        "00000000000000001",
        "00000000000000000000",
        "+000000000000000001",
        " 000000000000000001",
        "0000000000000000000a",
        "0000000000000000000\u{FF11}",
        "18446744073709551616",
    ];
    for name in malformed {
        let harness = Harness::new(3).await;
        std_fs::create_dir(harness.generations_dir.join(name)).unwrap();
        let error = harness.backend.load_latest().await.unwrap_err();
        assert!(
            matches!(error, CoreError::Checkpoint(_)),
            "malformed name must fail closed: {name:?}"
        );
        let (data, expected) = single_participant(b"unused");
        let error = harness
            .backend
            .stage(data, &expected, None)
            .await
            .err()
            .expect("malformed generation names fail staging");
        assert!(matches!(error, CoreError::Checkpoint(_)));
    }
}

async fn prepared_two_generations() -> (Harness, PathBuf, u64) {
    let harness = Harness::new(5).await;
    assert_eq!(commit_single(&harness, b"first").await, 1);
    let second = commit_single(&harness, b"second").await;
    let directory = generation_dir(&harness, second);
    (harness, directory, second)
}

#[tokio::test]
async fn corrupt_newest_generation_fails_closed_without_fallback_or_repair() {
    // Invalid JSON manifest.
    let (harness, directory, _) = prepared_two_generations().await;
    let manifest_path = directory.join(MANIFEST_FILE);
    std_fs::write(&manifest_path, b"not-json").unwrap();
    let corrupted = std_fs::read(&manifest_path).unwrap();
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));
    assert_eq!(std_fs::read(&manifest_path).unwrap(), corrupted, "no repair");
    assert!(generation_dir(&harness, 1).is_dir(), "older generation retained");

    // Missing manifest.
    let (harness, directory, _) = prepared_two_generations().await;
    std_fs::remove_file(directory.join(MANIFEST_FILE)).unwrap();
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));

    // Unsupported format.
    let (harness, directory, generation) = prepared_two_generations().await;
    write_manifest(
        &directory,
        2,
        generation,
        serde_json::json!([participant_value("agent_runtime", 1, b"second")]),
    );
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));

    // Wrong manifest generation.
    let (harness, directory, generation) = prepared_two_generations().await;
    write_manifest(
        &directory,
        1,
        generation - 1,
        serde_json::json!([participant_value("agent_runtime", 1, b"second")]),
    );
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));

    // Unknown manifest field.
    let (harness, directory, generation) = prepared_two_generations().await;
    let manifest = serde_json::json!({
        "format": 1,
        "generation": generation,
        "created_at_ms": 0,
        "extra": true,
        "participants": [participant_value("agent_runtime", 1, b"second")],
    });
    std_fs::write(directory.join(MANIFEST_FILE), serde_json::to_vec(&manifest).unwrap()).unwrap();
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));

    // Missing payload.
    let (harness, directory, _) = prepared_two_generations().await;
    std_fs::remove_file(directory.join(PAYLOADS_DIR).join("agent_runtime.bin")).unwrap();
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));

    // Extra payload.
    let (harness, directory, _) = prepared_two_generations().await;
    std_fs::write(directory.join(PAYLOADS_DIR).join("extra.bin"), b"extra").unwrap();
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));

    // Length mismatch.
    let (harness, directory, generation) = prepared_two_generations().await;
    let mut participant = participant_value("agent_runtime", 2, b"second");
    participant
        .as_object_mut()
        .expect("participant object")
        .insert("length".to_string(), serde_json::json!(999));
    write_manifest(&directory, 1, generation, serde_json::json!([participant]));
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));

    // Digest mismatch.
    let (harness, directory, generation) = prepared_two_generations().await;
    let mut participant = participant_value("agent_runtime", 2, b"second");
    participant
        .as_object_mut()
        .expect("participant object")
        .insert("sha256".to_string(), serde_json::json!("0".repeat(64)));
    write_manifest(&directory, 1, generation, serde_json::json!([participant]));
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));

    // Duplicate participant IDs.
    let (harness, directory, generation) = prepared_two_generations().await;
    write_manifest(
        &directory,
        1,
        generation,
        serde_json::json!([
            participant_value("agent_runtime", 1, b"second"),
            participant_value("agent_runtime", 1, b"second"),
        ]),
    );
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));

    // Unsafe participant ID.
    let (harness, directory, generation) = prepared_two_generations().await;
    write_manifest(
        &directory,
        1,
        generation,
        serde_json::json!([participant_value("../escape", 1, b"second")]),
    );
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));

    // Unknown generation-directory entry.
    let (harness, directory, _) = prepared_two_generations().await;
    std_fs::write(directory.join("junk"), b"junk").unwrap();
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));

    // Missing payloads directory.
    let (harness, directory, _) = prepared_two_generations().await;
    std_fs::remove_dir_all(directory.join(PAYLOADS_DIR)).unwrap();
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));
}

#[tokio::test]
async fn restore_read_faults_are_terminal_and_do_not_repair() {
    let cases = [
        (FsOp::ReadDir, PathMatch::Any),
        (
            FsOp::Metadata,
            PathMatch::EndsWith("manifest.json".to_string()),
        ),
        (
            FsOp::Read,
            PathMatch::EndsWith("manifest.json".to_string()),
        ),
        (FsOp::Read, PathMatch::EndsWith(".bin".to_string())),
    ];
    for (op, path) in cases {
        let harness = Harness::new(3).await;
        assert_eq!(commit_single(&harness, b"read fault").await, 1);
        harness.fs.fail(op, path, io::ErrorKind::PermissionDenied);
        let error = harness.backend.load_latest().await.unwrap_err();
        assert!(
            matches!(error, CoreError::Io(_)),
            "restore fault {op:?} must be a raw I/O error"
        );

        harness.fs.clear_rules();
        let loaded = harness
            .backend
            .load_latest()
            .await
            .expect("clearing the injected fault restores read access")
            .expect("the committed generation is still present");
        assert_eq!(loaded.generation, 1);
        assert_eq!(loaded.participants[0].payload.as_slice(), b"read fault");
    }
}

#[cfg(unix)]
#[tokio::test]
async fn symlinked_restore_entries_are_rejected() {
    use std::os::unix::fs::symlink;

    // Symlinked generation directory.
    let harness = Harness::new(5).await;
    assert_eq!(commit_single(&harness, b"first").await, 1);
    let outside = TempDir::new().unwrap();
    let outside_generation = seed_generation(outside.path(), 2, b"outside");
    let link_dir = harness.generations_dir.join(format!("{:020}", 2));
    symlink(&outside_generation, &link_dir).unwrap();
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));

    // Symlinked manifest.
    let (harness, directory, _) = prepared_two_generations().await;
    let target = tempfile::NamedTempFile::new().unwrap();
    std_fs::remove_file(directory.join(MANIFEST_FILE)).unwrap();
    symlink(target.path(), directory.join(MANIFEST_FILE)).unwrap();
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));

    // Symlinked payload.
    let (harness, directory, _) = prepared_two_generations().await;
    let target = tempfile::NamedTempFile::new().unwrap();
    std_fs::remove_file(directory.join(PAYLOADS_DIR).join("agent_runtime.bin")).unwrap();
    symlink(
        target.path(),
        directory.join(PAYLOADS_DIR).join("agent_runtime.bin"),
    )
    .unwrap();
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));

    // Symlinked payloads directory.
    let (harness, directory, _) = prepared_two_generations().await;
    let outside_payloads = TempDir::new().unwrap();
    std_fs::remove_dir_all(directory.join(PAYLOADS_DIR)).unwrap();
    symlink(outside_payloads.path(), directory.join(PAYLOADS_DIR)).unwrap();
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));
}

#[cfg(unix)]
#[tokio::test]
async fn special_restore_entries_are_rejected() {
    use std::os::unix::fs::FileTypeExt;
    use std::os::unix::net::UnixListener;

    let harness = Harness::with_temp(short_tempdir(), 5).await;
    assert_eq!(commit_single(&harness, b"first").await, 1);
    assert_eq!(commit_single(&harness, b"second").await, 2);
    let directory = generation_dir(&harness, 2);
    let payload = directory.join(PAYLOADS_DIR).join("agent_runtime.bin");
    std_fs::remove_file(&payload).unwrap();
    let listener = UnixListener::bind(&payload).unwrap();
    assert!(std_fs::symlink_metadata(&payload).unwrap().file_type().is_socket());
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));
    assert!(generation_dir(&harness, 1).is_dir(), "older generation retained");
    drop(listener);

    let harness = Harness::with_temp(short_tempdir(), 5).await;
    assert_eq!(commit_single(&harness, b"first").await, 1);
    assert_eq!(commit_single(&harness, b"second").await, 2);
    let directory = generation_dir(&harness, 2);
    let manifest = directory.join(MANIFEST_FILE);
    std_fs::remove_file(&manifest).unwrap();
    let listener = UnixListener::bind(&manifest).unwrap();
    assert!(std_fs::symlink_metadata(&manifest).unwrap().file_type().is_socket());
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));
    drop(listener);
}

#[tokio::test]
async fn unknown_namespace_entries_fail_closed() {
    let harness = Harness::new(3).await;
    assert_eq!(commit_single(&harness, b"first").await, 1);

    std_fs::write(harness.namespace_dir.join("junk"), b"junk").unwrap();
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));
    std_fs::remove_file(harness.namespace_dir.join("junk")).unwrap();

    std_fs::write(harness.generations_dir.join("junk"), b"junk").unwrap();
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));
    std_fs::remove_file(harness.generations_dir.join("junk")).unwrap();

    let directory = generation_dir(&harness, 1);
    std_fs::write(directory.join("junk"), b"junk").unwrap();
    assert!(matches!(
        harness.backend.load_latest().await.unwrap_err(),
        CoreError::Checkpoint(_)
    ));
}

#[tokio::test]
async fn retention_samples_at_stage_and_tolerates_deletion_failure() {
    let harness = Harness::new(3).await;
    for _ in 0..4 {
        commit_empty(&harness).await;
    }
    let names = committed_names(&harness.generations_dir);
    assert_eq!(names.len(), 3);
    assert_eq!(names[2], format_generation_name(4));

    harness.set_retention(1);
    assert_eq!(committed_names(&harness.generations_dir).len(), 3, "no prune on reload");
    let (data, expected) = single_participant(b"hot");
    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    harness.set_retention(3);
    assert_eq!(staging.commit().await.unwrap(), 5);
    let names = committed_names(&harness.generations_dir);
    assert_eq!(names.len(), 1, "commit uses the retention sampled at stage start");
    assert_eq!(names[0], format_generation_name(5));

    harness.set_retention(1);
    harness.fs.fail(FsOp::RemoveDirAll, PathMatch::Any, io::ErrorKind::Other);
    assert_eq!(commit_empty(&harness).await, 6);
    assert!(committed_names(&harness.generations_dir).len() >= 2);
    harness.fs.clear_rules();
    assert_eq!(commit_empty(&harness).await, 7);
    let names = committed_names(&harness.generations_dir);
    assert_eq!(names.len(), 1);
    assert_eq!(names[0], format_generation_name(7));
}

#[tokio::test]
async fn startup_cleanup_removes_only_real_staging_directories() {
    let harness = Harness::new(3).await;
    let stale = harness.generations_dir.join(".staging-123-1");
    std_fs::create_dir_all(stale.join(PAYLOADS_DIR)).unwrap();
    std_fs::write(stale.join("payload"), b"leftover").unwrap();
    let regular = harness.generations_dir.join(".staging-123-2");
    std_fs::write(&regular, b"not a directory").unwrap();
    #[cfg(unix)]
    let (link, outside_dir, outside_file) = {
        use std::os::unix::fs::symlink;
        let outside = TempDir::new().unwrap();
        let outside_file = outside.path().join("keep");
        std_fs::write(&outside_file, b"keep").unwrap();
        let link = harness.generations_dir.join(".staging-123-3");
        symlink(outside.path(), &link).unwrap();
        (link, outside, outside_file)
    };

    harness.backend.release_lock().await.unwrap();
    let reopened = probe_open(&harness).await.expect("reopen for startup cleanup");
    assert!(!stale.exists(), "crash-leftover staging directory removed");
    assert!(regular.is_file(), "non-directory staging entry left untouched");
    #[cfg(unix)]
    {
        assert!(std_fs::symlink_metadata(&link).unwrap().file_type().is_symlink());
        assert!(outside_file.is_file(), "symlink target outside the namespace untouched");
        drop(outside_dir);
    }
    assert!(reopened.load_latest().await.unwrap().is_none());
}

#[tokio::test]
async fn committed_generation_survives_reopen_with_stale_staging_cleanup() {
    let harness = Harness::new(3).await;
    assert_eq!(commit_single(&harness, b"durable").await, 1);
    let stale = harness.generations_dir.join(".staging-777-1");
    std_fs::create_dir_all(stale.join(PAYLOADS_DIR)).unwrap();
    std_fs::write(stale.join("payload"), b"leftover").unwrap();

    harness.backend.release_lock().await.expect("release before crash-shaped reopen");
    let reopened = probe_open(&harness).await.expect("reopen after a crash-shaped shutdown");
    assert!(!stale.exists(), "startup cleanup removes the stale staging directory");
    assert!(staging_names(&harness.generations_dir).is_empty());
    let loaded = reopened.load_latest().await.unwrap().expect("committed generation");
    assert_eq!(loaded.generation, 1);
    assert_eq!(loaded.participants[0].payload.as_slice(), b"durable");
}

#[tokio::test]
async fn canceled_open_retains_lock_until_startup_cleanup_exits() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("checkpoints");
    let namespace_dir = root.join("chatbot");
    let generations_dir = namespace_dir.join(GENERATIONS_DIR);
    let stale = generations_dir.join(".staging-canceled-open");
    std_fs::create_dir_all(stale.join(PAYLOADS_DIR)).unwrap();
    std_fs::write(stale.join("payload"), b"leftover").unwrap();

    let fs = Arc::new(FaultFs::new());
    let read_gate = fs.gate(FsOp::ReadDir, PathMatch::Exact(generations_dir.clone()));
    let remove_gate = fs.gate(FsOp::RemoveDirAll, PathMatch::Exact(stale.clone()));
    let sampler: Arc<dyn Fn() -> CoreResult<usize> + Send + Sync> = Arc::new(|| Ok(3));
    let config = CheckpointConfig { directory: Some(root.clone()), retention: 3 };

    let open = tokio::spawn(FileCheckpointBackend::open(
        namespace(),
        config.clone(),
        Arc::clone(&sampler),
        Arc::new(FixedHome(None)),
        fs.clone(),
        Arc::new(TestClock::new()),
    ));
    let read_gate_for_wait = Arc::clone(&read_gate);
    tokio::task::spawn_blocking(move || read_gate_for_wait.wait_entered())
        .await
        .unwrap();

    open.abort();
    let canceled = open.await.expect_err("constructor future is canceled");
    assert!(canceled.is_cancelled());

    let locked = FileCheckpointBackend::open(
        namespace(),
        config.clone(),
        Arc::clone(&sampler),
        Arc::new(FixedHome(None)),
        Arc::new(FaultFs::new()),
        Arc::new(TestClock::new()),
    )
    .await
    .err()
    .expect("a second opener must fail while cleanup is blocked");
    assert!(matches!(locked, CoreError::Checkpoint(_)));

    read_gate.open();
    let remove_gate_for_wait = Arc::clone(&remove_gate);
    tokio::task::spawn_blocking(move || remove_gate_for_wait.wait_entered())
        .await
        .unwrap();

    let locked = FileCheckpointBackend::open(
        namespace(),
        config.clone(),
        Arc::clone(&sampler),
        Arc::new(FixedHome(None)),
        Arc::new(FaultFs::new()),
        Arc::new(TestClock::new()),
    )
    .await
    .err()
    .expect("the canceled constructor retains the lock during staged removal");
    assert!(matches!(locked, CoreError::Checkpoint(_)));

    remove_gate.open();
    let lock_path = namespace_dir.join(LOCK_FILE);
    let (released_tx, released_rx) = tokio::sync::oneshot::channel();
    let release_waiter = tokio::task::spawn_blocking(move || -> io::Result<()> {
        let file = std_fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&lock_path)?;
        file.lock()?;
        let _ = released_tx.send(());
        drop(file);
        Ok(())
    });
    released_rx.await.expect("blocking lock waiter observes release");
    release_waiter.await.unwrap().unwrap();
    assert!(!stale.exists(), "cleanup exits before the lock is released");

    let reopened = FileCheckpointBackend::open_default(namespace(), config_store(&root))
        .await
        .expect("a fresh backend reacquires the lock immediately after release");
    assert!(reopened.load_latest().await.unwrap().is_none());
}

#[cfg(unix)]
#[tokio::test]
async fn unix_creation_modes_are_owner_only() {
    use std::os::unix::fs::PermissionsExt;

    let harness = Harness::new(3).await;
    assert_eq!(commit_single(&harness, b"permissions").await, 1);
    let directory = generation_dir(&harness, 1);
    for path in [&harness.namespace_dir, &harness.generations_dir, &directory] {
        assert_eq!(
            std_fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o700,
            "directory mode: {}",
            path.display()
        );
    }
    assert_eq!(
        std_fs::metadata(directory.join(PAYLOADS_DIR)).unwrap().permissions().mode() & 0o777,
        0o700
    );
    for path in [
        harness.namespace_dir.join(LOCK_FILE),
        directory.join(MANIFEST_FILE),
        directory.join(PAYLOADS_DIR).join("agent_runtime.bin"),
    ] {
        assert_eq!(
            std_fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600,
            "file mode: {}",
            path.display()
        );
    }

    let existing = TempDir::new().unwrap();
    let root = existing.path().join("user-root");
    std_fs::create_dir(&root).unwrap();
    std_fs::set_permissions(&root, std_fs::Permissions::from_mode(0o755)).unwrap();
    let clock = Arc::new(TestClock::new());
    let fs = Arc::new(FaultFs::new());
    let sampler: Arc<dyn Fn() -> CoreResult<usize> + Send + Sync> = Arc::new(|| Ok(3));
    let backend = FileCheckpointBackend::open(
        namespace(),
        CheckpointConfig { directory: Some(root.clone()), retention: 3 },
        sampler,
        Arc::new(FixedHome(None)),
        fs,
        clock,
    )
    .await
    .unwrap();
    assert_eq!(
        std_fs::metadata(&root).unwrap().permissions().mode() & 0o777,
        0o755,
        "pre-existing user directory is not tightened"
    );
    drop(backend);
}

fn collect_files(root: &Path, files: &mut Vec<(PathBuf, Vec<u8>)>) {
    for entry in std_fs::read_dir(root).expect("scan checkpoint root") {
        let entry = entry.expect("scan entry");
        let path = entry.path();
        let metadata = entry.metadata().expect("scan metadata");
        if metadata.is_dir() {
            collect_files(&path, files);
        } else if metadata.is_file() {
            let bytes = std_fs::read(&path).expect("scan file");
            files.push((path, bytes));
        }
    }
}

#[tokio::test]
async fn opaque_payloads_are_verbatim_and_metadata_is_value_free() {
    let temp = TempDir::new().unwrap();
    let root = temp.path().join("checkpoints");
    let managed_sentinel = "MANAGED-API-KEY-SENTINEL-7f29";
    let user_sentinel = b"user-authored-secret-shaped-sentinel-91ab\n\0tail".to_vec();
    let document = serde_json::json!({
        "checkpoint": { "directory": root.to_string_lossy(), "retention": 3 },
        "llm_providers": { "api_key": managed_sentinel },
    });
    let store = ConfigStore::new(document.as_object().unwrap().clone());
    let backend = FileCheckpointBackend::open_default(namespace(), store)
        .await
        .expect("open_default");
    let (data, expected) = single_participant(&user_sentinel);
    let staging = backend.stage(data, &expected, None).await.unwrap();
    let generation = staging.commit().await.unwrap();

    let mut files = Vec::new();
    collect_files(&root, &mut files);
    let mut payload_seen = false;
    for (path, bytes) in &files {
        if path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.ends_with(".bin"))
        {
            payload_seen = true;
            assert_eq!(bytes, &user_sentinel, "participant payload is byte-exact");
        }
        assert!(
            !bytes
                .windows(managed_sentinel.len())
                .any(|window| window == managed_sentinel.as_bytes()),
            "managed configuration material never enters the namespace"
        );
        if path.file_name().and_then(|name| name.to_str()) == Some(MANIFEST_FILE) {
            assert!(
                !bytes.windows(user_sentinel.len()).any(|window| window == user_sentinel.as_slice()),
                "opaque payload bytes never enter the manifest"
            );
        }
    }
    assert!(payload_seen, "the opaque payload file is present");

    let directory = root
        .join("chatbot")
        .join(GENERATIONS_DIR)
        .join(format_generation_name(generation));
    std_fs::write(directory.join(MANIFEST_FILE), b"corrupt").unwrap();
    let error = backend.load_latest().await.unwrap_err();
    let rendered = format!("{error}");
    assert!(!rendered.contains(managed_sentinel));
    assert!(!rendered.contains("user-authored-secret-shaped-sentinel"));
    drop(backend);
}

#[tokio::test]
async fn home_sentinel_is_never_rendered_in_artifacts_or_errors() {
    let temp = TempDir::new().unwrap();
    let home_sentinel = "home-sentinel-c4d1";
    let home = temp.path().join(home_sentinel);
    let clock = Arc::new(TestClock::new());
    let fs = Arc::new(FaultFs::new());
    let sampler: Arc<dyn Fn() -> CoreResult<usize> + Send + Sync> = Arc::new(|| Ok(3));
    let backend = FileCheckpointBackend::open(
        namespace(),
        CheckpointConfig { directory: None, retention: 3 },
        sampler,
        Arc::new(FixedHome(Some(home.clone()))),
        fs,
        clock,
    )
    .await
    .unwrap();
    let (data, expected) = single_participant(b"home");
    let staging = backend.stage(data, &expected, None).await.unwrap();
    let generation = staging.commit().await.unwrap();
    let generations = home.join(".rcode/local/checkpoints/chatbot").join(GENERATIONS_DIR);
    let manifest = std_fs::read(
        generations
            .join(format_generation_name(generation))
            .join(MANIFEST_FILE),
    )
    .unwrap();
    assert!(!String::from_utf8_lossy(&manifest).contains(home_sentinel));

    std_fs::write(
        generations
            .join(format_generation_name(generation))
            .join(MANIFEST_FILE),
        b"corrupt",
    )
    .unwrap();
    let error = backend.load_latest().await.unwrap_err();
    assert!(!format!("{error}").contains(home_sentinel));
}

#[tokio::test]
async fn load_latest_returns_none_only_for_empty_namespace() {
    let harness = Harness::new(3).await;
    assert!(harness.backend.load_latest().await.unwrap().is_none());
    assert_eq!(commit_empty(&harness).await, 1);
    assert_eq!(harness.backend.load_latest().await.unwrap().unwrap().generation, 1);
}

#[tokio::test]
async fn abort_admitted_before_seal_is_tracked_and_only_removes_staging() {
    let harness = Harness::new(3).await;
    assert_eq!(commit_single(&harness, b"previous").await, 1);
    let (data, expected) = single_participant(b"abort me");
    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    let before = committed_names(&harness.generations_dir);
    staging.abort().await.unwrap();
    assert_eq!(committed_names(&harness.generations_dir), before);
    assert!(staging_names(&harness.generations_dir).is_empty());
    let loaded = harness.backend.load_latest().await.unwrap().unwrap();
    assert_eq!(loaded.generation, 1);
    assert_eq!(loaded.participants[0].payload.as_slice(), b"previous");
}

#[tokio::test]
async fn abort_cleanup_failure_returns_ok_and_startup_finishes_cleanup() {
    let harness = Harness::new(3).await;
    let (data, expected) = single_participant(b"abort failure");
    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    harness
        .fs
        .fail(FsOp::RemoveDirAll, PathMatch::Any, io::ErrorKind::Other);
    staging
        .abort()
        .await
        .expect("an abort cleanup failure is logged, not surfaced to the caller");
    assert_eq!(staging_names(&harness.generations_dir).len(), 1);
    assert!(committed_names(&harness.generations_dir).is_empty());

    harness.fs.clear_rules();
    harness.backend.release_lock().await.expect("release after the abort worker exits");
    let reopened = probe_open(&harness).await.expect("reopen for startup cleanup");
    assert!(staging_names(&harness.generations_dir).is_empty());
    assert!(reopened.load_latest().await.expect("empty namespace").is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_stage_calls_never_share_a_generation_or_slot() {
    let harness = Harness::new(3).await;
    let gate = harness.fs.gate(FsOp::CreateDir, PathMatch::Any);
    let backend = Arc::clone(&harness.backend);
    let (data, expected) = single_participant(b"first");
    let first = tokio::spawn(async move { backend.stage(data, &expected, None).await.map(|_| ()) });
    gate.wait_entered();
    let (data, expected) = single_participant(b"second");
    let second = harness
        .backend
        .stage(data.clone(), &expected, None)
        .await
        .err()
        .expect("a concurrent stage is rejected");
    assert!(matches!(second, CoreError::Checkpoint(_)));
    drop(data);
    gate.open();
    // The first stage completes; its handle is discarded by `map(|_| ())`, which drops the
    // idle staging handle locally and releases the slot.
    assert!(first.await.unwrap().is_ok());
    let (data, expected) = single_participant(b"third");
    let staging = harness.backend.stage(data, &expected, None).await.unwrap();
    assert_eq!(staging.commit().await.unwrap(), 1);
}
