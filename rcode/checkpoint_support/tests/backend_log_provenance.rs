//! Consumer-visible provenance regression for real file-backend worker logs.
//!
//! A controlled child installs a process-local `tracing` subscriber, exercises ordinary and
//! injected `CheckpointFs` warning/failure paths in the real `FileCheckpointBackend`, and
//! proves that managed configuration material, the resolved home path, and arbitrary
//! user-authored payload bytes never reach logs, errors, or the committed manifest. The
//! permitted user payload itself must remain byte-exact on disk and after restore.
//!
//! The subscriber is the child process's global default because the backend emits these
//! warnings from tracked `spawn_blocking` worker threads; a thread-local dispatcher would
//! make the capture vacuous.
//!
//! Spec: CSP-ACC-08, CSP-ACC-10, CSP-INV-06, CSP-EXC-06

use rcode_checkpoint_support::{
    CheckpointClock, CheckpointConfig, CheckpointFile, CheckpointFs, CheckpointNamespace,
    FileCheckpointBackend, FsMetadata, HomeDir, StdCheckpointFs, SystemCheckpointClock,
};
use rcode_core::{
    CheckpointBackend, CheckpointData, ConfigStore, CoreResult, ParticipantSnapshot,
    CHECKPOINT_FORMAT_VERSION,
};
use std::ffi::OsStr;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

const CHILD_ROOT_ENV: &str = "RCODE_CSP_LOG_PROVENANCE_ROOT";

/// Managed provider credential; never supplied to the backend except through `ConfigStore`.
const MANAGED_SENTINEL: &str = "managed-provider-api-key-sentinel-4b17";
/// Raw configuration value from another managed source.
const RAW_CONFIG_SENTINEL: &str = "raw-config-value-sentinel-77ea";
/// Directory-name sentinel under the injected child `HOME`.
const HOME_SENTINEL: &str = "home-sentinel-c4d1";
/// User-authored, secret-shaped content; preserved verbatim only in the opaque participant
/// payload and never copied into logs, errors, or metadata.
const USER_SENTINEL: &str = "sk-user-authored-pasted-credential-91ab";

const EXPECTED_WARNINGS: [&str; 4] = [
    "ignoring a non-directory checkpoint staging leftover",
    "checkpoint generation directory sync failed after commit",
    "failed to prune a checkpoint generation",
    "failed to remove a checkpoint staging directory",
];

/// Unignored acceptance test. The suite in the parent process only sees this test; all
/// process-global state (including the tracing subscriber and child environment) is confined
/// to an explicitly spawned child using `env_clear`, a temporary HOME, and a temporary cwd.
#[test]
fn worker_logs_and_errors_exclude_managed_and_home_material() {
    let temp = TempDir::new().expect("temporary root");
    let home = temp.path().join(format!("{HOME_SENTINEL}-home"));
    let cwd = temp.path().join("cwd");
    let tmp = temp.path().join("tmp");
    for directory in [&home, &cwd, &tmp] {
        std::fs::create_dir_all(directory).expect("prepare isolated child directory");
    }

    let mut command = Command::new(std::env::current_exe().expect("test executable"));
    command
        .arg("--exact")
        .arg("backend_log_provenance_child_probe")
        .arg("--ignored")
        .arg("--nocapture")
        .env_clear()
        .env(CHILD_ROOT_ENV, temp.path())
        .env("HOME", &home)
        .env("USERPROFILE", &home)
        .env("TMPDIR", &tmp)
        .env("TEMP", &tmp)
        .env("TMP", &tmp)
        .current_dir(&cwd);
    #[cfg(windows)]
    {
        if let Some(system_root) = std::env::var_os("SYSTEMROOT") {
            command.env("SYSTEMROOT", system_root);
        }
        if let Some(windir) = std::env::var_os("WINDIR") {
            command.env("WINDIR", windir);
        }
    }

    let output = command.output().expect("run isolated child probe");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        output.status.success(),
        "child probe failed; stdout: {stdout}; stderr: {stderr}"
    );

    let captured = stdout
        .lines()
        .find_map(|line| line.trim().strip_prefix("CSP_CAPTURED_EVENTS="))
        .and_then(|value| value.trim().parse::<usize>().ok())
        .expect("child reported a captured event count");
    assert!(
        captured >= EXPECTED_WARNINGS.len(),
        "expected at least {} captured worker events, got {captured}",
        EXPECTED_WARNINGS.len()
    );
    for warning in EXPECTED_WARNINGS {
        assert!(
            stdout.contains(warning),
            "child output is missing the captured warning: {warning}"
        );
    }
    for sentinel in [
        MANAGED_SENTINEL,
        RAW_CONFIG_SENTINEL,
        HOME_SENTINEL,
        USER_SENTINEL,
    ] {
        assert!(
            !stdout.contains(sentinel),
            "a sentinel leaked into the child's captured output"
        );
        assert!(
            !stderr.contains(sentinel),
            "a sentinel leaked into the child's error output"
        );
    }
    assert!(
        stdout.contains("CSP_USER_PAYLOAD_VERBATIM=1"),
        "child did not confirm byte-exact user-authored payload recovery"
    );
    assert!(
        stdout.contains("CSP_SENTINEL_ASSERTIONS=1"),
        "child did not confirm artifact and error sentinel absence"
    );
}

/// Helper executed only by the unignored acceptance test above. It is ignored in the ordinary
/// suite and spawned with `--ignored --nocapture` in a child whose environment is cleared
/// except for the temporary root, HOME, and TMPDIR.
#[ignore = "spawned as a child helper by the unignored log-provenance acceptance test"]
#[tokio::test]
async fn backend_log_provenance_child_probe() {
    let root = std::env::var_os(CHILD_ROOT_ENV)
        .expect("the child log-provenance probe must be spawned by its acceptance test");
    let root = PathBuf::from(root);
    let home = root.join(format!("{HOME_SENTINEL}-home"));
    std::fs::create_dir_all(&home).expect("temporary child home");

    let captured = CapturedLogs::default();
    tracing::subscriber::set_global_default(CaptureSubscriber {
        captured: captured.clone(),
        next_span: AtomicU64::new(0),
    })
    .expect("install the child-local tracing subscriber");

    let namespace = CheckpointNamespace::new("chatbot").expect("valid namespace");
    let namespace_root =
        home.join(".rcode").join("local").join("checkpoints").join(namespace.as_str());
    let generations = namespace_root.join("generations");
    std::fs::create_dir_all(&generations).expect("prepare startup staging leftover");
    std::fs::write(generations.join(".staging-leftover"), b"leftover")
        .expect("write startup staging leftover");

    // Phase A: production `open_default` reads the managed configuration snapshot and
    // resolves `~` through `HOME`; the real filesystem emits a startup cleanup warning.
    let document = serde_json::json!({
        "checkpoint": { "retention": 3 },
        "llm_providers": { "api_key": MANAGED_SENTINEL },
        "config_loader": { "path": RAW_CONFIG_SENTINEL },
    });
    let store = ConfigStore::new(document.as_object().expect("object root").clone());
    let snapshot = store.current();
    let managed_present = snapshot
        .raw_section("llm_providers")
        .and_then(|section| section.get("api_key"))
        .and_then(|value| value.as_str());
    assert!(
        managed_present == Some(MANAGED_SENTINEL),
        "the managed credential is genuinely present in trusted in-memory configuration"
    );
    let raw_config_present = snapshot
        .raw_section("config_loader")
        .and_then(|section| section.get("path"))
        .and_then(|value| value.as_str());
    assert!(
        raw_config_present == Some(RAW_CONFIG_SENTINEL),
        "the raw configuration sentinel is genuinely present in trusted in-memory configuration"
    );
    drop(snapshot);
    let backend = FileCheckpointBackend::open_default(namespace, store)
        .await
        .expect("open the real file backend");

    let user_payload = user_payload();
    let (data, expected) = single_participant("agent_runtime", 7, &user_payload);
    let staging = backend.stage(data, &expected, None).await.expect("stage phase A");
    let generation = staging.commit().await.expect("commit phase A");
    assert_eq!(generation, 1, "first committed generation");

    let loaded = backend.load_latest().await.expect("load phase A").expect("a generation");
    assert_eq!(loaded.generation, 1);
    assert_eq!(loaded.participants.len(), 1);
    assert!(
        loaded.participants[0].payload == user_payload,
        "the restored participant payload is byte-exact"
    );
    assert!(
        contains(&loaded.participants[0].payload, USER_SENTINEL.as_bytes()),
        "the user-authored sentinel is present in the restored payload"
    );

    let generation_dir = generations.join(format!("{generation:020}"));
    let manifest_path = generation_dir.join("manifest.json");
    let manifest = std::fs::read(&manifest_path).expect("read committed manifest");
    assert_sentinels_absent(&manifest, "committed manifest");

    let files = scan_files(&namespace_root);
    let mut payload_seen = false;
    for (path, bytes) in &files {
        // Payload files are user-owned opaque bytes. The test asserts exact recovery and
        // managed-source absence; it never classifies, filters, or redacts user content.
        if is_in_payload_directory(path) {
            if path.file_name().and_then(|name| name.to_str()) == Some("agent_runtime.bin") {
                payload_seen = true;
                assert!(
                    bytes.as_slice() == user_payload.as_slice(),
                    "the on-disk user-authored payload is byte-exact"
                );
                assert!(
                    contains(bytes, USER_SENTINEL.as_bytes()),
                    "the user-authored sentinel is present byte-for-byte in its payload"
                );
                assert_managed_sentinels_absent(bytes, "committed participant payload");
            }
            continue;
        }
        assert_sentinels_absent(bytes, "non-payload checkpoint artifact");
    }
    assert!(payload_seen, "the committed participant payload file exists");

    // A real failure path must also keep its rendered error value-free.
    std::fs::write(&manifest_path, b"corrupt").expect("corrupt manifest for error rendering");
    let error = backend.load_latest().await.expect_err("corrupt manifest must fail");
    assert_sentinels_absent(format!("{error}").as_bytes(), "rendered restore error");
    backend.release_lock().await.expect("release phase A lock");
    drop(backend);

    // Phase B: inject representative deterministic maintenance failures through the public
    // `CheckpointFs` seam and verify their worker warnings stay value-free. The `~` expansion
    // also goes through an injected home whose path carries the home sentinel.
    let injected_home_root = root.join(format!("{HOME_SENTINEL}-injected-fault-home"));
    let fault_root = injected_home_root.join(".rcode").join("local").join("checkpoints");
    let (fs, flags) = LogFaultFs::new();
    let retention: Arc<dyn Fn() -> CoreResult<usize> + Send + Sync> = Arc::new(|| Ok(1));
    let injected_home: Arc<dyn HomeDir> = Arc::new(FixedHome(Some(injected_home_root)));
    let injected_fs: Arc<dyn CheckpointFs> = Arc::new(fs);
    let clock: Arc<dyn CheckpointClock> = Arc::new(SystemCheckpointClock);
    let faults = FileCheckpointBackend::open(
        CheckpointNamespace::new("faults").expect("valid namespace"),
        CheckpointConfig { directory: None, retention: 1 },
        retention,
        injected_home,
        injected_fs,
        clock,
    )
    .await
    .expect("open the fault-injected backend");

    assert_eq!(
        commit_payload(&faults, b"fault phase one").await.expect("commit fault one"),
        1
    );

    let (data, expected) = single_participant("agent_runtime", 1, b"fault phase two");
    let staging = faults.stage(data, &expected, None).await.expect("stage fault two");
    flags.sync_generations.store(true, Ordering::SeqCst);
    assert_eq!(staging.commit().await.expect("commit fault two"), 2);
    flags.sync_generations.store(false, Ordering::SeqCst);

    let (data, expected) = single_participant("agent_runtime", 1, b"fault phase three");
    let staging = faults.stage(data, &expected, None).await.expect("stage fault three");
    flags.remove_generation.store(true, Ordering::SeqCst);
    assert_eq!(staging.commit().await.expect("commit fault three"), 3);
    flags.remove_generation.store(false, Ordering::SeqCst);

    let (data, expected) = single_participant("agent_runtime", 7, b"fault phase four");
    let staging = faults.stage(data, &expected, None).await.expect("stage fault four");
    flags.rename_staging.store(true, Ordering::SeqCst);
    flags.remove_staging.store(true, Ordering::SeqCst);
    let error = staging.commit().await.expect_err("injected staging rename failure");
    flags.rename_staging.store(false, Ordering::SeqCst);
    flags.remove_staging.store(false, Ordering::SeqCst);
    assert_sentinels_absent(format!("{error}").as_bytes(), "rendered commit error");

    let loaded = faults.load_latest().await.expect("load after faults").expect("a generation");
    assert_eq!(loaded.generation, 3, "the prior generation stays authoritative");
    let fault_generations = fault_root.join("faults").join("generations");
    let latest_dir = fault_generations.join(format!("{:020}", loaded.generation));
    let latest_manifest =
        std::fs::read(latest_dir.join("manifest.json")).expect("read latest manifest");
    assert_sentinels_absent(&latest_manifest, "fault-phase manifest");
    for (path, bytes) in scan_files(&fault_root.join("faults")) {
        if is_in_payload_directory(&path) {
            assert_managed_sentinels_absent(&bytes, "fault-phase participant payload");
            continue;
        }
        assert_sentinels_absent(&bytes, "fault-phase non-payload artifact");
    }

    std::fs::write(latest_dir.join("manifest.json"), b"corrupt")
        .expect("corrupt latest fault manifest");
    let error = faults.load_latest().await.expect_err("corrupt fault manifest must fail");
    assert_sentinels_absent(format!("{error}").as_bytes(), "rendered fault restore error");
    faults.release_lock().await.expect("release phase B lock");

    let logs = captured.lines();
    let log_text = logs.join("\n");
    assert!(!logs.is_empty(), "the child captured actual tracing events");
    assert!(
        log_text.contains("rcode_checkpoint_support::backend"),
        "the captured events originate in the real file backend"
    );
    assert!(
        logs.len() >= EXPECTED_WARNINGS.len(),
        "expected at least {} worker warning events, captured {}",
        EXPECTED_WARNINGS.len(),
        logs.len()
    );
    for warning in EXPECTED_WARNINGS {
        assert!(log_text.contains(warning), "missing captured worker warning: {warning}");
    }
    assert_sentinels_absent(log_text.as_bytes(), "captured tracing output");

    for line in &logs {
        println!("CSP_LOG: {line}");
    }
    println!("CSP_CAPTURED_EVENTS={}", logs.len());
    println!("CSP_USER_PAYLOAD_VERBATIM=1");
    println!("CSP_SENTINEL_ASSERTIONS=1");
}

fn user_payload() -> Vec<u8> {
    let mut payload = Vec::new();
    payload.extend_from_slice(USER_SENTINEL.as_bytes());
    payload.extend_from_slice(b"\n\0\xff opaque tail\n");
    payload.extend_from_slice(b"{\"role\":\"user\",\"content\":\"keep verbatim\"}");
    payload
}

fn single_participant(
    participant_id: &str,
    schema_version: u32,
    payload: &[u8],
) -> (CheckpointData, Vec<String>) {
    let participants = vec![ParticipantSnapshot {
        participant_id: participant_id.to_string(),
        schema_version,
        payload: payload.to_vec(),
    }];
    let expected = vec![participant_id.to_string()];
    (
        CheckpointData {
            format_version: CHECKPOINT_FORMAT_VERSION,
            generation: 0,
            participants,
        },
        expected,
    )
}

async fn commit_payload(backend: &FileCheckpointBackend, payload: &[u8]) -> CoreResult<u64> {
    let (data, expected) = single_participant("agent_runtime", 1, payload);
    let staging = backend.stage(data, &expected, None).await?;
    staging.commit().await
}

/// Asserts that no sentinel leaked into non-payload artifacts, logs, or errors. This is
/// never applied to a user-owned participant payload: user-authored bytes, including
/// secret-shaped text, are permitted verbatim there.
fn assert_sentinels_absent(bytes: &[u8], location: &str) {
    assert_managed_sentinels_absent(bytes, location);
    assert!(
        !contains(bytes, USER_SENTINEL.as_bytes()),
        "a user-authored sentinel leaked into {location}"
    );
}

/// Asserts that application-managed/config/home material is absent. Payload files use this
/// helper only; the user-authored sentinel is positively asserted in its own payload and is
/// never filtered out of payload bytes.
fn assert_managed_sentinels_absent(bytes: &[u8], location: &str) {
    for sentinel in [MANAGED_SENTINEL, RAW_CONFIG_SENTINEL, HOME_SENTINEL] {
        assert!(
            !contains(bytes, sentinel.as_bytes()),
            "a managed-source sentinel leaked into {location}"
        );
    }
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|window| window == needle)
}

fn is_in_payload_directory(path: &Path) -> bool {
    path.parent()
        .and_then(|parent| parent.file_name())
        .and_then(|name| name.to_str())
        == Some("payloads")
}

fn scan_files(root: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files = Vec::new();
    collect_files(root, &mut files);
    files
}

fn collect_files(root: &Path, files: &mut Vec<(PathBuf, Vec<u8>)>) {
    for entry in std::fs::read_dir(root).expect("scan checkpoint directory") {
        let entry = entry.expect("scan checkpoint entry");
        let path = entry.path();
        let file_type = entry.file_type().expect("scan checkpoint entry type");
        if file_type.is_dir() {
            collect_files(&path, files);
        } else if file_type.is_file() {
            let bytes = std::fs::read(&path).expect("read checkpoint artifact");
            files.push((path, bytes));
        }
    }
}

#[derive(Clone)]
struct CapturedLogs(Arc<Mutex<Vec<String>>>);

impl Default for CapturedLogs {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Vec::new())))
    }
}

impl CapturedLogs {
    fn push(&self, line: String) {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(line);
    }

    fn lines(&self) -> Vec<String> {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }
}

struct CaptureSubscriber {
    captured: CapturedLogs,
    next_span: AtomicU64,
}

impl Subscriber for CaptureSubscriber {
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(self.next_span.fetch_add(1, Ordering::Relaxed) + 1)
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut visitor = FieldCapture { fields: Vec::new() };
        event.record(&mut visitor);
        let mut line = format!("{} {}", event.metadata().level(), event.metadata().target());
        for (name, value) in visitor.fields {
            line.push(' ');
            line.push_str(&name);
            line.push('=');
            line.push_str(&value);
        }
        self.captured.push(line);
    }

    fn enter(&self, _span: &Id) {}

    fn exit(&self, _span: &Id) {}
}

struct FieldCapture {
    fields: Vec<(String, String)>,
}

impl Visit for FieldCapture {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        self.fields.push((field.name().to_string(), format!("{value:?}")));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.fields.push((field.name().to_string(), value.to_string()));
    }
}

struct FixedHome(Option<PathBuf>);

impl HomeDir for FixedHome {
    fn home(&self) -> Option<PathBuf> {
        self.0.clone()
    }
}

struct FaultFlags {
    sync_generations: AtomicBool,
    remove_generation: AtomicBool,
    rename_staging: AtomicBool,
    remove_staging: AtomicBool,
}

impl Default for FaultFlags {
    fn default() -> Self {
        Self {
            sync_generations: AtomicBool::new(false),
            remove_generation: AtomicBool::new(false),
            rename_staging: AtomicBool::new(false),
            remove_staging: AtomicBool::new(false),
        }
    }
}

struct LogFaultFs {
    inner: StdCheckpointFs,
    flags: Arc<FaultFlags>,
}

impl LogFaultFs {
    fn new() -> (Self, Arc<FaultFlags>) {
        let flags = Arc::new(FaultFlags::default());
        (Self { inner: StdCheckpointFs, flags: Arc::clone(&flags) }, flags)
    }
}

struct DelegateFile(Box<dyn CheckpointFile>);

impl CheckpointFile for DelegateFile {
    fn write_all(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.0.write_all(bytes)
    }

    fn sync_all(&mut self) -> io::Result<()> {
        self.0.sync_all()
    }
}

impl CheckpointFs for LogFaultFs {
    fn create_dir_all(&self, path: &Path, mode: u32) -> io::Result<()> {
        self.inner.create_dir_all(path, mode)
    }

    fn create_dir(&self, path: &Path, mode: u32) -> io::Result<()> {
        self.inner.create_dir(path, mode)
    }

    fn create_new(&self, path: &Path, mode: u32) -> io::Result<Box<dyn CheckpointFile>> {
        Ok(Box::new(DelegateFile(self.inner.create_new(path, mode)?)))
    }

    fn read(&self, path: &Path) -> io::Result<Vec<u8>> {
        self.inner.read(path)
    }

    fn metadata(&self, path: &Path) -> io::Result<FsMetadata> {
        self.inner.metadata(path)
    }

    fn read_dir(&self, path: &Path) -> io::Result<Vec<String>> {
        self.inner.read_dir(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        if self.flags.rename_staging.load(Ordering::SeqCst) && is_staging_path(from) {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                "injected staging rename failure",
            ));
        }
        self.inner.rename(from, to)
    }

    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        if self.flags.sync_generations.load(Ordering::SeqCst) && is_generations_dir(path) {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                "injected generation directory sync failure",
            ));
        }
        self.inner.sync_dir(path)
    }

    fn remove_dir_all(&self, path: &Path) -> io::Result<()> {
        if self.flags.remove_staging.load(Ordering::SeqCst) && is_staging_path(path) {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                "injected staging cleanup failure",
            ));
        }
        if self.flags.remove_generation.load(Ordering::SeqCst) && is_committed_generation_path(path)
        {
            return Err(io::Error::new(
                io::ErrorKind::Other,
                "injected generation retention failure",
            ));
        }
        self.inner.remove_dir_all(path)
    }
}

fn is_staging_path(path: &Path) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| name.starts_with(".staging-"))
}

fn is_generations_dir(path: &Path) -> bool {
    path.file_name() == Some(OsStr::new("generations"))
}

fn is_committed_generation_path(path: &Path) -> bool {
    let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
        return false;
    };
    let Some(parent) = path
        .parent()
        .and_then(|parent| parent.file_name())
        .and_then(|name| name.to_str())
    else {
        return false;
    };
    parent == "generations"
        && name.len() == 20
        && name.bytes().all(|byte| byte.is_ascii_digit())
}
