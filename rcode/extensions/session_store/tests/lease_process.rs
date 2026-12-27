//! Cross-process lease regressions over the public extension API (`STR-ACC-08`, `STR-ACC-09`).
//!
//! The parent test starts this same test binary with `--exact lease_holder_child`, which
//! acquires a real JSONL lease in a separate process, announces readiness on stdout, and
//! blocks on stdin until the parent allows release. No sleeps or polling are used to
//! synchronize; readiness and release are explicit pipe messages.

use rcode_core::{
    CheckpointParticipant, CheckpointParticipation, ConfigDocument, CoreError, CoreResult,
    Extension, Scope,
};
use rcode_protocol::{
    AgentId, DialogMessage, ModelFieldPatch, ModelSpec, OperationContext, OperationResult,
    SessionCloseOutcome, SessionController, SessionDeleteOutcome, SessionId, SessionMeta,
    SessionModelConfig, SessionModelPatch, SessionStore, StoreDeleteOutcome, StoreModelPatchOutcome,
    TurnCancelOutcome, TurnCompletedEvent, TurnId, TurnMetricsSummary,
};
use rcode_session_store::SessionStoreExtension;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::future::Future;
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::pin::Pin;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

const CHILD_DIR_ENV: &str = "RCODE_SESSION_STORE_CHILD_DIR";
const CHILD_SESSION_ENV: &str = "RCODE_SESSION_STORE_CHILD_SESSION";
const CHILD_PATCH_FIELD_ENV: &str = "RCODE_SESSION_STORE_CHILD_PATCH_FIELD";
const CHILD_READY: &str = "SESSION_STORE_CHILD_READY";
const TIMEOUT: Duration = Duration::from_secs(20);

fn config_document(data_dir: &Path) -> ConfigDocument {
    let mut document = ConfigDocument::new();
    document.insert(
        "session_store".to_string(),
        serde_json::json!({
            "backend": "jsonl",
            "data_dir": data_dir.display().to_string(),
            "fsync_on_append": false,
        }),
    );
    document
}

async fn open_extension(
    data_dir: &Path,
) -> (Scope, Arc<SessionStoreExtension>, Arc<dyn SessionStore>) {
    let scope = Scope::new_root(config_document(data_dir));
    let extension = Arc::new(SessionStoreExtension::new());
    extension.init(&scope).await.expect("extension init");
    scope.config_store().freeze_startup().expect("freeze config store");
    extension.post_init(&scope).await.expect("extension post-init");
    let store = scope
        .require_service::<dyn SessionStore>()
        .expect("SessionStore service registered");
    (scope, extension, store)
}

async fn open_store(data_dir: &Path) -> (Scope, Arc<dyn SessionStore>) {
    let (scope, _extension, store) = open_extension(data_dir).await;
    (scope, store)
}

/// Minimal liveness source for checkpoint capture. The child never uses it; only the parent
/// selects the session whose lease the child holds.
struct SingleSessionController {
    meta: SessionMeta,
}

fn controller_error() -> CoreError {
    CoreError::Checkpoint("test SessionController method is unused".to_string())
}

#[async_trait::async_trait]
impl SessionController for SingleSessionController {
    async fn create_session(
        &self,
        _operation: OperationContext,
        _title: Option<String>,
        _tags: Vec<String>,
        _metadata: BTreeMap<String, String>,
        _directory: Option<std::path::PathBuf>,
        _role: Option<String>,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        Err(controller_error())
    }

    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(vec![self.meta.clone()])
    }

    async fn attach_session(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        Err(controller_error())
    }

    async fn close_session(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _reason: String,
    ) -> CoreResult<OperationResult<SessionCloseOutcome>> {
        Err(controller_error())
    }

    async fn delete_session_confirmed(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionDeleteOutcome>> {
        Err(controller_error())
    }

    async fn update_session_metadata(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        Err(controller_error())
    }

    async fn patch_session_model(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _patch: SessionModelPatch,
    ) -> CoreResult<OperationResult<StoreModelPatchOutcome>> {
        Err(controller_error())
    }

    async fn cancel_turn(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _turn_id: Option<&TurnId>,
    ) -> CoreResult<OperationResult<TurnCancelOutcome>> {
        Err(controller_error())
    }

    async fn submit_turn_and_wait(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _turn_id: TurnId,
        _input: String,
        _source_frontend: String,
    ) -> CoreResult<OperationResult<TurnCompletedEvent>> {
        Err(controller_error())
    }

    async fn load_turn_metrics_summary(
        &self,
        _session_id: &SessionId,
    ) -> CoreResult<Option<TurnMetricsSummary>> {
        Ok(None)
    }
}

fn meta(session_id: &SessionId, created_at_ms: u64) -> SessionMeta {
    SessionMeta {
        session_id: session_id.clone(),
        title: Some(format!("session {}", session_id.0)),
        created_at_ms,
        directory: None,
        tags: vec!["cross-process".to_string()],
        metadata: BTreeMap::new(),
        extra: serde_json::Map::<String, Value>::new(),
    }
}

fn assert_external<T>(result: CoreResult<T>, operation: &str) {
    match result {
        Err(CoreError::External { extension, message }) => {
            assert_eq!(extension, "session_store", "{operation}: extension identity");
            assert!(!message.is_empty(), "{operation}: empty error message");
        }
        Err(other) => panic!("{operation}: expected CoreError::External, got {other:?}"),
        Ok(_) => panic!("{operation}: expected CoreError::External, got Ok"),
    }
}

async fn must_complete<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(TIMEOUT, future)
        .await
        .expect("operation did not complete before the safety timeout")
}

/// Polls a lease-acquisition future exactly once and asserts it is still pending.
async fn assert_pending<F: Future>(future: &mut Pin<Box<F>>, operation: &str) {
    tokio::select! {
        biased;
        _ = &mut *future => panic!("{operation}: completed while the child held the lease"),
        _ = std::future::ready(()) => {}
    }
}

struct ChildHolder {
    child: Child,
}

impl ChildHolder {
    fn spawn(data_dir: &Path, session_id: &SessionId) -> Self {
        let executable = std::env::current_exe().expect("current test executable");
        let child = Command::new(executable)
            .arg("--exact")
            .arg("lease_holder_child")
            .arg("--ignored")
            .arg("--nocapture")
            .env(CHILD_DIR_ENV, data_dir)
            .env(CHILD_SESSION_ENV, session_id.0.as_str())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn lease holder child");
        Self { child }
    }
    fn spawn_model_patch(data_dir: &Path, session_id: &SessionId, field: &str) -> Self {
        let executable = std::env::current_exe().expect("current test executable");
        let child = Command::new(executable)
            .arg("--exact")
            .arg("model_patch_child")
            .arg("--ignored")
            .arg("--nocapture")
            .env(CHILD_DIR_ENV, data_dir)
            .env(CHILD_SESSION_ENV, session_id.0.as_str())
            .env(CHILD_PATCH_FIELD_ENV, field)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .expect("spawn model-patch child");
        Self { child }
    }


    fn take_stdout(&mut self) -> BufReader<std::process::ChildStdout> {
        BufReader::new(self.child.stdout.take().expect("child stdout pipe"))
    }

    fn wait_until_ready(&mut self, stdout: &mut BufReader<std::process::ChildStdout>) {
        let mut line = String::new();
        loop {
            line.clear();
            let read = stdout.read_line(&mut line).expect("read child readiness");
            if read == 0 {
                let status = self.child.wait().expect("wait for failed child");
                panic!("child exited before readiness: {status}");
            }
            if line.contains(CHILD_READY) {
                return;
            }
        }
    }

    fn release(&mut self) {
        let stdin = self.child.stdin.as_mut().expect("child stdin pipe");
        writeln!(stdin, "release").expect("send release control message");
        stdin.flush().expect("flush release control message");
    }

    fn wait_success(&mut self) {
        let status = self.child.wait().expect("wait for child");
        assert!(status.success(), "lease holder child failed: {status}");
    }
}

impl Drop for ChildHolder {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[cfg(unix)]
fn file_inode(path: &Path) -> u64 {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path).expect("lock file metadata").ino()
}

/// Child-process helper body. It is ignored in normal runs and spawned with `--ignored`.
#[tokio::test]
#[ignore = "spawned as a helper child process by the cross-process lease tests"]
async fn lease_holder_child() {
    let Some(data_dir) = std::env::var_os(CHILD_DIR_ENV) else {
        return;
    };
    let session_id =
        std::env::var(CHILD_SESSION_ENV).expect("child session environment variable");
    let (_scope, store) = open_store(Path::new(&data_dir)).await;
    let session = SessionId::new(session_id);
    let lease = store.lease_session(&session).await.expect("child lease");

    println!("{CHILD_READY}");
    std::io::stdout().flush().expect("flush child readiness");

    let mut control = String::new();
    std::io::stdin().read_line(&mut control).expect("read child control");
    assert!(control.starts_with("release"), "unexpected child control message");
    lease.release().await.expect("child release");
}
/// Child-process helper body for one model-field patch. The parent holds the session lease until
/// each cooperating process has polled its patch and confirmed it is waiting on that lease.
#[tokio::test]
#[ignore = "spawned as a helper child process by the cross-process model-patch test"]
async fn model_patch_child() {
    let Some(data_dir) = std::env::var_os(CHILD_DIR_ENV) else {
        return;
    };
    let session_id =
        std::env::var(CHILD_SESSION_ENV).expect("child session environment variable");
    let field = std::env::var(CHILD_PATCH_FIELD_ENV).expect("child patch field environment variable");
    let (_scope, store) = open_store(Path::new(&data_dir)).await;
    let session = SessionId::new(session_id);
    let patch = match field.as_str() {
        "primary" => SessionModelPatch {
            primary: ModelFieldPatch::Set(test_model("process/primary:default")),
            fallbacks: ModelFieldPatch::Preserve,
        },
        "fallbacks" => SessionModelPatch {
            primary: ModelFieldPatch::Preserve,
            fallbacks: ModelFieldPatch::Set(vec![test_model("process/fallback:default")]),
        },
        other => panic!("unknown model-patch field {other:?}"),
    };
    let mut operation = Box::pin(store.patch_session_model(&session, patch));
    assert_pending(&mut operation, "parent-held model-patch lease").await;

    println!("{CHILD_READY}");
    std::io::stdout().flush().expect("flush child readiness");
    let mut control = String::new();
    std::io::stdin().read_line(&mut control).expect("read child control");
    assert!(control.starts_with("release"), "unexpected child control message");
    assert!(
        must_complete(operation)
            .await
            .expect("cross-process model patch")
            .changed,
        "each disjoint model patch must commit"
    );
}

/// A cooperating child process serializes with this process on the same session, distinct
/// sessions proceed in parallel, delete waits for the child's release, and the stable sibling
/// lock file survives deletion with unchanged bytes and path identity (`STR-ACC-08`,
/// `STR-ACC-09`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_cross_process_lease_serializes_and_preserves_lock_file() {
    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().join("store");
    let (_scope, store) = open_store(&data_dir).await;
    let session = SessionId::new("cross-process");
    let other = SessionId::new("cross-process-other");
    let agent = AgentId::new("main");
    store.create_session(meta(&session, 1)).await.expect("create session");
    store.create_session(meta(&other, 2)).await.expect("create other session");

    let sessions_root = data_dir.join("sessions");
    let lock_path = sessions_root.join("cross-process.lock");
    let session_root = sessions_root.join("cross-process");
    assert!(tokio::fs::metadata(&lock_path).await.is_ok(), "lock file must exist");
    std::fs::write(&lock_path, b"cross-process-marker").expect("seed lock file bytes");
    #[cfg(unix)]
    let original_inode = file_inode(&lock_path);

    let mut child = ChildHolder::spawn(&data_dir, &session);
    let mut stdout = child.take_stdout();
    child.wait_until_ready(&mut stdout);

    let mut queued = Box::pin(store.lease_session(&session));
    assert_pending(&mut queued, "child-held lease").await;
    drop(queued);

    let mut load = Box::pin(store.load_session(&session));
    assert_pending(&mut load, "standalone load while child holds the lease").await;
    drop(load);

    let mut duplicate = Box::pin(store.create_session(meta(&session, 9)));
    assert_pending(&mut duplicate, "duplicate create while child holds the lease").await;
    drop(duplicate);

    let other_lease = must_complete(store.lease_session(&other))
        .await
        .expect("distinct session proceeds while the child holds the first");
    other_lease
        .append_message(&agent, DialogMessage::user("parallel", 3))
        .await
        .expect("append distinct session");
    must_complete(other_lease.release()).await.expect("release distinct session");

    let listed = must_complete(store.list_sessions()).await.expect("passive list");
    assert_eq!(listed.len(), 2, "passive list sees stored sessions, not liveness");
    for listed_meta in &listed {
        assert!(
            !listed_meta.session_id.0.ends_with(".lock"),
            "lock files must never be listed as sessions"
        );
    }

    let mut delete = Box::pin(store.delete_session(&session));
    assert_pending(&mut delete, "delete while child holds the lease").await;

    child.release();
    child.wait_success();
    assert_eq!(
        must_complete(delete).await.expect("delete after child release"),
        StoreDeleteOutcome::Deleted
    );

    assert!(!session_root.exists(), "delete removes only the session directory");
    assert!(lock_path.exists(), "delete must not unlink the sibling lock file");
    assert_eq!(
        std::fs::read(&lock_path).expect("lock file bytes after delete"),
        b"cross-process-marker".as_slice(),
        "the lock file must never be truncated or re-created by delete"
    );
    #[cfg(unix)]
    assert_eq!(file_inode(&lock_path), original_inode, "lock file inode must stay stable");

    assert_external(
        must_complete(store.lease_session(&session)).await,
        "lease deleted session",
    );
    assert_external(
        must_complete(store.load_session(&session)).await,
        "load deleted session",
    );

    store.create_session(meta(&session, 10)).await.expect("recreate session");
    let reused = must_complete(store.lease_session(&session))
        .await
        .expect("re-created session reuses the lock safely");
    reused
        .append_message(&agent, DialogMessage::user("after-recreate", 4))
        .await
        .expect("append after recreate");
    must_complete(reused.release()).await.expect("release re-created lease");

    assert_eq!(
        std::fs::read(&lock_path).expect("lock file bytes after recreate"),
        b"cross-process-marker".as_slice()
    );
    #[cfg(unix)]
    assert_eq!(file_inode(&lock_path), original_inode);

    let history_lease = must_complete(store.lease_session(&session))
        .await
        .expect("history lease");
    let history = history_lease.load_messages(&agent).await.expect("history");
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].content, "after-recreate");
    must_complete(history_lease.release()).await.expect("release history lease");
}

/// After the child owns the kernel lock, a queued acquisition can be dropped without
/// releasing the child's lock; a later acquisition succeeds only after the child exits
/// (`STR-ACC-09`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_cross_process_cancelled_waiter_keeps_child_holder() {
    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().join("store");
    let (_scope, store) = open_store(&data_dir).await;
    let session = SessionId::new("cross-process-cancel");
    let agent = AgentId::new("main");
    store.create_session(meta(&session, 1)).await.expect("create session");

    let mut child = ChildHolder::spawn(&data_dir, &session);
    let mut stdout = child.take_stdout();
    child.wait_until_ready(&mut stdout);

    {
        let mut queued = Box::pin(store.lease_session(&session));
        assert_pending(&mut queued, "queued acquisition").await;
        drop(queued);
    }

    // The child still owns the lock: a fresh acquisition must remain pending.
    let mut still_blocked = Box::pin(store.lease_session(&session));
    assert_pending(&mut still_blocked, "acquisition after cancelled waiter").await;
    drop(still_blocked);

    child.release();
    child.wait_success();

    let acquired = must_complete(store.lease_session(&session))
        .await
        .expect("acquisition after child exit");
    acquired
        .append_message(&agent, DialogMessage::user("after-child", 2))
        .await
        .expect("append after child exit");
    must_complete(acquired.release()).await.expect("release acquired");
}

/// A real child process holds the selected session lease, so checkpoint capture must block
/// until that child releases. The parent polls exactly once, releases through the existing
/// stdin pipe, then completes capture and verifies the snapshot and lease cleanup
/// (`STR-ACC-13`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_cross_process_checkpoint_capture_waits_for_child_lease() {
    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().join("store");
    let (scope, extension, store) = open_extension(&data_dir).await;
    let session = SessionId::new("cross-process-checkpoint");
    let agent = AgentId::new("main");
    let session_meta = meta(&session, 1);
    store
        .create_session(session_meta.clone())
        .await
        .expect("create checkpoint session");

    let lease = must_complete(store.lease_session(&session))
        .await
        .expect("lease for pre-capture history");
    lease
        .append_message(&agent, DialogMessage::user("pre-capture", 2))
        .await
        .expect("append pre-capture history");
    must_complete(lease.release()).await.expect("release pre-capture lease");

    let controller: Arc<dyn SessionController> = Arc::new(SingleSessionController {
        meta: session_meta.clone(),
    });
    scope
        .register_service::<dyn SessionController>(controller)
        .expect("register checkpoint controller");
    let participant: Arc<dyn CheckpointParticipant> = match extension.checkpoint_participation() {
        CheckpointParticipation::Participant(participant) => participant,
        CheckpointParticipation::Stateless => {
            panic!("session_store must declare a stateful checkpoint participant")
        }
    };

    let mut child = ChildHolder::spawn(&data_dir, &session);
    let mut stdout = child.take_stdout();
    child.wait_until_ready(&mut stdout);

    let mut capture = Box::pin(participant.capture(&scope));
    assert_pending(
        &mut capture,
        "checkpoint capture while the child holds the selected lease",
    )
    .await;

    child.release();
    child.wait_success();
    let payload = must_complete(capture)
        .await
        .expect("checkpoint capture after child release");

    let payload: Value = serde_json::from_slice(&payload).expect("checkpoint payload JSON");
    assert_eq!(payload["backend"].as_str(), Some("jsonl"));
    let sessions = payload["sessions"].as_array().expect("sessions array");
    assert_eq!(sessions.len(), 1);
    let snapshot = &sessions[0];
    let captured_meta: SessionMeta =
        serde_json::from_value(snapshot["meta"].clone()).expect("captured metadata");
    assert_eq!(captured_meta, session_meta);
    let agents = snapshot["agents"].as_array().expect("agents array");
    assert_eq!(agents.len(), 1);
    assert_eq!(agents[0]["agent_id"].as_str(), Some("main"));
    let messages = agents[0]["messages"].as_array().expect("messages array");
    assert_eq!(messages.len(), 1);
    assert_eq!(messages[0]["content"].as_str(), Some("pre-capture"));

    let files = snapshot["files"].as_array().expect("files array");
    assert_eq!(
        files
            .iter()
            .map(|file| file["relative_path"].as_str().expect("relative path"))
            .collect::<Vec<_>>(),
        vec!["agents/main.jsonl", "meta.json"]
    );
    let session_root = data_dir.join("sessions").join(session.0.as_str());
    for file in files {
        let relative = file["relative_path"].as_str().expect("relative path");
        let bytes = std::fs::read(session_root.join(relative)).expect("read captured file");
        assert_eq!(
            file["byte_len"].as_u64(),
            Some(bytes.len() as u64),
            "byte length for {relative}"
        );
        let expected: [u8; 32] =
            serde_json::from_value(file["sha256"].clone()).expect("sha256 array");
        let actual: [u8; 32] = Sha256::digest(&bytes).into();
        assert_eq!(expected, actual, "digest for {relative}");
    }

    // Capture released the selected lease, so the parent can reacquire and release it.
    let probe = must_complete(store.lease_session(&session))
        .await
        .expect("lease after completed checkpoint capture");
    let history = probe.load_messages(&agent).await.expect("load after capture");
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].content, "pre-capture");
    must_complete(probe.release())
        .await
        .expect("release probe after capture");
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn jsonl_cross_process_disjoint_model_patches_preserve_both_fields() {
    let temp = tempfile::tempdir().expect("temp dir");
    let data_dir = temp.path().join("store");
    let (_scope, store) = open_store(&data_dir).await;
    let session = SessionId::new("cross-process-model-patch");
    let mut initial_meta = meta(&session, 1);
    SessionModelConfig {
        primary: Some(test_model("initial/primary:default")),
        fallbacks: vec![test_model("initial/fallback:default")],
    }
    .apply_to_metadata(&mut initial_meta.metadata);
    store.create_session(initial_meta.clone()).await.expect("create model-patch session");

    let held = must_complete(store.lease_session(&session)).await.expect("hold parent lease");
    let mut primary = ChildHolder::spawn_model_patch(&data_dir, &session, "primary");
    let mut fallbacks = ChildHolder::spawn_model_patch(&data_dir, &session, "fallbacks");
    let mut primary_stdout = primary.take_stdout();
    let mut fallbacks_stdout = fallbacks.take_stdout();
    primary.wait_until_ready(&mut primary_stdout);
    fallbacks.wait_until_ready(&mut fallbacks_stdout);

    primary.release();
    fallbacks.release();
    must_complete(held.release()).await.expect("release parent lease");
    primary.wait_success();
    fallbacks.wait_success();

    let mut expected = initial_meta;
    SessionModelConfig {
        primary: Some(test_model("process/primary:default")),
        fallbacks: vec![test_model("process/fallback:default")],
    }
    .apply_to_metadata(&mut expected.metadata);
    assert_eq!(
        store.load_session(&session).await.expect("load concurrent model patches"),
        expected
    );
}
fn test_model(raw: &str) -> ModelSpec {
    ModelSpec::parse(raw).expect("valid test model")
}
