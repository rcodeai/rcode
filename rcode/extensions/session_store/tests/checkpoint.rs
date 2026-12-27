//! Deterministic checkpoint participant tests.
//!
//! Complete `Memory` and JSONL capture/restore is covered end to end, including exact
//! fingerprint preflight, accepted post-preflight drift, and cancellation-safe lease waits.
//! Every test builds its own root `Scope` and unique temporary directory; no process-global
//! environment or CWD is touched.
//!
//! Spec: STR-API-06, STR-ACC-12..15

use async_trait::async_trait;
use rcode_core::{
    CheckpointParticipant, CheckpointParticipation, ConfigDocument, CoreError, CoreResult,
    Extension, Scope,
};
use rcode_protocol::{
    agent_history_binding_bytes, project_turn_status_value, AgentArtifactSnapshot, AgentId,
    AgentLaunchKind, AgentMailboxSnapshot, AgentModelSettings, AgentRecovery,
    AgentRecoveryCeiling, AgentRecoveryPhase, AgentRecoverySettings, AgentRetryBlockReason,
    AgentRetryState, ArtifactEntry, ChildConversation, ContextMode, DialogMessage,
    FiniteTemperature, ModelSpec,
    OperationContext, OperationResult, SessionCloseOutcome, SessionController,
    SessionDeleteOutcome, SessionId, SessionMeta, SessionModelPatch, SessionStore,
    StoreModelPatchOutcome, TokenMeasurements, ToolCallRequest, ToolCallResult,
    TurnCancelOutcome, TurnCompletionStatus, TurnCompletedEvent, TurnDisplayAnchor,
    TurnDisplayAnchorKind, TurnId, TurnInterval, TurnMetricsRecord, TurnMetricsSummary,
    TurnMetricsTotals, TurnStreamOutputMetrics, WorkspaceCeiling, AGENT_RECOVERY_VERSION,
};
use rcode_session_store::{SessionStoreExtension, SESSION_STORE_CHECKPOINT_SCHEMA_VERSION};
use serde::Deserialize;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;

const ROOT_AGENT: &str = "root-agent";
const SUB_AGENT: &str = "sub-agent";
const TIMEOUT: Duration = Duration::from_secs(10);

struct Harness {
    scope: Scope,
    extension: Arc<SessionStoreExtension>,
    store: Arc<dyn SessionStore>,
}

fn memory_document() -> ConfigDocument {
    let mut document = ConfigDocument::new();
    document.insert(
        "session_store".to_string(),
        json!({
            "backend": "memory",
            "fsync_on_append": false,
        }),
    );
    document
}

async fn setup(document: ConfigDocument) -> Harness {
    let scope = Scope::new_root(document);
    let extension = Arc::new(SessionStoreExtension::new());
    extension.init(&scope).await.expect("extension init");
    scope
        .config_store()
        .freeze_startup()
        .expect("freeze config store");
    extension.post_init(&scope).await.expect("extension post-init");
    let store = scope
        .require_service::<dyn SessionStore>()
        .expect("SessionStore service registered");
    Harness { scope, extension, store }
}

fn jsonl_document(data_dir: &Path) -> ConfigDocument {
    let mut document = ConfigDocument::new();
    document.insert(
        "session_store".to_string(),
        json!({
            "backend": "jsonl",
            "data_dir": data_dir.to_string_lossy(),
            "fsync_on_append": false,
        }),
    );
    document
}

struct JsonlHarness {
    harness: Harness,
    _temp: TempDir,
}

impl JsonlHarness {
    fn data_dir(&self) -> &Path {
        self._temp.path()
    }
}

async fn setup_jsonl() -> JsonlHarness {
    let temp = tempfile::tempdir().expect("unique jsonl temp directory");
    let harness = setup(jsonl_document(temp.path())).await;
    JsonlHarness { harness, _temp: temp }
}

fn managed_path(data_dir: &Path, session_id: &SessionId, relative_path: &str) -> PathBuf {
    data_dir
        .join("sessions")
        .join(session_id.0.as_str())
        .join(relative_path)
}

fn participant(harness: &Harness) -> Arc<dyn CheckpointParticipant> {
    match harness.extension.checkpoint_participation() {
        CheckpointParticipation::Participant(participant) => participant,
        CheckpointParticipation::Stateless => {
            panic!("session_store must declare a stateful checkpoint participant")
        }
    }
}

enum ActiveSessions {
    Items(Vec<SessionMeta>),
    Error,
}

struct MockController {
    active: Mutex<ActiveSessions>,
}

impl MockController {
    fn new(active: Vec<SessionMeta>) -> Self {
        Self { active: Mutex::new(ActiveSessions::Items(active)) }
    }

    fn set(&self, active: Vec<SessionMeta>) {
        *self.active.lock().expect("mock controller lock") = ActiveSessions::Items(active);
    }

    fn fail(&self) {
        *self.active.lock().expect("mock controller lock") = ActiveSessions::Error;
    }
}

fn mock_unused() -> CoreError {
    CoreError::Checkpoint("mock SessionController method is unused".to_string())
}

#[async_trait]
impl SessionController for MockController {
    async fn create_session(
        &self,
        _operation: OperationContext,
        _title: Option<String>,
        _tags: Vec<String>,
        _metadata: BTreeMap<String, String>,
        _directory: Option<PathBuf>,
        _role: Option<String>,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        Err(mock_unused())
    }

    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        match &*self.active.lock().expect("mock controller lock") {
            ActiveSessions::Items(items) => Ok(items.clone()),
            ActiveSessions::Error => Err(CoreError::Checkpoint(
                "mock list_active_sessions failure".to_string(),
            )),
        }
    }

    async fn attach_session(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        Err(mock_unused())
    }

    async fn close_session(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _reason: String,
    ) -> CoreResult<OperationResult<SessionCloseOutcome>> {
        Err(mock_unused())
    }

    async fn delete_session_confirmed(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionDeleteOutcome>> {
        Err(mock_unused())
    }

    async fn update_session_metadata(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        Err(mock_unused())
    }

    async fn patch_session_model(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _patch: SessionModelPatch,
    ) -> CoreResult<OperationResult<StoreModelPatchOutcome>> {
        Err(mock_unused())
    }

    async fn cancel_turn(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _turn_id: Option<&TurnId>,
    ) -> CoreResult<OperationResult<TurnCancelOutcome>> {
        Err(mock_unused())
    }

    async fn submit_turn_and_wait(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _turn_id: TurnId,
        _input: String,
        _source_frontend: String,
    ) -> CoreResult<OperationResult<TurnCompletedEvent>> {
        Err(mock_unused())
    }

    async fn load_turn_metrics_summary(
        &self,
        _session_id: &SessionId,
    ) -> CoreResult<Option<TurnMetricsSummary>> {
        Ok(None)
    }
}

fn register_controller(harness: &Harness, controller: Arc<MockController>) {
    let service: Arc<dyn SessionController> = controller;
    harness
        .scope
        .register_service::<dyn SessionController>(service)
        .expect("register mock SessionController");
}

fn rich_meta(session_id: &SessionId, created_at_ms: u64) -> SessionMeta {
    let mut metadata = BTreeMap::new();
    metadata.insert("user.extension".to_string(), "kept-verbatim".to_string());
    metadata.insert("user.secret".to_string(), "user-owned value".to_string());
    let mut extra = Map::new();
    extra.insert(
        "ui".to_string(),
        json!({"pinned": true, "labels": ["alpha", "beta"]}),
    );
    SessionMeta {
        session_id: session_id.clone(),
        title: Some(format!("session {}", session_id.0)),
        created_at_ms,
        directory: Some(PathBuf::from(format!(
            "/checkpoint-workspaces/{}",
            session_id.0
        ))),
        tags: vec!["checkpoint".to_string(), "user-tag".to_string()],
        metadata,
        extra,
    }
}

fn metrics_record(
    record_id: &str,
    parent_record_id: Option<&str>,
    agent_id: &AgentId,
    completed_at_ms: u64,
) -> TurnMetricsRecord {
    let mut totals = TurnMetricsTotals::default();
    totals.observe_provider(TokenMeasurements {
        input_tokens: Some(8),
        output_tokens: Some(3),
        cache_read_input_tokens: Some(2),
        cache_write_input_tokens: None,
    });
    totals.tool_successes = 1;
    TurnMetricsRecord {
        record_id: record_id.to_string(),
        parent_record_id: parent_record_id.map(str::to_string),
        agent_id: agent_id.clone(),
        turn_id: TurnId::new(format!("turn-{record_id}")),
        status: TurnCompletionStatus::Completed,
        completed_at_ms,
        duration_ms: 10,
        totals,
        intervals: Vec::new(),
        response_ledger: false,
    }
}

fn user_message(content: &str, timestamp_ms: u64) -> DialogMessage {
    let mut message = DialogMessage::user(content, timestamp_ms);
    message
        .extra
        .insert("source".to_string(), json!("user-extension"));
    message
}

fn assistant_message(content: &str, timestamp_ms: u64) -> DialogMessage {
    let request = ToolCallRequest {
        id: "call-1".to_string(),
        name: "read_file".to_string(),
        arguments: Map::new(),
    };
    DialogMessage::assistant(content, vec![request], timestamp_ms)
}

fn tool_message(timestamp_ms: u64) -> DialogMessage {
    let result = ToolCallResult {
        call_id: "call-1".to_string(),
        name: "read_file".to_string(),
        output: "tool output".to_string(),
        is_error: false,
        truncated: false,
    };
    DialogMessage::tool_result(&result, timestamp_ms)
}

async fn create_session(store: &Arc<dyn SessionStore>, meta: SessionMeta) {
    must_complete(store.create_session(meta))
        .await
        .expect("create session");
}

async fn append_history(
    store: &Arc<dyn SessionStore>,
    session_id: &SessionId,
    agent_id: &AgentId,
    messages: &[DialogMessage],
) {
    let lease = must_complete(store.lease_session(session_id))
        .await
        .expect("lease for append");
    for message in messages {
        lease
            .append_message(agent_id, message.clone())
            .await
            .expect("append message");
    }
    must_complete(lease.release()).await.expect("release after append");
}

async fn append_turn_metrics(
    store: &Arc<dyn SessionStore>,
    session_id: &SessionId,
    records: &[TurnMetricsRecord],
) {
    let lease = must_complete(store.lease_session(session_id))
        .await
        .expect("lease for metrics append");
    for record in records {
        assert!(lease.record_turn_metrics(record).await.expect("record turn metrics"));
    }
    must_complete(lease.release()).await.expect("release after metrics append");
}

async fn register_child_conversation(
    store: &Arc<dyn SessionStore>,
    session_id: &SessionId,
    conversation: &ChildConversation,
) {
    let lease = must_complete(store.lease_session(session_id))
        .await
        .expect("lease for child registration");
    assert!(
        lease
            .register_child_conversation(conversation)
            .await
            .expect("register child conversation")
    );
    must_complete(lease.release()).await.expect("release after child registration");
}

async fn load_history(
    store: &Arc<dyn SessionStore>,
    session_id: &SessionId,
    agent_id: &AgentId,
) -> Vec<DialogMessage> {
    let lease = must_complete(store.lease_session(session_id))
        .await
        .expect("lease for history");
    let messages = lease.load_messages(agent_id).await.expect("load history");
    must_complete(lease.release()).await.expect("release after history");
    messages
}

fn history_binding(messages: &[DialogMessage]) -> rcode_protocol::AgentHistoryBinding {
    let preimage = agent_history_binding_bytes(messages).expect("history binding preimage");
    let digest = Sha256::digest(&preimage);
    let mut hex = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write;
        write!(&mut hex, "{byte:02x}").expect("hex write");
    }
    rcode_protocol::AgentHistoryBinding::new(messages.len() as u64, hex)
        .expect("valid history binding")
}

fn agent_recovery(
    session_id: &SessionId,
    agent_id: &AgentId,
    launch_kind: AgentLaunchKind,
    parent_agent_id: Option<AgentId>,
    depth: u32,
    messages: &[DialogMessage],
) -> AgentRecovery {
    AgentRecovery {
        version: AGENT_RECOVERY_VERSION,
        session_id: session_id.clone(),
        agent_id: agent_id.clone(),
        launch_kind,
        parent_agent_id,
        depth,
        context_mode: ContextMode::Isolated,
        role: None,
        settings: AgentRecoverySettings {
            system_prompt: None,
            models: AgentModelSettings {
                candidates: vec![ModelSpec::parse("provider/model:default")
                    .expect("canonical model specification")],
            },
            temperature: Some(FiniteTemperature::from_f32(0.5).expect("finite temperature")),
            max_tokens: Some(512),
            request_timeout_ms: 120_000,
            streaming_timeout_ms: None,
            max_retries: 2,
            tool_batch_timeout_ms: 120_000,
        },
        ceiling: AgentRecoveryCeiling {
            allowed_tools: None,
            max_iterations: 1,
            timeout_ms: None,
            workspace_policy: None,
        },
        mailbox: AgentMailboxSnapshot::default(),
        shared_artifacts: AgentArtifactSnapshot::default(),
        latest_request_anchor: None,
        history_binding: history_binding(messages),
        phase: AgentRecoveryPhase::Idle,
        retry: AgentRetryState {
            remaining_budget: 2,
            remaining_iterations: 1,
            eligible: false,
            block_reason: None,
            provenance: None,
        },
        retry_links: Vec::new(),
        terminal_outcome: None,
    }
}

async fn store_recovery(
    store: &Arc<dyn SessionStore>,
    session_id: &SessionId,
    agent_id: &AgentId,
    recovery: &AgentRecovery,
) {
    let lease = must_complete(store.lease_session(session_id))
        .await
        .expect("lease for recovery store");
    assert!(
        lease
            .store_agent_recovery(agent_id, recovery)
            .await
            .expect("store agent recovery"),
        "official stores support agent recovery"
    );
    must_complete(lease.release())
        .await
        .expect("release after recovery store");
}

async fn load_recovery(
    store: &Arc<dyn SessionStore>,
    session_id: &SessionId,
    agent_id: &AgentId,
) -> Option<AgentRecovery> {
    let lease = must_complete(store.lease_session(session_id))
        .await
        .expect("lease for recovery load");
    let recovery = lease
        .load_agent_recovery(agent_id)
        .await
        .expect("load agent recovery");
    must_complete(lease.release())
        .await
        .expect("release after recovery load");
    recovery
}

/// Converts a current v3 payload fixture into its v2 shape by dropping v3-only recovery state.
fn strip_v3_recovery_fields(payload: &mut Value) {
    for snapshot in payload["sessions"].as_array_mut().expect("session array") {
        let snapshot = snapshot.as_object_mut().expect("session object");
        snapshot.remove("recovery_records");
        if let Some(files) = snapshot.get_mut("files").and_then(Value::as_array_mut) {
            files.retain(|file| {
                !file["relative_path"]
                    .as_str()
                    .is_some_and(|path| path.ends_with(".recovery.json"))
            });
        }
    }
}

async fn capture_payload(harness: &Harness) -> Vec<u8> {
    must_complete(participant(harness).capture(&harness.scope))
        .await
        .expect("checkpoint capture")
}

async fn prepare_and_apply(harness: &Harness, payload: &[u8]) {
    let participant = participant(harness);
    let prepared = must_complete(
        participant.prepare_restore(
            &harness.scope,
            SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
            payload,
        ),
    )
    .await
    .expect("prepare restore");
    must_complete(participant.apply_restore(&harness.scope, prepared))
        .await
        .expect("apply restore");
}

fn assert_checkpoint_error<T>(result: CoreResult<T>, context: &str) {
    match result {
        Err(CoreError::Checkpoint(message)) => {
            assert!(!message.is_empty(), "{context}: empty checkpoint error");
        }
        Err(other) => panic!("{context}: expected CoreError::Checkpoint, got {other:?}"),
        Ok(_) => panic!("{context}: expected an error"),
    }
}

async fn must_complete<F: Future>(future: F) -> F::Output {
    tokio::time::timeout(TIMEOUT, future)
        .await
        .unwrap_or_else(|_| panic!("operation did not complete before the safety timeout"))
}

/// Polls exactly once, so a blocked acquisition is observed without sleeps.
async fn assert_pending_once<F: Future>(future: &mut Pin<Box<F>>, operation: &str) {
    tokio::select! {
        biased;
        _ = &mut *future => panic!("{operation}: completed while the lease was held"),
        _ = std::future::ready(()) => {}
    }
}

#[derive(Debug, Deserialize)]
struct PayloadView {
    backend: String,
    sessions: Vec<SessionView>,
}

#[derive(Debug, Deserialize)]
struct SessionView {
    meta: SessionMeta,
    agents: Vec<AgentView>,
    #[serde(default)]
    turn_metrics: Vec<TurnMetricsRecord>,
    #[serde(default)]
    child_conversations: Vec<ChildConversation>,
    #[serde(default)]
    recovery_records: Vec<RecoveryRecordView>,
    files: Vec<FileView>,
}

#[derive(Debug, Deserialize)]
struct RecoveryRecordView {
    agent_id: AgentId,
    recovery: AgentRecovery,
}

#[derive(Debug, Deserialize)]
struct AgentView {
    agent_id: AgentId,
    messages: Vec<DialogMessage>,
}

#[derive(Debug, Deserialize)]
struct FileView {
    relative_path: String,
    byte_len: u64,
    sha256: [u8; 32],
}

fn payload_view(payload: &[u8]) -> PayloadView {
    serde_json::from_slice(payload).expect("checkpoint payload JSON")
}

fn read_managed(data_dir: &Path, session_id: &SessionId, relative_path: &str) -> Vec<u8> {
    std::fs::read(managed_path(data_dir, session_id, relative_path))
        .expect("read managed JSONL file")
}

fn assert_file_fingerprint(
    data_dir: &Path,
    session_id: &SessionId,
    file: &FileView,
) {
    let bytes = read_managed(data_dir, session_id, &file.relative_path);
    assert_eq!(
        file.byte_len,
        bytes.len() as u64,
        "byte length for {}",
        file.relative_path
    );
    let digest: [u8; 32] = Sha256::digest(&bytes).into();
    assert_eq!(file.sha256, digest, "digest for {}", file.relative_path);
}

async fn assert_prepare_checkpoint_error(
    harness: &Harness,
    payload: &[u8],
    context: &str,
) {
    assert_prepare_checkpoint_error_version(
        harness,
        SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
        payload,
        context,
    )
    .await;
}

async fn assert_prepare_checkpoint_error_version(
    harness: &Harness,
    schema_version: u32,
    payload: &[u8],
    context: &str,
) {
    let result = must_complete(
        participant(harness).prepare_restore(&harness.scope, schema_version, payload),
    )
    .await;
    assert_checkpoint_error(result, context);
}

/// One live JSONL session with two agents, full metadata, and a capture payload.
async fn jsonl_baseline() -> (
    JsonlHarness,
    Vec<u8>,
    SessionId,
    AgentId,
    Vec<DialogMessage>,
) {
    let jsonl = setup_jsonl().await;
    let session = SessionId::new("jsonl-baseline");
    let meta = rich_meta(&session, 300);
    create_session(&jsonl.harness.store, meta.clone()).await;
    let agent = AgentId::new(ROOT_AGENT);
    let history = vec![
        DialogMessage::system("jsonl system", 1),
        user_message("jsonl user text", 2),
        assistant_message("jsonl assistant text", 3),
    ];
    append_history(&jsonl.harness.store, &session, &agent, &history).await;
    let controller = Arc::new(MockController::new(vec![meta]));
    register_controller(&jsonl.harness, controller);
    let payload = capture_payload(&jsonl.harness).await;
    (jsonl, payload, session, agent, history)
}

#[tokio::test]
async fn memory_capture_restores_complete_state_and_histories() {
    let harness = setup(memory_document()).await;
    let first = SessionId::new("session-one");
    let second = SessionId::new("session-two");
    let mut first_meta = rich_meta(&first, 100);
    first_meta
        .metadata
        .insert("model".to_string(), "vendor/model:vendor-deliberate-v2".to_string());
    first_meta
        .metadata
        .insert("model_fallbacks".to_string(), "vendor-fallback/model:vendor-fast-v2".to_string());
    let second_meta = rich_meta(&second, 200);
    create_session(&harness.store, first_meta.clone()).await;
    create_session(&harness.store, second_meta.clone()).await;

    let root = AgentId::new(ROOT_AGENT);
    let sub = AgentId::new(SUB_AGENT);
    let root_history = vec![
        DialogMessage::system("system prompt", 1),
        user_message("user text with a pasted secret value", 2),
        assistant_message("assistant reply", 3),
        tool_message(4),
    ];
    let sub_history = vec![
        user_message("subagent task", 5),
        assistant_message("subagent result", 6),
    ];
    append_history(&harness.store, &first, &root, &root_history).await;
    append_history(&harness.store, &first, &sub, &sub_history).await;
    append_history(&harness.store, &second, &root, &[user_message("stored-only", 7)]).await;

    let payload = capture_payload(&harness).await;
    let view = payload_view(&payload);
    assert_eq!(view.backend, "memory");
    assert_eq!(view.sessions.len(), 2, "every process-local session is captured");
    assert_eq!(view.sessions[0].meta, first_meta);
    assert_eq!(view.sessions[1].meta, second_meta);
    assert_eq!(
        view.sessions[0].meta.metadata.get("model").map(String::as_str),
        Some("vendor/model:vendor-deliberate-v2")
    );
    assert_eq!(
        view.sessions[0].meta.metadata.get("model_fallbacks").map(String::as_str),
        Some("vendor-fallback/model:vendor-fast-v2")
    );
    assert!(view.sessions.iter().all(|session| session.files.is_empty()));
    let first_view = &view.sessions[0];
    assert_eq!(first_view.agents.len(), 2);
    assert_eq!(first_view.agents[0].agent_id, root);
    assert_eq!(first_view.agents[0].messages, root_history);
    assert_eq!(first_view.agents[1].agent_id, sub);
    assert_eq!(first_view.agents[1].messages, sub_history);

    let restored = setup(memory_document()).await;
    let stale = SessionId::new("pre-restore-stale");
    create_session(&restored.store, rich_meta(&stale, 999)).await;
    prepare_and_apply(&restored, &payload).await;

    let listed = must_complete(restored.store.list_sessions())
        .await
        .expect("list restored sessions");
    assert_eq!(listed, vec![first_meta.clone(), second_meta.clone()]);
    assert!(
        listed.iter().all(|meta| meta.session_id != stale),
        "restore replaces the complete Memory store state"
    );
    assert_eq!(
        must_complete(restored.store.load_session(&first))
            .await
            .expect("load restored session"),
        first_meta
    );
    assert_eq!(
        load_history(&restored.store, &first, &root).await,
        root_history,
        "restored history must preserve complete messages"
    );
    assert_eq!(load_history(&restored.store, &first, &sub).await, sub_history);

    let lease = must_complete(restored.store.lease_session(&first))
        .await
        .expect("restored lease");
    lease
        .append_message(&root, user_message("post-restore append", 8))
        .await
        .expect("append after restore");
    must_complete(lease.release()).await.expect("release restored lease");
    let mut expected = root_history.clone();
    expected.push(user_message("post-restore append", 8));
    let complete = load_history(&restored.store, &first, &root).await;
    assert_eq!(complete, expected, "later appends preserve complete history");
}

#[tokio::test]
async fn memory_checkpoint_v2_round_trips_the_ordered_turn_journal() {
    let harness = setup(memory_document()).await;
    let session = SessionId::new("memory-metrics");
    create_session(&harness.store, rich_meta(&session, 100)).await;
    let root = AgentId::new(ROOT_AGENT);
    let child = AgentId::new(SUB_AGENT);
    let mut records = vec![
        metrics_record("root-metrics", None, &root, 110),
        metrics_record("child-metrics", Some("root-metrics"), &child, 120),
    ];
    records[0].totals.stream_output = Some(TurnStreamOutputMetrics {
        output_tokens: 3,
        duration_ns: 1_000,
        reported_responses: 1,
        overflowed: false,
    });
    records[0].intervals = vec![
        TurnInterval {
            record_id: "root-metrics".to_string(),
            index: 0,
            tool_execution_id: Some("tool-exec-root".to_string()),
            duration_ms: 4,
            completed_at_ms: 104,
            totals: TurnMetricsTotals {
                completed_responses: 1,
                tool_successes: 1,
                ..TurnMetricsTotals::default()
            },
        },
        TurnInterval {
            record_id: "root-metrics".to_string(),
            index: 1,
            tool_execution_id: None,
            duration_ms: 6,
            completed_at_ms: 110,
            totals: TurnMetricsTotals::default(),
        },
    ];
    append_turn_metrics(&harness.store, &session, &records).await;

    let payload = capture_payload(&harness).await;
    let view = payload_view(&payload);
    assert_eq!(view.sessions[0].turn_metrics, records);

    let restored = setup(memory_document()).await;
    let prepared = must_complete(
        participant(&restored).prepare_restore(
            &restored.scope,
            SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
            &payload,
        ),
    )
    .await
    .expect("prepare journal restore");
    must_complete(participant(&restored).apply_restore(&restored.scope, prepared))
        .await
        .expect("apply journal restore");

    let mut expected = TurnMetricsSummary {
        subagent_totals: Some(TurnMetricsTotals::default()),
        ..TurnMetricsSummary::default()
    };
    for record in &records {
        expected.push(record);
    }
    let lease = must_complete(restored.store.lease_session(&session))
        .await
        .expect("lease restored metrics session");
    let summary = lease
        .summarize_turn_metrics()
        .await
        .expect("summary after restore")
        .expect("official store supports turn metrics");
    assert_eq!(summary, expected);
    assert!(summary.totals.request_output.is_none());
    let legacy_stream_output =
        summary.totals.stream_output.as_ref().expect("restored legacy stream output");
    assert_eq!(legacy_stream_output.output_tokens, 3);
    assert_eq!(legacy_stream_output.duration_ns, 1_000);
    assert_eq!(legacy_stream_output.reported_responses, 1);
    assert!(!legacy_stream_output.overflowed);
    let page = lease
        .load_turn_metrics_page(None, 64)
        .await
        .expect("load restored metrics page")
        .expect("official store supports metrics pages");
    let legacy_view = page.records.first().expect("restored root metrics record");
    assert_eq!(legacy_view.record.intervals, records[0].intervals);
    assert_eq!(legacy_view.record.totals.request_output, None);
    assert_eq!(
        project_turn_status_value(
            legacy_view,
            "turn_estimated_output_tokens_per_second"
        ),
        None,
        "legacy stream output does not produce an estimated rate after checkpoint restore"
    );
    must_complete(lease.release()).await.expect("release restored metrics lease");

    let mut legacy_v2: Value = serde_json::from_slice(&payload).expect("v3 payload");
    strip_v3_recovery_fields(&mut legacy_v2);
    let legacy_v2 = serde_json::to_vec(&legacy_v2).expect("serialize legacy v2 payload");
    let restored_v2 = setup(memory_document()).await;
    let prepared = must_complete(
        participant(&restored_v2).prepare_restore(&restored_v2.scope, 2, &legacy_v2),
    )
    .await
    .expect("prepare legacy v2 journal restore");
    must_complete(participant(&restored_v2).apply_restore(&restored_v2.scope, prepared))
        .await
        .expect("apply legacy v2 journal restore");
    let lease = must_complete(restored_v2.store.lease_session(&session))
        .await
        .expect("lease legacy v2 restored metrics session");
    assert_eq!(
        lease
            .summarize_turn_metrics()
            .await
            .expect("legacy v2 summary after restore"),
        Some(expected)
    );
    must_complete(lease.release())
        .await
        .expect("release legacy v2 restored metrics lease");
}

#[tokio::test]
async fn memory_checkpoint_v2_round_trips_child_conversations_and_accepts_legacy_v2() {
    let harness = setup(memory_document()).await;
    let session = SessionId::new("memory-child-conversation");
    create_session(&harness.store, rich_meta(&session, 100)).await;
    let mut conversation = ChildConversation {
        child_agent_id: AgentId::new(SUB_AGENT),
        parent_agent_id: AgentId::new(ROOT_AGENT),
        role: Some("worker".to_string()),
        context_mode: ContextMode::ForkedSnapshot,
        title: Some("Worker title".to_string()),
        created_at: Some(100),
        resumed_at: None,
    };
    register_child_conversation(&harness.store, &session, &conversation).await;
    let resume_lease = must_complete(harness.store.lease_session(&session))
        .await
        .expect("lease for child resume");
    assert!(resume_lease
        .record_child_resume(&conversation.child_agent_id, 500)
        .await
        .expect("record checkpointed child resume"));
    must_complete(resume_lease.release()).await.expect("release child resume lease");
    conversation.resumed_at = Some(500);

    let payload = capture_payload(&harness).await;
    assert_eq!(
        payload_view(&payload).sessions[0].child_conversations,
        vec![conversation.clone()]
    );

    let restored = setup(memory_document()).await;
    prepare_and_apply(&restored, &payload).await;
    let lease = must_complete(restored.store.lease_session(&session))
        .await
        .expect("lease for restored child registration");
    assert_eq!(
        lease
            .load_child_conversation(&conversation.child_agent_id)
            .await
            .expect("load restored child registration"),
        Some(conversation.clone())
    );
    must_complete(lease.release()).await.expect("release restored child lease");

    let mut legacy_v2: Value = serde_json::from_slice(&payload).expect("v3 payload");
    strip_v3_recovery_fields(&mut legacy_v2);
    for snapshot in legacy_v2["sessions"].as_array_mut().expect("session array") {
        snapshot
            .as_object_mut()
            .expect("session object")
            .remove("child_conversations");
    }
    let legacy_v2 = serde_json::to_vec(&legacy_v2).expect("serialize legacy v2 payload");
    let restored_legacy = setup(memory_document()).await;
    let prepared = must_complete(
        participant(&restored_legacy).prepare_restore(
            &restored_legacy.scope,
            2,
            &legacy_v2,
        ),
    )
    .await
    .expect("accept v2 payload without child registrations");
    must_complete(
        participant(&restored_legacy).apply_restore(&restored_legacy.scope, prepared),
    )
    .await
    .expect("apply legacy v2 payload");
    let lease = must_complete(restored_legacy.store.lease_session(&session))
        .await
        .expect("lease for legacy v2 child state");
    assert_eq!(
        lease
            .load_child_conversation(&AgentId::new(SUB_AGENT))
            .await
            .expect("load absent legacy child registration"),
        None
    );
    must_complete(lease.release()).await.expect("release legacy v2 lease");
    let mut legacy_title: Value = serde_json::from_slice(&payload).expect("v3 payload");
    strip_v3_recovery_fields(&mut legacy_title);
    legacy_title["sessions"][0]["child_conversations"][0]
        .as_object_mut()
        .expect("child conversation object")
        .remove("title");
    let legacy_title = serde_json::to_vec(&legacy_title).expect("serialize legacy child title");
    let restored_legacy_title = setup(memory_document()).await;
    let prepared = must_complete(
        participant(&restored_legacy_title).prepare_restore(
            &restored_legacy_title.scope,
            2,
            &legacy_title,
        ),
    )
    .await
    .expect("accept legacy child registration without a title");
    must_complete(
        participant(&restored_legacy_title)
            .apply_restore(&restored_legacy_title.scope, prepared),
    )
    .await
    .expect("apply legacy child title restore");
    let lease = must_complete(restored_legacy_title.store.lease_session(&session))
        .await
        .expect("lease restored legacy child registration");
    let mut legacy_conversation = conversation;
    legacy_conversation.title = None;
    assert_eq!(
        lease
            .load_child_conversation(&AgentId::new(SUB_AGENT))
            .await
            .expect("load restored legacy child registration"),
        Some(legacy_conversation)
    );
    must_complete(lease.release()).await.expect("release restored legacy child lease");
}

#[tokio::test]
async fn memory_legacy_v1_restore_has_no_recorded_turn_metrics() {
    let harness = setup(memory_document()).await;
    let session = SessionId::new("memory-legacy-metrics");
    create_session(&harness.store, rich_meta(&session, 100)).await;
    append_turn_metrics(
        &harness.store,
        &session,
        &[metrics_record(
            "legacy-source-record",
            None,
            &AgentId::new(ROOT_AGENT),
            110,
        )],
    )
    .await;
    let payload = capture_payload(&harness).await;
    let mut legacy: Value = serde_json::from_slice(&payload).expect("v3 payload");
    strip_v3_recovery_fields(&mut legacy);
    for snapshot in legacy["sessions"].as_array_mut().expect("session array") {
        let snapshot = snapshot.as_object_mut().expect("session object");
        snapshot.remove("turn_metrics");
        snapshot.remove("child_conversations");
        let meta = snapshot
            .get_mut("meta")
            .expect("legacy session metadata")
            .as_object_mut()
            .expect("legacy session metadata object");
        assert!(meta.remove("directory").is_some(), "legacy payload fixture has a directory");
    }
    let legacy = serde_json::to_vec(&legacy).expect("serialize legacy v1 payload");

    let restored = setup(memory_document()).await;
    let prepared = must_complete(
        participant(&restored).prepare_restore(&restored.scope, 1, &legacy),
    )
    .await
    .expect("accept legacy v1 payload");
    must_complete(participant(&restored).apply_restore(&restored.scope, prepared))
        .await
        .expect("apply legacy v1 payload");
    assert_eq!(
        must_complete(restored.store.load_session(&session))
            .await
            .expect("load legacy-restored session")
            .directory,
        None,
        "a legacy checkpoint without a directory remains unset"
    );

    let lease = must_complete(restored.store.lease_session(&session))
        .await
        .expect("lease legacy-restored session");
    assert_eq!(
        lease.summarize_turn_metrics().await.expect("legacy summary"),
        Some(TurnMetricsSummary {
            subagent_totals: Some(TurnMetricsTotals::default()),
            ..TurnMetricsSummary::default()
        })
    );
    must_complete(lease.release()).await.expect("release legacy lease");
}

#[tokio::test]
async fn memory_empty_payload_is_structural_and_restores_empty_state() {
    let harness = setup(memory_document()).await;
    let payload = capture_payload(&harness).await;
    let view = payload_view(&payload);
    assert_eq!(view.backend, "memory");
    assert!(view.sessions.is_empty());

    let restored = setup(memory_document()).await;
    prepare_and_apply(&restored, &payload).await;
    assert!(must_complete(restored.store.list_sessions())
        .await
        .expect("list empty restored store")
        .is_empty());
}

#[tokio::test]
async fn memory_capture_cross_checks_complete_metadata_and_aba() {
    let harness = setup(memory_document()).await;
    let session = SessionId::new("memory-aba");
    let authoritative = rich_meta(&session, 200);
    create_session(&harness.store, authoritative.clone()).await;

    let mut stale = authoritative.clone();
    stale.title = Some("stale live handle".to_string());
    stale.created_at_ms = 100;
    stale.tags.push("stale-tag".to_string());
    stale.metadata.insert("stale".to_string(), "value".to_string());
    stale.extra.insert("stale".to_string(), json!(true));

    let controller = Arc::new(MockController::new(vec![stale]));
    register_controller(&harness, Arc::clone(&controller));
    assert_checkpoint_error(
        must_complete(participant(&harness).capture(&harness.scope)).await,
        "Memory ABA delete/recreate metadata mismatch",
    );

    controller.set(vec![authoritative.clone()]);
    let payload = capture_payload(&harness).await;
    assert_eq!(payload_view(&payload).sessions[0].meta, authoritative);

    controller.set(vec![rich_meta(&SessionId::new("missing-live"), 1)]);
    assert_checkpoint_error(
        must_complete(participant(&harness).capture(&harness.scope)).await,
        "active handle without a store record",
    );

    controller.fail();
    assert_checkpoint_error(
        must_complete(participant(&harness).capture(&harness.scope)).await,
        "controller list failure",
    );
}

#[tokio::test]
async fn memory_restore_rejects_invalid_payload_shapes_before_apply() {
    let harness = setup(memory_document()).await;
    let session = SessionId::new("shape-session");
    let meta = rich_meta(&session, 100);
    create_session(&harness.store, meta.clone()).await;
    append_history(
        &harness.store,
        &session,
        &AgentId::new(ROOT_AGENT),
        &[user_message("shape history", 1)],
    )
    .await;
    let payload = capture_payload(&harness).await;
    let baseline: Value = serde_json::from_slice(&payload).expect("payload value");

    let mut with_files = baseline.clone();
    let zeros = vec![0u8; 32];
    with_files["sessions"][0]["files"] = json!([{
        "relative_path": "meta.json",
        "byte_len": 0,
        "sha256": zeros,
    }]);
    let tampered = serde_json::to_vec(&with_files).expect("tampered payload");
    assert_checkpoint_error(
        must_complete(
            participant(&harness)
                .prepare_restore(&harness.scope, SESSION_STORE_CHECKPOINT_SCHEMA_VERSION, &tampered),
        )
        .await,
        "Memory payload with fingerprints",
    );

    let mut duplicate_agents = baseline.clone();
    let agents = duplicate_agents["sessions"][0]["agents"]
        .as_array_mut()
        .expect("agents array");
    let first = agents[0].clone();
    agents.push(first);
    let tampered = serde_json::to_vec(&duplicate_agents).expect("tampered payload");
    assert_checkpoint_error(
        must_complete(
            participant(&harness)
                .prepare_restore(&harness.scope, SESSION_STORE_CHECKPOINT_SCHEMA_VERSION, &tampered),
        )
        .await,
        "duplicate agent histories",
    );

    let mut unsafe_id = baseline.clone();
    unsafe_id["sessions"][0]["meta"]["session_id"] = json!("../escape");
    let tampered = serde_json::to_vec(&unsafe_id).expect("tampered payload");
    assert_checkpoint_error(
        must_complete(
            participant(&harness)
                .prepare_restore(&harness.scope, SESSION_STORE_CHECKPOINT_SCHEMA_VERSION, &tampered),
        )
        .await,
        "unsafe payload session id",
    );

    assert_eq!(
        must_complete(harness.store.list_sessions())
            .await
            .expect("store remains authoritative"),
        vec![meta],
        "failed prepare must not apply any restore state"
    );
}

#[tokio::test]
async fn participant_fails_closed_before_init_and_quiesce_is_safe() {
    let scope = Scope::new_root(ConfigDocument::new());
    let extension = Arc::new(SessionStoreExtension::new());
    let participant = match extension.checkpoint_participation() {
        CheckpointParticipation::Participant(participant) => participant,
        CheckpointParticipation::Stateless => {
            panic!("session_store must declare a stateful checkpoint participant")
        }
    };

    assert_checkpoint_error(
        must_complete(participant.capture(&scope)).await,
        "capture before init",
    );
    assert_checkpoint_error(
        must_complete(participant.prepare_restore(&scope, 1, b"{}")).await,
        "prepare before init",
    );
    assert_checkpoint_error(
        must_complete(participant.apply_restore(&scope, Box::new(0u8))).await,
        "apply before init",
    );
    for phase in [
        rcode_core::QuiescePhase::StopIngress,
        rcode_core::QuiescePhase::DrainProducers,
        rcode_core::QuiescePhase::DrainObservers,
    ] {
        extension
            .quiesce(&scope, phase)
            .await
            .expect("quiesce is safe before init");
    }
}

#[tokio::test]
async fn restore_rejects_schema_and_backend_mismatches_before_apply() {
    let memory = setup(memory_document()).await;
    let memory_payload = capture_payload(&memory).await;
    assert_checkpoint_error(
        must_complete(participant(&memory).prepare_restore(&memory.scope, 4, &memory_payload))
            .await,
        "unsupported schema version",
    );

    let jsonl_payload = br#"{"backend":"jsonl","sessions":[]}"#;
    assert_checkpoint_error(
        must_complete(participant(&memory).prepare_restore(&memory.scope, 1, jsonl_payload)).await,
        "JSONL payload with active Memory backend",
    );

    let mut malformed = memory_payload;
    malformed[0] = b'[';
    assert_checkpoint_error(
        must_complete(
            participant(&memory)
                .prepare_restore(&memory.scope, SESSION_STORE_CHECKPOINT_SCHEMA_VERSION, &malformed),
        )
        .await,
        "malformed payload",
    );
    assert!(must_complete(memory.store.list_sessions())
        .await
        .expect("store remains authoritative")
        .is_empty());
}

#[tokio::test]
async fn jsonl_capture_selects_only_live_sessions_with_exact_fingerprints() {
    let jsonl = setup_jsonl().await;
    let live_a = SessionId::new("session-a");
    let live_b = SessionId::new("session-b");
    let stored_only = SessionId::new("session-stored-only");
    let a_meta = rich_meta(&live_a, 100);
    let b_meta = rich_meta(&live_b, 200);
    let stored_meta = rich_meta(&stored_only, 300);
    create_session(&jsonl.harness.store, a_meta.clone()).await;
    create_session(&jsonl.harness.store, b_meta.clone()).await;
    create_session(&jsonl.harness.store, stored_meta.clone()).await;

    let root = AgentId::new(ROOT_AGENT);
    let sub = AgentId::new(SUB_AGENT);
    let a_root = vec![
        DialogMessage::system("a system", 1),
        user_message("a user", 2),
        assistant_message("a assistant", 3),
    ];
    let a_sub = vec![user_message("a subagent", 4)];
    let b_root = vec![user_message("b user", 5)];
    append_history(&jsonl.harness.store, &live_a, &root, &a_root).await;
    append_history(&jsonl.harness.store, &live_a, &sub, &a_sub).await;
    append_history(&jsonl.harness.store, &live_b, &root, &b_root).await;
    append_history(
        &jsonl.harness.store,
        &stored_only,
        &root,
        &[user_message("stored only", 6)],
    )
    .await;
    // Corrupt the stored-only history: it must be irrelevant because JSONL capture uses the
    // controller set, never the shared namespace.
    let stored_history = managed_path(
        jsonl.data_dir(),
        &stored_only,
        &format!("agents/{}.jsonl", root.0),
    );
    std::fs::write(&stored_history, b"{\"incomplete\":")
        .expect("corrupt stored-only history");

    // Deliberately unsorted controller output: capture must normalize selection order.
    let controller = Arc::new(MockController::new(vec![b_meta.clone(), a_meta.clone()]));
    register_controller(&jsonl.harness, controller);

    let payload = capture_payload(&jsonl.harness).await;
    let view = payload_view(&payload);
    assert_eq!(view.backend, "jsonl");
    let selected = view
        .sessions
        .iter()
        .map(|session| session.meta.session_id.0.as_str())
        .collect::<Vec<_>>();
    assert_eq!(selected, vec!["session-a", "session-b"]);
    assert!(
        view.sessions
            .iter()
            .all(|session| session.meta.session_id != stored_only),
        "stored-only shared sessions are never selected"
    );

    let a_view = &view.sessions[0];
    assert_eq!(a_view.meta, a_meta);
    assert_eq!(a_view.agents.len(), 2);
    assert_eq!(a_view.agents[0].agent_id, root);
    assert_eq!(a_view.agents[0].messages, a_root);
    assert_eq!(a_view.agents[1].agent_id, sub);
    assert_eq!(a_view.agents[1].messages, a_sub);
    assert_eq!(
        a_view
            .files
            .iter()
            .map(|file| file.relative_path.as_str())
            .collect::<Vec<_>>(),
        vec!["agents/root-agent.jsonl", "agents/sub-agent.jsonl", "meta.json"]
    );
    for file in &a_view.files {
        assert_file_fingerprint(jsonl.data_dir(), &live_a, file);
    }

    let b_view = &view.sessions[1];
    assert_eq!(b_view.meta, b_meta);
    assert_eq!(b_view.agents.len(), 1);
    assert_eq!(b_view.agents[0].agent_id, root);
    assert_eq!(b_view.agents[0].messages, b_root);
    assert_eq!(
        b_view
            .files
            .iter()
            .map(|file| file.relative_path.as_str())
            .collect::<Vec<_>>(),
        vec!["agents/root-agent.jsonl", "meta.json"]
    );
    for file in &b_view.files {
        assert_file_fingerprint(jsonl.data_dir(), &live_b, file);
    }

    // Capture released every lease exactly once.
    assert_eq!(
        load_history(&jsonl.harness.store, &live_a, &root).await,
        a_root
    );
    let listed = must_complete(jsonl.harness.store.list_sessions())
        .await
        .expect("passive listing remains available");
    assert_eq!(
        listed
            .iter()
            .map(|meta| meta.session_id.0.as_str())
            .collect::<Vec<_>>(),
        vec!["session-a", "session-b", "session-stored-only"]
    );
}

#[tokio::test]
async fn jsonl_capture_without_controller_is_empty_and_does_not_scan_namespace() {
    let jsonl = setup_jsonl().await;
    let stored_only = SessionId::new("stored-only");
    let meta = rich_meta(&stored_only, 100);
    create_session(&jsonl.harness.store, meta.clone()).await;
    let root = AgentId::new(ROOT_AGENT);
    let history = vec![user_message("stored history", 1)];
    append_history(&jsonl.harness.store, &stored_only, &root, &history).await;

    let payload = capture_payload(&jsonl.harness).await;
    let view = payload_view(&payload);
    assert_eq!(view.backend, "jsonl");
    assert!(
        view.sessions.is_empty(),
        "without a liveness source the shared namespace is not scanned"
    );

    // The structural empty snapshot is valid and must not clear or overwrite durable data.
    prepare_and_apply(&jsonl.harness, &payload).await;
    assert_eq!(
        must_complete(jsonl.harness.store.list_sessions())
            .await
            .expect("stored-only session survives empty restore"),
        vec![meta]
    );
    assert_eq!(
        load_history(&jsonl.harness.store, &stored_only, &root).await,
        history
    );
}

#[tokio::test]
async fn jsonl_capture_waiting_for_lease_is_cancel_safe() {
    let jsonl = setup_jsonl().await;
    let session = SessionId::new("jsonl-blocked");
    let meta = rich_meta(&session, 100);
    create_session(&jsonl.harness.store, meta.clone()).await;
    let controller = Arc::new(MockController::new(vec![meta]));
    register_controller(&jsonl.harness, controller);

    let held = must_complete(jsonl.harness.store.lease_session(&session))
        .await
        .expect("hold selected session lease");
    let participant = participant(&jsonl.harness);
    let mut capture = Box::pin(participant.capture(&jsonl.harness.scope));
    assert_pending_once(&mut capture, "capture waiting for selected lease").await;
    drop(capture);

    must_complete(held.release())
        .await
        .expect("release held lease after dropping capture");
    // A cancelled capture leaves no detached waiter or lock: a fresh capture completes.
    let payload = capture_payload(&jsonl.harness).await;
    assert_eq!(
        payload_view(&payload).sessions[0].meta.session_id,
        session
    );
}

#[tokio::test]
async fn jsonl_capture_held_lease_does_not_complete_before_preparation_deadline() {
    let jsonl = setup_jsonl().await;
    let session = SessionId::new("jsonl-deadline");
    let meta = rich_meta(&session, 100);
    create_session(&jsonl.harness.store, meta.clone()).await;
    let controller = Arc::new(MockController::new(vec![meta]));
    register_controller(&jsonl.harness, controller);

    let held = must_complete(jsonl.harness.store.lease_session(&session))
        .await
        .expect("hold selected session lease");
    let expired = tokio::time::timeout(
        Duration::from_millis(25),
        participant(&jsonl.harness).capture(&jsonl.harness.scope),
    )
    .await;
    assert!(
        expired.is_err(),
        "a held selected lease must keep capture pending past the preparation deadline"
    );
    must_complete(held.release())
        .await
        .expect("release held lease after expired capture");
    let payload = capture_payload(&jsonl.harness).await;
    assert_eq!(payload_view(&payload).sessions.len(), 1);
}

#[tokio::test]
async fn jsonl_capture_cross_checks_active_metadata_and_controller_failures() {
    let jsonl = setup_jsonl().await;
    let session = SessionId::new("jsonl-aba");
    let authoritative = rich_meta(&session, 200);
    create_session(&jsonl.harness.store, authoritative.clone()).await;

    let mut stale = authoritative.clone();
    stale.title = Some("stale live handle".to_string());
    stale.tags.push("stale-tag".to_string());
    stale.metadata.insert("stale".to_string(), "value".to_string());
    stale.extra.insert("stale".to_string(), json!(true));

    let controller = Arc::new(MockController::new(vec![stale]));
    register_controller(&jsonl.harness, Arc::clone(&controller));
    assert!(
        must_complete(participant(&jsonl.harness).capture(&jsonl.harness.scope))
            .await
            .is_err(),
        "active-handle metadata mismatch fails capture"
    );
    // The failed capture released its kernel lease.
    let lease = must_complete(jsonl.harness.store.lease_session(&session))
        .await
        .expect("lease after failed capture");
    must_complete(lease.release()).await.expect("release probe lease");

    controller.set(vec![authoritative.clone()]);
    let payload = capture_payload(&jsonl.harness).await;
    assert_eq!(payload_view(&payload).sessions[0].meta, authoritative);

    controller.set(vec![rich_meta(&SessionId::new("missing-live"), 1)]);
    assert!(
        must_complete(participant(&jsonl.harness).capture(&jsonl.harness.scope))
            .await
            .is_err(),
        "active handle without a stored record fails capture"
    );

    controller.fail();
    assert!(
        must_complete(participant(&jsonl.harness).capture(&jsonl.harness.scope))
            .await
            .is_err(),
        "controller listing failure fails capture"
    );
}

#[tokio::test]
async fn jsonl_capture_rejects_aba_delete_recreate_metadata_skew() {
    let jsonl = setup_jsonl().await;
    let session = SessionId::new("jsonl-recreate");
    let original = rich_meta(&session, 100);
    create_session(&jsonl.harness.store, original.clone()).await;
    let controller = Arc::new(MockController::new(vec![original.clone()]));
    register_controller(&jsonl.harness, controller);

    // Another cooperative writer deletes and recreates the same SessionId with a different
    // complete metadata record while the mock live handle still carries the original.
    let replacement = rich_meta(&session, 500);
    must_complete(jsonl.harness.store.delete_session(&session))
        .await
        .expect("delete live session");
    create_session(&jsonl.harness.store, replacement).await;
    assert!(
        must_complete(participant(&jsonl.harness).capture(&jsonl.harness.scope))
            .await
            .is_err(),
        "complete metadata skew after delete/recreate fails capture"
    );

    // Recreating with an identical complete SessionMeta is intentionally indistinguishable.
    must_complete(jsonl.harness.store.delete_session(&session))
        .await
        .expect("delete replacement session");
    create_session(&jsonl.harness.store, original.clone()).await;
    let payload = capture_payload(&jsonl.harness).await;
    assert_eq!(payload_view(&payload).sessions[0].meta, original);
}

#[tokio::test]
async fn jsonl_capture_rejects_corrupt_history_without_repair() {
    let jsonl = setup_jsonl().await;
    let session = SessionId::new("jsonl-corrupt");
    let meta = rich_meta(&session, 100);
    create_session(&jsonl.harness.store, meta.clone()).await;
    let agent = AgentId::new(ROOT_AGENT);
    append_history(
        &jsonl.harness.store,
        &session,
        &agent,
        &[user_message("valid record", 1)],
    )
    .await;
    let controller = Arc::new(MockController::new(vec![meta]));
    register_controller(&jsonl.harness, controller);

    let path = managed_path(
        jsonl.data_dir(),
        &session,
        &format!("agents/{}.jsonl", agent.0),
    );
    let mut corrupt = std::fs::read(&path).expect("read history file");
    corrupt.extend_from_slice(b"{\"role\":");
    std::fs::write(&path, &corrupt).expect("write corrupt trailing record");

    assert!(
        must_complete(participant(&jsonl.harness).capture(&jsonl.harness.scope))
            .await
            .is_err(),
        "invalid trailing JSONL record fails capture"
    );
    assert_eq!(
        std::fs::read(&path).expect("reread history file"),
        corrupt,
        "capture never repairs or truncates corrupt history"
    );
    let lease = must_complete(jsonl.harness.store.lease_session(&session))
        .await
        .expect("lease after failed capture");
    must_complete(lease.release()).await.expect("release probe lease");
}

#[tokio::test]
async fn jsonl_pending_history_marker_is_agent_scoped_and_blocks_checkpoints() {
    let (jsonl, _, session, agent, _history) = jsonl_baseline().await;
    let sibling = AgentId::new("sibling-agent");
    let sibling_history = vec![user_message("sibling before marker", 1)];
    append_history(&jsonl.harness.store, &session, &sibling, &sibling_history).await;
    let payload = capture_payload(&jsonl.harness).await;

    let pending_agent = AgentId::new("pending-only-agent");
    let marker = managed_path(
        jsonl.data_dir(),
        &session,
        &format!("agents/{}.jsonl.pending", pending_agent.0),
    );
    std::fs::write(&marker, b"").expect("create pending-only history marker");

    // The lease is acquired after the unresolved marker already exists.
    let lease = must_complete(jsonl.harness.store.lease_session(&session))
        .await
        .expect("lease with pending-only history");
    assert!(
        must_complete(lease.load_messages(&pending_agent))
            .await
            .is_err(),
        "a marker without a history file is not an empty history"
    );
    assert!(
        must_complete(lease.append_message(&pending_agent, user_message("blocked", 2)))
            .await
            .is_err(),
        "a pending-only history cannot be appended"
    );
    assert!(
        must_complete(lease.fork_messages(&pending_agent, &agent))
            .await
            .is_err(),
        "an ordinary fork cannot read a pending source"
    );
    assert!(
        must_complete(lease.fork_messages(&agent, &pending_agent))
            .await
            .is_err(),
        "an ordinary fork cannot replace a pending target"
    );
    assert!(
        must_complete(lease.fork_child_messages(&pending_agent, &agent, None))
            .await
            .is_err(),
        "a bounded fork cannot read a pending source"
    );
    assert!(
        must_complete(lease.fork_child_messages(&agent, &pending_agent, None))
            .await
            .is_err(),
        "a bounded fork cannot replace a pending target"
    );
    assert!(
        must_complete(lease.fork_messages(&pending_agent, &pending_agent))
            .await
            .is_err(),
        "even an ordinary self-fork must reject a pending history"
    );
    assert!(
        must_complete(lease.fork_child_messages(&agent, &agent, None))
            .await
            .is_err(),
        "a child-only self-fork is invalid"
    );

    must_complete(lease.release()).await.expect("release pending-marker lease");

    assert!(
        must_complete(participant(&jsonl.harness).capture(&jsonl.harness.scope))
            .await
            .is_err(),
        "capture rejects a marker-only history entry"
    );
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &payload,
        "restore preflight rejects a marker-only history entry",
    )
    .await;
    let sibling_lease = must_complete(jsonl.harness.store.lease_session(&session))
        .await
        .expect("fresh lease with unrelated pending marker");
    assert_eq!(
        must_complete(sibling_lease.load_messages(&sibling))
            .await
            .expect("read sibling history despite unrelated marker"),
        sibling_history,
        "a pending marker for another agent does not block reads"
    );
    must_complete(
        sibling_lease.append_message(&sibling, user_message("sibling after marker", 3)),
    )
    .await
    .expect("append sibling despite unrelated marker");
    assert_eq!(
        must_complete(sibling_lease.load_messages(&sibling))
            .await
            .expect("read appended sibling history")
            .len(),
        2
    );
    must_complete(sibling_lease.release()).await.expect("release sibling lease");
    assert!(marker.exists(), "checkpoint failures do not resolve the marker");
}

#[tokio::test]
async fn jsonl_restore_preflight_accepts_absent_agents_directory_as_empty_set() {
    let jsonl = setup_jsonl().await;
    let session = SessionId::new("jsonl-no-agents");
    let meta = rich_meta(&session, 100);
    create_session(&jsonl.harness.store, meta.clone()).await;
    let controller = Arc::new(MockController::new(vec![meta.clone()]));
    register_controller(&jsonl.harness, controller);
    let payload = capture_payload(&jsonl.harness).await;
    let view = payload_view(&payload);
    assert_eq!(view.sessions.len(), 1);
    assert!(view.sessions[0].agents.is_empty());
    assert_eq!(
        view.sessions[0]
            .files
            .iter()
            .map(|file| file.relative_path.as_str())
            .collect::<Vec<_>>(),
        vec!["meta.json"]
    );

    // An absent `agents/` directory is equivalent to an empty captured agent set.
    let agents_dir = managed_path(jsonl.data_dir(), &session, "agents");
    std::fs::remove_dir(&agents_dir).expect("remove empty agents directory");
    assert!(!agents_dir.exists());
    prepare_and_apply(&jsonl.harness, &payload).await;
    assert_eq!(
        must_complete(jsonl.harness.store.load_session(&session))
            .await
            .expect("load session after empty-agent preflight"),
        meta
    );
}

#[tokio::test]
async fn jsonl_restore_preflight_accepts_exact_data_and_releases_leases() {
    let (jsonl, payload, session, agent, history) = jsonl_baseline().await;
    let meta_before = read_managed(jsonl.data_dir(), &session, "meta.json");
    let agent_path = format!("agents/{}.jsonl", agent.0);
    let history_before = read_managed(jsonl.data_dir(), &session, &agent_path);

    let participant = participant(&jsonl.harness);
    let prepared = must_complete(participant.prepare_restore(
        &jsonl.harness.scope,
        SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
        &payload,
    ))
    .await
    .expect("exact baseline passes preflight");

    // Every preflight lease is released before prepare_restore returns.
    let probe = must_complete(jsonl.harness.store.lease_session(&session))
        .await
        .expect("lease after prepare");
    // Apply must not acquire or revalidate the captured session lease.
    must_complete(participant.apply_restore(&jsonl.harness.scope, prepared))
        .await
        .expect("apply jsonl restore while an external lease is held");
    must_complete(probe.release()).await.expect("release probe lease");
    assert_eq!(
        read_managed(jsonl.data_dir(), &session, "meta.json"),
        meta_before
    );
    assert_eq!(
        read_managed(jsonl.data_dir(), &session, &agent_path),
        history_before
    );
    assert_eq!(
        load_history(&jsonl.harness.store, &session, &agent).await,
        history
    );
}

#[tokio::test]
async fn jsonl_v2_fingerprints_the_turn_journal_and_rejects_byte_drift() {
    let jsonl = setup_jsonl().await;
    let session = SessionId::new("jsonl-metrics-checkpoint");
    let meta = rich_meta(&session, 100);
    create_session(&jsonl.harness.store, meta.clone()).await;
    let records = vec![
        metrics_record("jsonl-root-record", None, &AgentId::new(ROOT_AGENT), 110),
        metrics_record(
            "jsonl-child-record",
            Some("jsonl-root-record"),
            &AgentId::new(SUB_AGENT),
            120,
        ),
    ];
    append_turn_metrics(&jsonl.harness.store, &session, &records).await;
    register_controller(
        &jsonl.harness,
        Arc::new(MockController::new(vec![meta])),
    );

    let payload = capture_payload(&jsonl.harness).await;
    let view = payload_view(&payload);
    let snapshot = &view.sessions[0];
    assert_eq!(snapshot.turn_metrics, records);
    assert_eq!(
        snapshot
            .files
            .iter()
            .map(|file| file.relative_path.as_str())
            .collect::<Vec<_>>(),
        vec!["meta.json", "turns.jsonl"]
    );
    for file in &snapshot.files {
        assert_file_fingerprint(jsonl.data_dir(), &session, file);
    }
    let journal_before = read_managed(jsonl.data_dir(), &session, "turns.jsonl");

    let participant = participant(&jsonl.harness);
    let prepared = must_complete(participant.prepare_restore(
        &jsonl.harness.scope,
        SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
        &payload,
    ))
    .await
    .expect("preflight exact turn journal");
    must_complete(participant.apply_restore(&jsonl.harness.scope, prepared))
        .await
        .expect("apply leaves JSONL authoritative");
    assert_eq!(
        read_managed(jsonl.data_dir(), &session, "turns.jsonl"),
        journal_before,
        "JSONL restore never writes the journal"
    );

    let mut drift = journal_before.clone();
    let newline = drift
        .iter()
        .position(|byte| *byte == b'\n')
        .expect("journal record terminator");
    let first_record = serde_json::from_slice::<Value>(&drift[..newline])
        .expect("parse first journal record");
    let mut fields: Vec<_> = first_record
        .as_object()
        .expect("journal record object")
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    fields.reverse();
    let mut reordered_fields = Map::new();
    for (key, value) in fields {
        reordered_fields.insert(key, value);
    }
    let reordered = Value::Object(reordered_fields);
    let reordered = serde_json::to_vec(&reordered).expect("serialize reordered record");
    assert_eq!(
        serde_json::from_slice::<TurnMetricsRecord>(&reordered).expect("parse reordered record"),
        records[0],
        "same-length drift preserves parsed journal state"
    );
    assert_eq!(reordered.len(), newline, "field order preserves journal byte length");
    assert_ne!(reordered.as_slice(), &drift[..newline], "field order changes journal bytes");
    drift[..newline].copy_from_slice(&reordered);
    assert_eq!(drift.len(), journal_before.len(), "fingerprint drift has equal length");
    std::fs::write(managed_path(jsonl.data_dir(), &session, "turns.jsonl"), &drift)
        .expect("write parsed-but-byte-different journal");
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &payload,
        "turn journal byte drift must fail exact fingerprint preflight",
    )
    .await;
    assert_eq!(
        read_managed(jsonl.data_dir(), &session, "turns.jsonl"),
        drift,
        "failed preflight never repairs journal drift"
    );
    let journal_path = managed_path(jsonl.data_dir(), &session, "turns.jsonl");
    std::fs::write(&journal_path, &journal_before).expect("restore captured journal bytes");
    let pending = journal_path.with_file_name(".turns.jsonl.pending");
    std::fs::write(&pending, b"").expect("create pending append sentinel");
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &payload,
        "checkpoint preflight rejects a pending journal append",
    )
    .await;
    assert_eq!(
        std::fs::read(&journal_path).expect("read journal after pending preflight"),
        journal_before
    );
    std::fs::remove_file(pending).expect("remove test pending marker");
}

#[tokio::test]
async fn jsonl_checkpoint_captures_and_preflights_child_registry() {
    let jsonl = setup_jsonl().await;
    let session = SessionId::new("jsonl-child-registry");
    let meta = rich_meta(&session, 100);
    create_session(&jsonl.harness.store, meta.clone()).await;
    let mut conversation = ChildConversation {
        child_agent_id: AgentId::new(SUB_AGENT),
        parent_agent_id: AgentId::new(ROOT_AGENT),
        role: Some("worker".to_string()),
        context_mode: ContextMode::Isolated,
        title: Some("Checkpoint child".to_string()),
        created_at: Some(100),
        resumed_at: None,
    };
    register_child_conversation(&jsonl.harness.store, &session, &conversation).await;
    let resume_lease = must_complete(jsonl.harness.store.lease_session(&session))
        .await
        .expect("lease for JSONL child resume");
    assert!(resume_lease
        .record_child_resume(&conversation.child_agent_id, 500)
        .await
        .expect("record JSONL child resume"));
    must_complete(resume_lease.release()).await.expect("release JSONL child resume lease");
    conversation.resumed_at = Some(500);
    register_controller(
        &jsonl.harness,
        Arc::new(MockController::new(vec![meta])),
    );

    let payload = capture_payload(&jsonl.harness).await;
    let view = payload_view(&payload);
    let snapshot = &view.sessions[0];
    assert_eq!(snapshot.child_conversations, vec![conversation.clone()]);
    assert_eq!(
        snapshot
            .files
            .iter()
            .map(|file| file.relative_path.as_str())
            .collect::<Vec<_>>(),
        vec!["children.jsonl", "meta.json"]
    );
    for file in &snapshot.files {
        assert_file_fingerprint(jsonl.data_dir(), &session, file);
    }
    let registry_before = read_managed(jsonl.data_dir(), &session, "children.jsonl");
    let participant = participant(&jsonl.harness);
    let prepared = must_complete(participant.prepare_restore(
        &jsonl.harness.scope,
        SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
        &payload,
    ))
    .await
    .expect("exact child registry passes preflight");
    must_complete(participant.apply_restore(&jsonl.harness.scope, prepared))
        .await
        .expect("JSONL apply leaves the registry authoritative");
    assert_eq!(
        read_managed(jsonl.data_dir(), &session, "children.jsonl"),
        registry_before,
        "JSONL restore never rewrites the child registry"
    );

    let mut old_v2: Value = serde_json::from_slice(&payload).expect("v3 payload");
    strip_v3_recovery_fields(&mut old_v2);
    for snapshot in old_v2["sessions"].as_array_mut().expect("session array") {
        let snapshot = snapshot.as_object_mut().expect("session object");
        snapshot.remove("child_conversations");
        snapshot
            .get_mut("files")
            .and_then(Value::as_array_mut)
            .expect("file fingerprint array")
            .retain(|file| file["relative_path"].as_str() != Some("children.jsonl"));
    }
    let old_v2 = serde_json::to_vec(&old_v2).expect("serialize old v2 payload");
    assert_prepare_checkpoint_error_version(
        &jsonl.harness,
        2,
        &old_v2,
        "old v2 payload treats untracked child registry as drift",
    )
    .await;

    let newline = registry_before
        .iter()
        .position(|byte| *byte == b'\n')
        .expect("child registry registration terminator");
    let record = serde_json::from_slice::<Value>(&registry_before[..newline])
        .expect("parse child registration record");
    let mut fields: Vec<_> = record
        .as_object()
        .expect("child registration record object")
        .iter()
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect();
    fields.reverse();
    let mut reordered_fields = Map::new();
    for (key, value) in fields {
        reordered_fields.insert(key, value);
    }
    let reordered = serde_json::to_vec(&Value::Object(reordered_fields))
        .expect("serialize reordered child registration");
    let mut raw_registration = conversation.clone();
    raw_registration.resumed_at = None;
    assert_eq!(
        serde_json::from_slice::<ChildConversation>(&reordered)
            .expect("parse reordered child registration"),
        raw_registration,
        "the registration row retains its own timestamp while resume is a later journal record"
    );
    assert_eq!(reordered.len(), newline, "field order preserves record byte length");
    assert_ne!(
        reordered.as_slice(),
        &registry_before[..newline],
        "field order changes registration bytes"
    );
    let mut drift = reordered;
    drift.extend_from_slice(&registry_before[newline..]);
    assert_eq!(
        drift.len(),
        registry_before.len(),
        "reordering leaves the complete journal length unchanged"
    );
    std::fs::write(
        managed_path(jsonl.data_dir(), &session, "children.jsonl"),
        &drift,
    )
    .expect("write parsed-but-byte-different registry");
    let lease = must_complete(jsonl.harness.store.lease_session(&session))
        .await
        .expect("lease reordered child registry");
    assert_eq!(
        lease
            .load_child_conversation(&conversation.child_agent_id)
            .await
            .expect("fold reordered registration and resume record"),
        Some(conversation.clone()),
        "the reordered registration plus its existing resume update has unchanged semantics"
    );
    must_complete(lease.release()).await.expect("release reordered registry lease");
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &payload,
        "same-length child registry byte drift fails preflight",
    )
    .await;
    assert_eq!(
        read_managed(jsonl.data_dir(), &session, "children.jsonl"),
        drift,
        "failed preflight never repairs registry drift"
    );
    std::fs::write(
        managed_path(jsonl.data_dir(), &session, "children.jsonl"),
        &registry_before,
    )
    .expect("restore captured registry bytes");

    let pending = managed_path(jsonl.data_dir(), &session, ".children.jsonl.pending");
    std::fs::write(&pending, b"").expect("create pending child registry marker");
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &payload,
        "preflight rejects a pending child registry append",
    )
    .await;
    std::fs::remove_file(pending).expect("remove pending child registry marker");

    let later = ChildConversation {
        child_agent_id: AgentId::new("later-child"),
        parent_agent_id: AgentId::new(ROOT_AGENT),
        role: None,
        title: None,
        context_mode: ContextMode::SharedWorkspace,
        created_at: None,
        resumed_at: None,
    };
    register_child_conversation(&jsonl.harness.store, &session, &later).await;
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &payload,
        "later child registry append is rejected as drift",
    )
    .await;
}

#[tokio::test]
async fn jsonl_legacy_v1_accepts_its_file_set_and_rejects_a_later_journal() {
    let jsonl = setup_jsonl().await;
    let session = SessionId::new("jsonl-legacy-journal");
    let meta = rich_meta(&session, 100);
    create_session(&jsonl.harness.store, meta.clone()).await;
    register_controller(
        &jsonl.harness,
        Arc::new(MockController::new(vec![meta])),
    );
    let payload = capture_payload(&jsonl.harness).await;
    let mut legacy: Value = serde_json::from_slice(&payload).expect("v3 payload");
    strip_v3_recovery_fields(&mut legacy);
    for snapshot in legacy["sessions"].as_array_mut().expect("session array") {
        let snapshot = snapshot.as_object_mut().expect("session object");
        snapshot.remove("turn_metrics");
        snapshot.remove("child_conversations");
    }
    let legacy = serde_json::to_vec(&legacy).expect("serialize legacy v1 payload");

    let participant = participant(&jsonl.harness);
    let prepared = must_complete(participant.prepare_restore(
        &jsonl.harness.scope,
        1,
        &legacy,
    ))
    .await
    .expect("v1 verifies its original managed files");
    must_complete(participant.apply_restore(&jsonl.harness.scope, prepared))
        .await
        .expect("v1 apply performs no JSONL write");
    let journal_path = managed_path(jsonl.data_dir(), &session, "turns.jsonl");
    assert!(!journal_path.exists(), "v1 restore does not create a journal");

    append_turn_metrics(
        &jsonl.harness.store,
        &session,
        &[metrics_record(
            "later-record",
            None,
            &AgentId::new(ROOT_AGENT),
            130,
        )],
    )
    .await;
    let journal_after_append = std::fs::read(&journal_path).expect("read later journal");
    let result = must_complete(
        participant.prepare_restore(&jsonl.harness.scope, 1, &legacy),
    )
    .await;
    assert_checkpoint_error(result, "legacy v1 rejects later journal file");
    assert_eq!(
        std::fs::read(&journal_path).expect("reread later journal"),
        journal_after_append,
        "failed v1 preflight never modifies the later journal"
    );
}

#[tokio::test]
async fn jsonl_restore_preflight_rejects_missing_session() {
    let (jsonl, payload, session, _agent, _history) = jsonl_baseline().await;
    must_complete(jsonl.harness.store.delete_session(&session))
        .await
        .expect("delete captured session");
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &payload,
        "missing captured session must fail preflight",
    ).await;
}

#[tokio::test]
async fn jsonl_restore_preflight_rejects_missing_added_and_renamed_agent_files() {
    {
        let (jsonl, payload, session, agent, _history) = jsonl_baseline().await;
        let path = managed_path(
            jsonl.data_dir(),
            &session,
            &format!("agents/{}.jsonl", agent.0),
        );
        std::fs::remove_file(&path).expect("remove captured agent file");
        assert_prepare_checkpoint_error(
            &jsonl.harness,
            &payload,
            "missing captured agent file must fail preflight",
        ).await;
    }
    {
        let (jsonl, payload, session, agent, _history) = jsonl_baseline().await;
        let extra = managed_path(
            jsonl.data_dir(),
            &session,
            &format!("agents/{}.jsonl", agent.0),
        );
        let renamed = managed_path(jsonl.data_dir(), &session, "agents/renamed.jsonl");
        std::fs::rename(&extra, &renamed).expect("rename captured agent file");
        assert_prepare_checkpoint_error(
            &jsonl.harness,
            &payload,
            "renamed captured agent file must fail preflight",
        ).await;
    }
    {
        let (jsonl, payload, session, _agent, _history) = jsonl_baseline().await;
        let extra = managed_path(jsonl.data_dir(), &session, "agents/added.jsonl");
        std::fs::write(&extra, b"").expect("add empty agent file");
        assert_prepare_checkpoint_error(
            &jsonl.harness,
            &payload,
            "added agent file must fail exact managed-set preflight",
        ).await;
    }
}

#[tokio::test]
async fn jsonl_restore_preflight_rejects_byte_drift_even_when_parsed_state_matches() {
    {
        let (jsonl, payload, session, agent, _history) = jsonl_baseline().await;
        let relative = format!("agents/{}.jsonl", agent.0);
        let path = managed_path(jsonl.data_dir(), &session, &relative);
        let mut bytes = std::fs::read(&path).expect("read agent file");
        let newline = bytes
            .iter()
            .position(|byte| *byte == b'\n')
            .expect("agent record newline");
        // JSON permits trailing whitespace; the parsed history is unchanged while the exact
        // captured bytes and digest differ.
        bytes.insert(newline, b' ');
        std::fs::write(&path, &bytes).expect("write whitespace drift");
        assert_prepare_checkpoint_error(
            &jsonl.harness,
            &payload,
            "agent byte drift must fail even with equal parsed messages",
        ).await;
        assert_eq!(
            std::fs::read(&path).expect("reread agent file"),
            bytes,
            "preflight never repairs drift"
        );
    }
    {
        let (jsonl, payload, session, _agent, _history) = jsonl_baseline().await;
        let path = managed_path(jsonl.data_dir(), &session, "meta.json");
        let mut bytes = std::fs::read(&path).expect("read metadata");
        bytes.push(b' ');
        std::fs::write(&path, &bytes).expect("write metadata whitespace drift");
        assert_prepare_checkpoint_error(
            &jsonl.harness,
            &payload,
            "metadata byte drift must fail even with equal parsed metadata",
        ).await;
        assert_eq!(
            std::fs::read(&path).expect("reread metadata"),
            bytes,
            "preflight never rewrites metadata"
        );
    }
}

#[tokio::test]
async fn jsonl_restore_preflight_rejects_corrupt_history() {
    let (jsonl, payload, session, agent, _history) = jsonl_baseline().await;
    let path = managed_path(
        jsonl.data_dir(),
        &session,
        &format!("agents/{}.jsonl", agent.0),
    );
    let mut corrupt = std::fs::read(&path).expect("read agent file");
    corrupt.extend_from_slice(b"{\"incomplete\":");
    std::fs::write(&path, &corrupt).expect("write corrupt trailing record");
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &payload,
        "corrupt history must fail preflight",
    ).await;
    assert_eq!(
        std::fs::read(&path).expect("reread agent file"),
        corrupt,
        "preflight never repairs corrupt history"
    );
    let probe = must_complete(jsonl.harness.store.lease_session(&session))
        .await
        .expect("lease after failed preflight");
    must_complete(probe.release()).await.expect("release probe lease");
}

#[tokio::test]
async fn jsonl_apply_accepts_post_preflight_drift_without_overwriting_it() {
    let (jsonl, payload, session, agent, mut history) = jsonl_baseline().await;
    let participant = participant(&jsonl.harness);
    let prepared = must_complete(participant.prepare_restore(
        &jsonl.harness.scope,
        SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
        &payload,
    ))
    .await
    .expect("baseline preflight");

    // A cooperating process appends after preflight and before overall restore apply.
    let post_preflight = user_message("post-preflight append", 99);
    let lease = must_complete(jsonl.harness.store.lease_session(&session))
        .await
        .expect("lease for post-preflight append");
    lease
        .append_message(&agent, post_preflight.clone())
        .await
        .expect("append after preflight");
    must_complete(lease.release()).await.expect("release append lease");
    history.push(post_preflight);

    // An unrelated session created after preflight is also left untouched.
    let newer = SessionId::new("jsonl-newer");
    let newer_meta = rich_meta(&newer, 400);
    create_session(&jsonl.harness.store, newer_meta.clone()).await;

    must_complete(participant.apply_restore(&jsonl.harness.scope, prepared))
        .await
        .expect("apply after accepted drift");
    assert_eq!(
        load_history(&jsonl.harness.store, &session, &agent).await,
        history,
        "apply never overwrites newer appended history"
    );
    let listed = must_complete(jsonl.harness.store.list_sessions())
        .await
        .expect("list after apply");
    assert!(listed.contains(&newer_meta));
}

#[tokio::test]
async fn jsonl_apply_accepts_post_preflight_delete_recreate_without_overwrite() {
    let (jsonl, payload, session, agent, _history) = jsonl_baseline().await;
    let participant = participant(&jsonl.harness);
    let prepared = must_complete(participant.prepare_restore(
        &jsonl.harness.scope,
        SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
        &payload,
    ))
    .await
    .expect("baseline preflight");

    // Delete/recreate the same SessionId with a different complete metadata record after
    // preflight; this is accepted live multiwriter behavior and must not be overwritten.
    must_complete(jsonl.harness.store.delete_session(&session))
        .await
        .expect("delete captured session after preflight");
    let replacement = rich_meta(&session, 900);
    create_session(&jsonl.harness.store, replacement.clone()).await;

    must_complete(participant.apply_restore(&jsonl.harness.scope, prepared))
        .await
        .expect("apply after accepted delete/recreate");
    assert_eq!(
        must_complete(jsonl.harness.store.load_session(&session))
            .await
            .expect("load recreated session"),
        replacement
    );
    assert_eq!(
        load_history(&jsonl.harness.store, &session, &agent).await,
        Vec::<DialogMessage>::new(),
        "apply never restores payload history onto a recreated session"
    );
}

#[tokio::test]
async fn jsonl_restore_preflight_rejects_payload_under_different_data_dir() {
    let source = setup_jsonl().await;
    let session = SessionId::new("jsonl-other-root");
    let meta = rich_meta(&session, 100);
    create_session(&source.harness.store, meta.clone()).await;
    let controller = Arc::new(MockController::new(vec![meta.clone()]));
    register_controller(&source.harness, controller);
    let payload = capture_payload(&source.harness).await;

    let target = setup_jsonl().await;
    assert_prepare_checkpoint_error(
        &target.harness,
        &payload,
        "captured files missing under a different active data_dir",
    ).await;
    assert_eq!(
        must_complete(source.harness.store.list_sessions())
            .await
            .expect("source namespace remains authoritative"),
        vec![meta]
    );
}

#[tokio::test]
async fn jsonl_payload_validation_rejects_invalid_or_tampered_fingerprints() {
    let (jsonl, payload, _session, _agent, _history) = jsonl_baseline().await;
    let baseline: Value = serde_json::from_slice(&payload).expect("payload value");

    let mut unsafe_path = baseline.clone();
    unsafe_path["sessions"][0]["files"][0]["relative_path"] = json!("../meta.json");
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &serde_json::to_vec(&unsafe_path).expect("unsafe path payload"),
        "unsafe managed relative path",
    ).await;

    let mut missing_meta = baseline.clone();
    missing_meta["sessions"][0]["files"]
        .as_array_mut()
        .expect("files array")
        .retain(|file| file["relative_path"].as_str() != Some("meta.json"));
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &serde_json::to_vec(&missing_meta).expect("missing meta payload"),
        "missing metadata fingerprint",
    ).await;

    let mut extra = baseline.clone();
    extra["sessions"][0]["files"]
        .as_array_mut()
        .expect("files array")
        .push(json!({
            "relative_path": "agents/extra.jsonl",
            "byte_len": 0,
            "sha256": vec![0u8; 32],
        }));
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &serde_json::to_vec(&extra).expect("extra fingerprint payload"),
        "fingerprint without a captured agent",
    ).await;

    let mut unsorted = baseline.clone();
    unsorted["sessions"][0]["files"]
        .as_array_mut()
        .expect("files array")
        .reverse();
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &serde_json::to_vec(&unsorted).expect("unsorted payload"),
        "unsorted fingerprint paths",
    ).await;

    let mut byte_len = baseline.clone();
    let files = byte_len["sessions"][0]["files"]
        .as_array_mut()
        .expect("files array");
    let meta_file = files
        .iter_mut()
        .find(|file| file["relative_path"].as_str() == Some("meta.json"))
        .expect("metadata fingerprint");
    meta_file["byte_len"] = json!(0);
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &serde_json::to_vec(&byte_len).expect("byte length payload"),
        "fingerprint byte length drift",
    ).await;

    let mut other_session = baseline.clone();
    other_session["sessions"][0]["meta"]["session_id"] = json!("jsonl-other");
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &serde_json::to_vec(&other_session).expect("session id payload"),
        "payload session id without a matching stored session",
    ).await;

    let mut metadata_content = baseline.clone();
    metadata_content["sessions"][0]["meta"]["title"] = json!("tampered title");
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &serde_json::to_vec(&metadata_content).expect("metadata content payload"),
        "payload metadata differing from authoritative bytes",
    ).await;

    let mut history_content = baseline.clone();
    history_content["sessions"][0]["agents"][0]["messages"][0]["content"] =
        json!("tampered history");
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &serde_json::to_vec(&history_content).expect("history content payload"),
        "payload history differing from authoritative bytes",
    ).await;

    // Failed prepare calls never mutated the live namespace.
    assert_eq!(
        must_complete(jsonl.harness.store.list_sessions())
            .await
            .expect("list after failed prepares"),
        vec![rich_meta(&SessionId::new("jsonl-baseline"), 300)]
    );
}

#[tokio::test]
async fn jsonl_restore_rejects_memory_payload() {
    let memory = setup(memory_document()).await;
    let memory_session = SessionId::new("memory-payload");
    create_session(
        &memory.store,
        rich_meta(&memory_session, 100),
    )
    .await;
    let memory_payload = capture_payload(&memory).await;

    let jsonl = setup_jsonl().await;
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &memory_payload,
        "Memory payload with active JSONL backend",
    ).await;
}

#[tokio::test]
async fn memory_checkpoint_rejects_legacy_model_metadata() {
    let capture = setup(memory_document()).await;
    let legacy_session = SessionId::new("legacy-model-capture");
    let mut legacy_meta = rich_meta(&legacy_session, 100);
    legacy_meta
        .metadata
        .insert("model".to_string(), "legacy-provider/legacy-model".to_string());
    create_session(&capture.store, legacy_meta.clone()).await;
    assert_checkpoint_error(
        must_complete(participant(&capture).capture(&capture.scope)).await,
        "capture of legacy model metadata",
    );
    assert_eq!(
        must_complete(capture.store.list_sessions())
            .await
            .expect("list after rejected capture"),
        vec![legacy_meta],
        "failed capture does not rewrite stored metadata"
    );

    let source = setup(memory_document()).await;
    let session = SessionId::new("legacy-model-restore");
    create_session(&source.store, rich_meta(&session, 200)).await;
    let baseline = capture_payload(&source).await;

    let restored = setup(memory_document()).await;
    let existing = rich_meta(&SessionId::new("preexisting-before-model-restore"), 300);
    create_session(&restored.store, existing.clone()).await;
    let before = must_complete(restored.store.list_sessions())
        .await
        .expect("list before rejected restore");

    let mut legacy_v2: Value = serde_json::from_slice(&baseline).expect("v3 checkpoint payload");
    strip_v3_recovery_fields(&mut legacy_v2);
    legacy_v2["sessions"][0]["meta"]["metadata"]["model"] =
        json!("legacy-provider/legacy-model");
    assert_checkpoint_error(
        must_complete(participant(&restored).prepare_restore(
            &restored.scope,
            2,
            &serde_json::to_vec(&legacy_v2).expect("serialize legacy v2 payload"),
        ))
        .await,
        "v2 restore with suffixless primary model",
    );

    let mut legacy_v1 = serde_json::from_value::<Value>(json!(legacy_v2))
        .expect("clone legacy v2 payload");
    for snapshot in legacy_v1["sessions"].as_array_mut().expect("session array") {
        let snapshot = snapshot.as_object_mut().expect("session object");
        snapshot.remove("turn_metrics");
        snapshot.remove("child_conversations");
        let metadata = snapshot["meta"]
            .as_object_mut()
            .expect("session metadata object");
        metadata.remove("directory");
        metadata["metadata"]["model"] = Value::Null;
        metadata["metadata"]
            .as_object_mut()
            .expect("reserved metadata map")
            .remove("model");
        metadata["metadata"]["model_fallbacks"] =
            json!("legacy-provider/legacy-fallback");
    }
    assert_checkpoint_error(
        must_complete(participant(&restored).prepare_restore(
            &restored.scope,
            1,
            &serde_json::to_vec(&legacy_v1).expect("serialize legacy v1 payload"),
        ))
        .await,
        "v1 restore with suffixless fallback model",
    );
    assert_eq!(
        must_complete(restored.store.list_sessions())
            .await
            .expect("list after rejected restores"),
        before,
        "failed restore preflight never applies checkpoint metadata"
    );
}

#[tokio::test]
async fn jsonl_checkpoint_rejects_legacy_model_metadata_without_file_mutation() {
    let jsonl = setup_jsonl().await;
    let session = SessionId::new("jsonl-legacy-model-checkpoint");
    let meta = rich_meta(&session, 100);
    create_session(&jsonl.harness.store, meta.clone()).await;
    let controller = Arc::new(MockController::new(vec![meta.clone()]));
    register_controller(&jsonl.harness, Arc::clone(&controller));
    let payload = capture_payload(&jsonl.harness).await;
    let metadata_path = managed_path(jsonl.data_dir(), &session, "meta.json");

    let mut legacy_payload: Value = serde_json::from_slice(&payload).expect("v2 payload");
    legacy_payload["sessions"][0]["meta"]["metadata"]["model"] =
        json!("legacy-provider/legacy-model");
    let metadata_before = std::fs::read(&metadata_path).expect("read JSONL metadata");
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &serde_json::to_vec(&legacy_payload).expect("serialize legacy model payload"),
        "restore with suffixless model metadata",
    )
    .await;
    assert_eq!(
        std::fs::read(&metadata_path).expect("read metadata after rejected restore"),
        metadata_before,
        "rejected JSONL restore preflight is read-only"
    );

    let invalid_metadata = BTreeMap::from([(
        "model".to_string(),
        Some("legacy-provider/legacy-model".to_string()),
    )]);
    let invalid_meta = jsonl
        .harness
        .store
        .update_session_metadata(&session, invalid_metadata)
        .await
        .expect("write legacy session metadata fixture");
    controller.set(vec![invalid_meta]);
    let metadata_before_capture = std::fs::read(&metadata_path).expect("read legacy metadata");
    assert_checkpoint_error(
        must_complete(participant(&jsonl.harness).capture(&jsonl.harness.scope)).await,
        "JSONL capture with suffixless model metadata",
    );
    assert_eq!(
        std::fs::read(&metadata_path).expect("read metadata after rejected capture"),
        metadata_before_capture,
        "rejected JSONL capture never rewrites persisted metadata"
    );
}

#[tokio::test]
async fn memory_checkpoint_v3_round_trips_recovery_records_and_invalidates_freshness() {
    let harness = setup(memory_document()).await;
    let session = SessionId::new("memory-v3-recovery");
    create_session(&harness.store, rich_meta(&session, 100)).await;
    let root = AgentId::new(ROOT_AGENT);
    let history = vec![
        DialogMessage::system("system", 1),
        user_message("user", 2),
        assistant_message("assistant", 3),
    ];
    append_history(&harness.store, &session, &root, &history).await;
    let mut record = agent_recovery(&session, &root, AgentLaunchKind::Root, None, 0, &history);
    record.phase = AgentRecoveryPhase::Prepared;
    record.latest_request_anchor = Some(TurnDisplayAnchor {
        session_id: session.clone(),
        agent_id: root.clone(),
        turn_id: TurnId::new("turn-recovery-anchor"),
        record_id: "root-record".to_string(),
        root_record_id: "root-record".to_string(),
        parent_record_id: None,
        parent_agent_id: None,
        kind: TurnDisplayAnchorKind::ExecutionInput,
        root_reply_ordinal: None,
        interval_index: None,
    });
    record.retry.eligible = true;
    record.retry.block_reason = None;
    store_recovery(&harness.store, &session, &root, &record).await;

    let payload = capture_payload(&harness).await;
    let view = payload_view(&payload);
    assert_eq!(view.sessions[0].recovery_records.len(), 1);
    assert_eq!(view.sessions[0].recovery_records[0].agent_id, root);
    assert_eq!(view.sessions[0].recovery_records[0].recovery, record);

    let baseline: Value = serde_json::from_slice(&payload).expect("v3 payload");
    let mut bad_identity = baseline.clone();
    bad_identity["sessions"][0]["recovery_records"][0]["agent_id"] = json!("other-agent");
    assert_checkpoint_error(
        must_complete(participant(&harness).prepare_restore(
            &harness.scope,
            SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
            &serde_json::to_vec(&bad_identity).expect("bad identity payload"),
        ))
        .await,
        "recovery record identity mismatch",
    );
    let mut duplicate = baseline.clone();
    let records = duplicate["sessions"][0]["recovery_records"]
        .as_array_mut()
        .expect("recovery record array");
    let first = records[0].clone();
    records.push(first);
    assert_checkpoint_error(
        must_complete(participant(&harness).prepare_restore(
            &harness.scope,
            SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
            &serde_json::to_vec(&duplicate).expect("duplicate recovery payload"),
        ))
        .await,
        "duplicate recovery record",
    );
    let mut bad_version = baseline.clone();
    bad_version["sessions"][0]["recovery_records"][0]["recovery"]["version"] = json!(99);
    assert_checkpoint_error(
        must_complete(participant(&harness).prepare_restore(
            &harness.scope,
            SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
            &serde_json::to_vec(&bad_version).expect("bad version payload"),
        ))
        .await,
        "unsupported recovery record version",
    );

    let restored = setup(memory_document()).await;
    prepare_and_apply(&restored, &payload).await;
    let loaded = load_recovery(&restored.store, &session, &root)
        .await
        .expect("restored recovery record");
    assert!(!loaded.retry.eligible);
    assert_eq!(
        loaded.retry.block_reason,
        Some(AgentRetryBlockReason::UnverifiedFreshness)
    );
    let mut expected = record;
    expected.invalidate_retry_freshness();
    assert_eq!(loaded, expected, "restore preserves state but invalidates retry freshness");
}

#[tokio::test]
async fn memory_checkpoint_v3_round_trips_legacy_workspace_ceiling() {
    let harness = setup(memory_document()).await;
    let session = SessionId::new("memory-v3-legacy-ceiling");
    create_session(&harness.store, rich_meta(&session, 100)).await;
    let root = AgentId::new(ROOT_AGENT);
    let history = vec![user_message("legacy ceiling input", 1)];
    append_history(&harness.store, &session, &root, &history).await;
    let mut record = agent_recovery(&session, &root, AgentLaunchKind::Root, None, 0, &history);
    record.ceiling.workspace_policy = Some(WorkspaceCeiling {
        ancestor_roots: Arc::from(vec![PathBuf::from("/"), PathBuf::from("/workspace")]),
        base_directory: Some(PathBuf::from("/workspace/session")),
        workspace_root: PathBuf::from("/workspace/project"),
        default_timeout_ms: 30_000,
        max_output_bytes: 65_536,
        allowed_commands: vec!["git".to_string(), "cargo".to_string()],
    });
    store_recovery(&harness.store, &session, &root, &record).await;

    let payload = capture_payload(&harness).await;
    let value: Value = serde_json::from_slice(&payload).expect("v3 checkpoint payload");
    let workspace_policy =
        &value["sessions"][0]["recovery_records"][0]["recovery"]["ceiling"]["workspace_policy"];
    assert_eq!(
        workspace_policy["allowed_commands"],
        json!(["git", "cargo"]),
        "legacy inert allowlists round-trip unchanged"
    );
    assert!(
        workspace_policy.get("shell").is_none(),
        "checkpoint recovery ceilings never persist shell state"
    );

    let restored = setup(memory_document()).await;
    prepare_and_apply(&restored, &payload).await;
    let loaded = load_recovery(&restored.store, &session, &root)
        .await
        .expect("restored recovery record");
    assert_eq!(loaded.ceiling, record.ceiling);
}

#[tokio::test]
async fn memory_checkpoint_v3_rejects_conflicting_recovery_artifact_snapshots() {
    let harness = setup(memory_document()).await;
    let session = SessionId::new("memory-v3-artifacts");
    create_session(&harness.store, rich_meta(&session, 100)).await;
    let root = AgentId::new(ROOT_AGENT);
    let sub = AgentId::new(SUB_AGENT);
    let root_history = vec![user_message("root", 1)];
    let sub_history = vec![user_message("sub", 2)];
    append_history(&harness.store, &session, &root, &root_history).await;
    append_history(&harness.store, &session, &sub, &sub_history).await;
    let mut root_record =
        agent_recovery(&session, &root, AgentLaunchKind::Root, None, 0, &root_history);
    root_record.shared_artifacts = AgentArtifactSnapshot {
        revision: 1,
        entries: vec![ArtifactEntry {
            key: "plan".to_string(),
            author: root.clone(),
            content: "root copy".to_string(),
            created_at_ms: 10,
        }],
    };
    let mut sub_record = agent_recovery(
        &session,
        &sub,
        AgentLaunchKind::Direct,
        Some(root.clone()),
        1,
        &sub_history,
    );
    sub_record.shared_artifacts = AgentArtifactSnapshot {
        revision: 1,
        entries: vec![ArtifactEntry {
            key: "plan".to_string(),
            author: root.clone(),
            content: "conflicting copy".to_string(),
            created_at_ms: 11,
        }],
    };
    store_recovery(&harness.store, &session, &root, &root_record).await;
    store_recovery(&harness.store, &session, &sub, &sub_record).await;
    assert_checkpoint_error(
        must_complete(participant(&harness).capture(&harness.scope)).await,
        "conflicting shared artifact snapshots at one revision",
    );

    sub_record.shared_artifacts = root_record.shared_artifacts.clone();
    store_recovery(&harness.store, &session, &sub, &sub_record).await;
    let payload = capture_payload(&harness).await;
    let mut tampered: Value = serde_json::from_slice(&payload).expect("v3 payload");
    tampered["sessions"][0]["recovery_records"][1]["recovery"]["shared_artifacts"]["entries"][0]
        ["content"] = json!("payload conflict");
    assert_checkpoint_error(
        must_complete(participant(&harness).prepare_restore(
            &harness.scope,
            SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
            &serde_json::to_vec(&tampered).expect("artifact conflict payload"),
        ))
        .await,
        "payload conflicting shared artifact snapshots",
    );
}

#[tokio::test]
async fn jsonl_checkpoint_v3_captures_recovery_and_accepts_verified_progress() {
    let jsonl = setup_jsonl().await;
    let session = SessionId::new("jsonl-v3-progress");
    let meta = rich_meta(&session, 100);
    create_session(&jsonl.harness.store, meta.clone()).await;
    let root = AgentId::new(ROOT_AGENT);
    let history = vec![
        DialogMessage::system("system", 1),
        user_message("user", 2),
        assistant_message("assistant", 3),
        tool_message(4),
    ];
    append_history(&jsonl.harness.store, &session, &root, &history).await;
    let initial = agent_recovery(&session, &root, AgentLaunchKind::Root, None, 0, &history);
    store_recovery(&jsonl.harness.store, &session, &root, &initial).await;
    register_controller(&jsonl.harness, Arc::new(MockController::new(vec![meta])));

    let payload = capture_payload(&jsonl.harness).await;
    let view = payload_view(&payload);
    let snapshot = &view.sessions[0];
    assert_eq!(snapshot.recovery_records.len(), 1);
    assert_eq!(snapshot.recovery_records[0].agent_id, root);
    assert_eq!(snapshot.recovery_records[0].recovery, initial);
    assert_eq!(
        snapshot
            .files
            .iter()
            .map(|file| file.relative_path.as_str())
            .collect::<Vec<_>>(),
        vec![
            "agents/root-agent.jsonl",
            "agents/root-agent.recovery.json",
            "meta.json",
        ]
    );
    for file in &snapshot.files {
        assert_file_fingerprint(jsonl.data_dir(), &session, file);
    }
    let mut missing_recovery_fingerprint: Value =
        serde_json::from_slice(&payload).expect("v3 payload");
    missing_recovery_fingerprint["sessions"][0]["files"]
        .as_array_mut()
        .expect("file array")
        .retain(|file| {
            !file["relative_path"]
                .as_str()
                .is_some_and(|path| path.ends_with(".recovery.json"))
        });
    assert_checkpoint_error(
        must_complete(participant(&jsonl.harness).prepare_restore(
            &jsonl.harness.scope,
            SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
            &serde_json::to_vec(&missing_recovery_fingerprint)
                .expect("missing recovery fingerprint payload"),
        ))
        .await,
        "v3 payload requires the recovery sidecar fingerprint",
    );

    let participant = participant(&jsonl.harness);
    let prepared = must_complete(participant.prepare_restore(
        &jsonl.harness.scope,
        SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
        &payload,
    ))
    .await
    .expect("exact v3 preflight");
    must_complete(participant.apply_restore(&jsonl.harness.scope, prepared))
        .await
        .expect("v3 apply leaves JSONL untouched");

    let history_path = managed_path(
        jsonl.data_dir(),
        &session,
        &format!("agents/{}.jsonl", root.0),
    );
    let recovery_path = managed_path(
        jsonl.data_dir(),
        &session,
        &format!("agents/{}.recovery.json", root.0),
    );

    // Verified progress: appended history plus matching current recovery evidence.
    let progress_message = user_message("verified progress", 50);
    let mut progressed_history = history.clone();
    progressed_history.push(progress_message.clone());
    let mut progressed = initial.clone();
    progressed.history_binding = history_binding(&progressed_history);
    let lease = must_complete(jsonl.harness.store.lease_session(&session))
        .await
        .expect("lease for verified progress");
    lease
        .append_message(&root, progress_message)
        .await
        .expect("append progress message");
    assert!(lease
        .store_agent_recovery(&root, &progressed)
        .await
        .expect("store progressed recovery"));
    must_complete(lease.release()).await.expect("release progress lease");
    let history_after = std::fs::read(&history_path).expect("read progressed history");
    let recovery_after = std::fs::read(&recovery_path).expect("read progressed recovery");
    let prepared = must_complete(participant.prepare_restore(
        &jsonl.harness.scope,
        SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
        &payload,
    ))
    .await
    .expect("verified progress accepted");
    must_complete(participant.apply_restore(&jsonl.harness.scope, prepared))
        .await
        .expect("progress apply does not overwrite");
    assert_eq!(
        std::fs::read(&history_path).expect("reread progressed history"),
        history_after
    );
    assert_eq!(
        std::fs::read(&recovery_path).expect("reread progressed recovery"),
        recovery_after
    );

    // History growth without updated recovery evidence fails closed.
    append_history(
        &jsonl.harness.store,
        &session,
        &root,
        &[user_message("unproved progress", 60)],
    )
    .await;
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &payload,
        "history progress without current recovery evidence",
    )
    .await;

    let full_history = load_history(&jsonl.harness.store, &session, &root).await;
    let mut fixed = progressed.clone();
    fixed.history_binding = history_binding(&full_history);
    store_recovery(&jsonl.harness.store, &session, &root, &fixed).await;
    let prepared = must_complete(participant.prepare_restore(
        &jsonl.harness.scope,
        SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
        &payload,
    ))
    .await
    .expect("recovery evidence covering full current history accepted");
    must_complete(participant.apply_restore(&jsonl.harness.scope, prepared))
        .await
        .expect("apply after evidence update");

    // Rollback of the newer capture fails; disk bytes are never repaired.
    let current_payload = capture_payload(&jsonl.harness).await;
    let full_bytes = std::fs::read(&history_path).expect("read full history");
    std::fs::write(&history_path, &history_after).expect("write rolled-back history");
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &current_payload,
        "history rollback after capture",
    )
    .await;
    assert_eq!(
        std::fs::read(&history_path).expect("reread rolled-back history"),
        history_after,
        "preflight never repairs rolled-back history"
    );
    std::fs::write(&history_path, &full_bytes).expect("restore full history");

    // A recovery record that increases the retry budget is not monotonic progress.
    let mut inflated = fixed.clone();
    inflated.retry.remaining_budget += 1;
    store_recovery(&jsonl.harness.store, &session, &root, &inflated).await;
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &current_payload,
        "recovery retry budget increase is rejected as rollback/conflict",
    )
    .await;
    store_recovery(&jsonl.harness.store, &session, &root, &fixed).await;
}

#[tokio::test]
async fn jsonl_checkpoint_v3_verifies_artifact_progress_and_rejects_stale_snapshot() {
    let jsonl = setup_jsonl().await;
    let session = SessionId::new("jsonl-v3-artifacts");
    let meta = rich_meta(&session, 100);
    create_session(&jsonl.harness.store, meta.clone()).await;
    let root = AgentId::new(ROOT_AGENT);
    let history = vec![user_message("user", 1)];
    append_history(&jsonl.harness.store, &session, &root, &history).await;
    let initial = agent_recovery(&session, &root, AgentLaunchKind::Root, None, 0, &history);
    store_recovery(&jsonl.harness.store, &session, &root, &initial).await;
    register_controller(&jsonl.harness, Arc::new(MockController::new(vec![meta])));
    let payload = capture_payload(&jsonl.harness).await;

    let mut artifact_record = initial.clone();
    artifact_record.shared_artifacts = AgentArtifactSnapshot {
        revision: 1,
        entries: vec![ArtifactEntry {
            key: "plan".to_string(),
            author: root.clone(),
            content: "progress".to_string(),
            created_at_ms: 20,
        }],
    };
    store_recovery(&jsonl.harness.store, &session, &root, &artifact_record).await;
    let prepared = must_complete(participant(&jsonl.harness).prepare_restore(
        &jsonl.harness.scope,
        SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
        &payload,
    ))
    .await
    .expect("monotonic shared artifact progress accepted");
    must_complete(participant(&jsonl.harness).apply_restore(&jsonl.harness.scope, prepared))
        .await
        .expect("artifact progress apply");

    let progressed_payload = capture_payload(&jsonl.harness).await;
    store_recovery(&jsonl.harness.store, &session, &root, &initial).await;
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &progressed_payload,
        "stale shared artifact snapshot is rejected",
    )
    .await;
}

#[tokio::test]
async fn jsonl_checkpoint_v3_requires_evidence_for_additional_agents_and_sidecar_drift() {
    let jsonl = setup_jsonl().await;
    let session = SessionId::new("jsonl-v3-additional");
    let meta = rich_meta(&session, 100);
    create_session(&jsonl.harness.store, meta.clone()).await;
    let root = AgentId::new(ROOT_AGENT);
    let sub = AgentId::new(SUB_AGENT);
    let root_history = vec![user_message("root", 1)];
    append_history(&jsonl.harness.store, &session, &root, &root_history).await;
    let root_record =
        agent_recovery(&session, &root, AgentLaunchKind::Root, None, 0, &root_history);
    store_recovery(&jsonl.harness.store, &session, &root, &root_record).await;
    register_controller(&jsonl.harness, Arc::new(MockController::new(vec![meta])));
    let payload = capture_payload(&jsonl.harness).await;

    let sub_history = vec![user_message("child task", 30)];
    append_history(&jsonl.harness.store, &session, &sub, &sub_history).await;
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &payload,
        "additional agent history without recovery evidence",
    )
    .await;

    let sub_record = agent_recovery(
        &session,
        &sub,
        AgentLaunchKind::Direct,
        Some(root.clone()),
        1,
        &sub_history,
    );
    store_recovery(&jsonl.harness.store, &session, &sub, &sub_record).await;
    let prepared = must_complete(participant(&jsonl.harness).prepare_restore(
        &jsonl.harness.scope,
        SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
        &payload,
    ))
    .await
    .expect("additional agent with recovery evidence accepted");
    must_complete(participant(&jsonl.harness).apply_restore(&jsonl.harness.scope, prepared))
        .await
        .expect("additional agent apply");

    let root_recovery_path = managed_path(
        jsonl.data_dir(),
        &session,
        &format!("agents/{}.recovery.json", root.0),
    );
    let original = std::fs::read(&root_recovery_path).expect("read root recovery sidecar");
    let reformatted = serde_json::to_vec_pretty(&root_record).expect("reformat recovery record");
    assert_ne!(original, reformatted, "formatting changes sidecar bytes");
    std::fs::write(&root_recovery_path, &reformatted).expect("write reformatted sidecar");
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &payload,
        "recovery sidecar byte drift without record progress",
    )
    .await;
    assert_eq!(
        std::fs::read(&root_recovery_path).expect("reread drifted recovery sidecar"),
        reformatted,
        "preflight never repairs recovery sidecar drift"
    );
    std::fs::write(&root_recovery_path, &original).expect("restore recovery sidecar bytes");
}

#[tokio::test]
async fn jsonl_checkpoint_v3_requires_independent_evidence_for_journal_suffix() {
    let jsonl = setup_jsonl().await;
    let session = SessionId::new("jsonl-v3-journal-evidence");
    let meta = rich_meta(&session, 100);
    create_session(&jsonl.harness.store, meta.clone()).await;
    let root = AgentId::new(ROOT_AGENT);
    let sub = AgentId::new(SUB_AGENT);
    let root_history = vec![user_message("root", 1)];
    let sub_history = vec![user_message("sub", 2)];
    append_history(&jsonl.harness.store, &session, &root, &root_history).await;
    append_history(&jsonl.harness.store, &session, &sub, &sub_history).await;
    let root_record =
        agent_recovery(&session, &root, AgentLaunchKind::Root, None, 0, &root_history);
    let sub_record = agent_recovery(
        &session,
        &sub,
        AgentLaunchKind::Direct,
        Some(root.clone()),
        1,
        &sub_history,
    );
    store_recovery(&jsonl.harness.store, &session, &root, &root_record).await;
    store_recovery(&jsonl.harness.store, &session, &sub, &sub_record).await;
    register_controller(&jsonl.harness, Arc::new(MockController::new(vec![meta])));
    let payload = capture_payload(&jsonl.harness).await;

    let mut root_progress_history = root_history.clone();
    root_progress_history.push(user_message("root progress", 10));
    append_history(
        &jsonl.harness.store,
        &session,
        &root,
        &[user_message("root progress", 10)],
    )
    .await;
    let mut root_progressed = root_record.clone();
    root_progressed.history_binding = history_binding(&root_progress_history);
    store_recovery(&jsonl.harness.store, &session, &root, &root_progressed).await;
    append_turn_metrics(
        &jsonl.harness.store,
        &session,
        &[metrics_record("sub-journal-record", None, &sub, 110)],
    )
    .await;

    // Unrelated root progress cannot cover a journal suffix owned by an unchanged child.
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &payload,
        "journal suffix owned by unchanged child lacks independent evidence",
    )
    .await;

    // The child's own progress gives its journal entry independent current evidence.
    let mut sub_progress_history = sub_history.clone();
    sub_progress_history.push(user_message("sub progress", 20));
    append_history(
        &jsonl.harness.store,
        &session,
        &sub,
        &[user_message("sub progress", 20)],
    )
    .await;
    let mut sub_progressed = sub_record.clone();
    sub_progressed.history_binding = history_binding(&sub_progress_history);
    store_recovery(&jsonl.harness.store, &session, &sub, &sub_progressed).await;
    let prepared = must_complete(participant(&jsonl.harness).prepare_restore(
        &jsonl.harness.scope,
        SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
        &payload,
    ))
    .await
    .expect("journal entry with independent progress evidence accepted");
    must_complete(participant(&jsonl.harness).apply_restore(&jsonl.harness.scope, prepared))
        .await
        .expect("apply journal evidence progress");
}

#[tokio::test]
async fn jsonl_checkpoint_v3_requires_independent_evidence_for_registry_suffix() {
    let jsonl = setup_jsonl().await;
    let session = SessionId::new("jsonl-v3-registry-evidence");
    let meta = rich_meta(&session, 100);
    create_session(&jsonl.harness.store, meta.clone()).await;
    let root = AgentId::new(ROOT_AGENT);
    let child = AgentId::new(SUB_AGENT);
    let root_history = vec![user_message("root", 1)];
    let child_history = vec![user_message("child", 2)];
    append_history(&jsonl.harness.store, &session, &root, &root_history).await;
    append_history(&jsonl.harness.store, &session, &child, &child_history).await;
    let root_record =
        agent_recovery(&session, &root, AgentLaunchKind::Root, None, 0, &root_history);
    let child_record = agent_recovery(
        &session,
        &child,
        AgentLaunchKind::Direct,
        Some(root.clone()),
        1,
        &child_history,
    );
    store_recovery(&jsonl.harness.store, &session, &root, &root_record).await;
    store_recovery(&jsonl.harness.store, &session, &child, &child_record).await;
    register_controller(&jsonl.harness, Arc::new(MockController::new(vec![meta])));
    let payload = capture_payload(&jsonl.harness).await;

    let mut root_progress_history = root_history.clone();
    root_progress_history.push(user_message("root progress", 10));
    append_history(
        &jsonl.harness.store,
        &session,
        &root,
        &[user_message("root progress", 10)],
    )
    .await;
    let mut root_progressed = root_record.clone();
    root_progressed.history_binding = history_binding(&root_progress_history);
    store_recovery(&jsonl.harness.store, &session, &root, &root_progressed).await;
    let conversation = ChildConversation {
        child_agent_id: child.clone(),
        parent_agent_id: root.clone(),
        role: None,
        context_mode: ContextMode::Isolated,
        title: Some("Child".to_string()),
        created_at: Some(5),
        resumed_at: None,
    };
    register_child_conversation(&jsonl.harness.store, &session, &conversation).await;

    // Unrelated root progress cannot cover a child registration whose own record did not move.
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &payload,
        "child registration without independent recovery evidence",
    )
    .await;

    let mut child_progress_history = child_history.clone();
    child_progress_history.push(user_message("child progress", 20));
    append_history(
        &jsonl.harness.store,
        &session,
        &child,
        &[user_message("child progress", 20)],
    )
    .await;
    let mut child_progressed = child_record.clone();
    child_progressed.history_binding = history_binding(&child_progress_history);
    store_recovery(&jsonl.harness.store, &session, &child, &child_progressed).await;
    let prepared = must_complete(participant(&jsonl.harness).prepare_restore(
        &jsonl.harness.scope,
        SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
        &payload,
    ))
    .await
    .expect("child registration with independent progress evidence accepted");
    must_complete(participant(&jsonl.harness).apply_restore(&jsonl.harness.scope, prepared))
        .await
        .expect("apply registry evidence progress");
}

#[tokio::test]
async fn jsonl_checkpoint_v3_rejects_unresolved_and_unsettled_tool_histories() {
    let jsonl = setup_jsonl().await;
    let session = SessionId::new("jsonl-v3-tool-suffix");
    let meta = rich_meta(&session, 100);
    create_session(&jsonl.harness.store, meta.clone()).await;
    let root = AgentId::new(ROOT_AGENT);
    let history = vec![
        DialogMessage::system("system", 1),
        user_message("user", 2),
    ];
    append_history(&jsonl.harness.store, &session, &root, &history).await;
    let initial = agent_recovery(&session, &root, AgentLaunchKind::Root, None, 0, &history);
    store_recovery(&jsonl.harness.store, &session, &root, &initial).await;
    register_controller(&jsonl.harness, Arc::new(MockController::new(vec![meta])));
    let payload = capture_payload(&jsonl.harness).await;

    // An assistant tool-call batch without paired results is an unresolved suffix.
    let call = assistant_message("calling tool", 3);
    append_history(&jsonl.harness.store, &session, &root, &[call.clone()]).await;
    let mut unpaired_history = history.clone();
    unpaired_history.push(call);
    let mut unpaired = initial.clone();
    unpaired.history_binding = history_binding(&unpaired_history);
    store_recovery(&jsonl.harness.store, &session, &root, &unpaired).await;
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &payload,
        "unpaired trailing tool call must fail progress verification",
    )
    .await;

    // Paired results with an in-flight tool-dispatching phase are still unsettled.
    let result = tool_message(4);
    append_history(&jsonl.harness.store, &session, &root, &[result.clone()]).await;
    let mut paired_history = unpaired_history.clone();
    paired_history.push(result);
    let anchor = TurnDisplayAnchor {
        session_id: session.clone(),
        agent_id: root.clone(),
        turn_id: TurnId::new("turn-tool-dispatch"),
        record_id: "record-tool-dispatch".to_string(),
        root_record_id: "record-tool-dispatch".to_string(),
        parent_record_id: None,
        parent_agent_id: None,
        kind: TurnDisplayAnchorKind::ExecutionInput,
        root_reply_ordinal: None,
        interval_index: None,
    };
    let mut dispatching = unpaired.clone();
    dispatching.history_binding = history_binding(&paired_history);
    dispatching.latest_request_anchor = Some(anchor.clone());
    dispatching.phase = AgentRecoveryPhase::ToolDispatching;
    store_recovery(&jsonl.harness.store, &session, &root, &dispatching).await;
    assert_prepare_checkpoint_error(
        &jsonl.harness,
        &payload,
        "tool-dispatching sidecar must not validate paired history progress",
    )
    .await;

    // A settled committed boundary with paired history is accepted.
    let mut committed = unpaired;
    committed.history_binding = history_binding(&paired_history);
    committed.latest_request_anchor = Some(anchor);
    committed.phase = AgentRecoveryPhase::Committed;
    store_recovery(&jsonl.harness.store, &session, &root, &committed).await;
    let prepared = must_complete(participant(&jsonl.harness).prepare_restore(
        &jsonl.harness.scope,
        SESSION_STORE_CHECKPOINT_SCHEMA_VERSION,
        &payload,
    ))
    .await
    .expect("settled paired tool history with committed evidence accepted");
    must_complete(participant(&jsonl.harness).apply_restore(&jsonl.harness.scope, prepared))
        .await
        .expect("apply settled tool history progress");
}
