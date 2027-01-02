//! `TOOL-ACC-22` (`TOOL-API-03` step 7, `PROTO-API-03`): post-success `tool.file_visited` signal.

mod common;

use async_trait::async_trait;
use common::{
    call, config_document, execute, init, policy, register_tool, section, section_with, EchoTool,
};
use rcode_core::{
    BoxFuture, CoreError, CoreResult, DeliveryMode, EventTopic, HookOutcome, Scope, ScopeFilter,
    ScopeId, StateKey,
};
use rcode_protocol::{
    hooks, keys, topics, AgentContextState, AgentId, BgTaskAck, BgTaskAdmission, BgTaskDelay, BgTaskId,
    BgTaskInvocation, BgTaskOwner, BgTaskSnapshot, BgTaskStatus, BgTaskStopOutcome, BgTaskSummary,
    BgTaskWaitOutcome, BgTaskWaitRequest, BgTaskWork, FileAction, ImageInput, LiveSessionStatus,
    OperationContext, OperationResult, SessionCloseOutcome, SessionController, SessionCreateResult,
    SessionDeleteOutcome, SessionId, SessionMeta, SessionModelPatch, StoreModelPatchOutcome,
    ToolCallResult, ToolExecuteHookPayload, ToolFileVisitedEvent, ToolResultHookPayload,
    TurnAdmissionObserver, TurnCancelOutcome, TurnId, TurnSubmitResult, VirtualFileCommit,
    VirtualFileCommitResult, VirtualFileProvider, VirtualFileRegistry, VirtualFileRequest,
    VirtualFileSnapshot, VirtualFileVersion, BGTASK_RECORD_VERSION,
};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::Semaphore;

fn drain(
    receiver: &mut rcode_core::EventReceiver<ToolFileVisitedEvent>,
) -> Vec<rcode_core::EventEnvelope<ToolFileVisitedEvent>> {
    receiver
        .drain_observer_snapshot()
        .expect("observer snapshot")
}

fn session_meta(id: &str) -> SessionMeta {
    SessionMeta {
        session_id: SessionId::new(id),
        title: None,
        directory: None,
        created_at_ms: 1,
        tags: Vec::new(),
        metadata: Default::default(),
        extra: serde_json::Map::new(),
    }
}

fn session_caller(root: &Scope) -> (Scope, Scope) {
    let session_scope = root.fork();
    session_scope.set_local(&keys::SESSION_META, session_meta("session-1"));
    let caller = common::caller(&session_scope);
    (session_scope, caller)
}

fn unsupported() -> CoreError {
    CoreError::External {
        extension: "w06-test".to_string(),
        message: "unsupported".to_string(),
    }
}

/// Authoritative live-status fixture mapping each live SessionId to its exact Session ScopeId.
struct LiveFixtureController {
    live: Vec<(SessionMeta, ScopeId)>,
    status_reads: AtomicUsize,
}

#[async_trait]
impl SessionController for LiveFixtureController {
    async fn create_session(
        &self,
        _operation: OperationContext,
        _title: Option<String>,
        _tags: Vec<String>,
        _metadata: BTreeMap<String, String>,
        _directory: Option<PathBuf>,
        _role: Option<String>,
    ) -> CoreResult<OperationResult<SessionCreateResult>> {
        Err(unsupported())
    }

    async fn list_active_sessions(&self) -> CoreResult<Vec<SessionMeta>> {
        Ok(self.live.iter().map(|(meta, _)| meta.clone()).collect())
    }

    async fn read_live_session_status(
        &self,
        session_id: &SessionId,
        _include_background_busy: bool,
    ) -> CoreResult<Option<LiveSessionStatus>> {
        self.status_reads.fetch_add(1, Ordering::SeqCst);
        Ok(self
            .live
            .iter()
            .find(|(meta, _)| &meta.session_id == session_id)
            .map(|(meta, scope_id)| LiveSessionStatus {
                scope_id: *scope_id,
                title: None,
                role: None,
                created_at_ms: meta.created_at_ms,
                busy: false,
                turn_active: false,
                primary_model: None,
                background_busy_count: None,
            }))
    }

    async fn attach_session(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        Err(unsupported())
    }

    async fn close_session(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _reason: String,
    ) -> CoreResult<OperationResult<SessionCloseOutcome>> {
        Err(unsupported())
    }

    async fn delete_session_confirmed(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
    ) -> CoreResult<OperationResult<SessionDeleteOutcome>> {
        Err(unsupported())
    }

    async fn update_session_metadata(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _metadata: BTreeMap<String, Option<String>>,
    ) -> CoreResult<OperationResult<SessionMeta>> {
        Err(unsupported())
    }

    async fn patch_session_model(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _patch: SessionModelPatch,
    ) -> CoreResult<OperationResult<StoreModelPatchOutcome>> {
        Err(unsupported())
    }

    async fn cancel_turn(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _turn_id: Option<&TurnId>,
    ) -> CoreResult<OperationResult<TurnCancelOutcome>> {
        Err(unsupported())
    }

    async fn submit_turn_and_wait(
        &self,
        _operation: OperationContext,
        _session_id: &SessionId,
        _turn_id: TurnId,
        _input: String,
        _images: Vec<ImageInput>,
        _source_frontend: String,
        _admission: Option<Arc<dyn TurnAdmissionObserver>>,
    ) -> CoreResult<OperationResult<TurnSubmitResult>> {
        Err(unsupported())
    }
}

fn register_live_session(on: &Scope, session_scope: &Scope) -> Arc<LiveFixtureController> {
    let controller = Arc::new(LiveFixtureController {
        live: vec![(session_meta("session-1"), session_scope.id())],
        status_reads: AtomicUsize::new(0),
    });
    on.register_service::<dyn SessionController>(controller.clone())
        .unwrap();
    controller
}

fn tool_policy(workspace: &Path) -> rcode_protocol::WorkspacePolicy {
    policy(
        vec![workspace.to_path_buf()],
        workspace.to_path_buf(),
        5_000,
        16_384,
    )
}

struct StaticTextProvider;

#[async_trait]
impl VirtualFileProvider for StaticTextProvider {
    async fn read(
        &self,
        _scope: &Scope,
        request: &VirtualFileRequest,
    ) -> CoreResult<Option<VirtualFileSnapshot>> {
        Ok(Some(VirtualFileSnapshot {
            text: format!("virtual:{}", request.path),
            version: VirtualFileVersion("1".to_string()),
            feedback: None,
        }))
    }

    async fn default_action(&self, _request: &VirtualFileRequest) -> FileAction {
        FileAction::Allow
    }

    async fn commit(
        &self,
        _scope: &Scope,
        _request: &VirtualFileRequest,
        _commit: VirtualFileCommit,
    ) -> CoreResult<VirtualFileCommitResult> {
        Err(CoreError::External {
            extension: "w06-test".to_string(),
            message: "virtual commit unsupported".to_string(),
        })
    }
}

const REWRITE_READ_PATH: StateKey<String> = StateKey::new("test.w06.rewrite_read_path");

fn rewrite_read_path<'a>(
    scope: &'a Scope,
    payload: &'a mut ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload.call.name == "read" {
            if let Some(target) = scope.get_inherited(&REWRITE_READ_PATH).ok().flatten() {
                payload
                    .call
                    .arguments
                    .insert("path".to_string(), Value::String(target));
            }
        }
        Ok(HookOutcome::Continue)
    })
}

#[cfg(unix)]
#[tokio::test]
async fn w06_read_before_hook_rewrite_emits_checked_canonical_target_on_session_lineage() {
    use std::os::unix::fs::symlink;

    let temp = TempDir::new().unwrap();
    let workspace_dir = temp.path().join("workspace");
    std::fs::create_dir(&workspace_dir).unwrap();
    let workspace = workspace_dir.canonicalize().unwrap();
    let outside = temp.path().join("outside");
    std::fs::create_dir(&outside).unwrap();
    let file_a = outside.join("a.txt");
    std::fs::write(&file_a, "from A\n").unwrap();
    let real_b = workspace.join("real-b.txt");
    std::fs::write(&real_b, "from B\n").unwrap();
    let link_b = workspace.join("link-b.txt");
    symlink(&real_b, &link_b).unwrap();
    let canonical_b = real_b.canonicalize().unwrap();

    let root = Scope::new_root(config_document(section(&workspace)));
    root.set_local(&REWRITE_READ_PATH, link_b.to_string_lossy().into_owned());
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, rewrite_read_path)
        .unwrap();
    let _extension = init(&root).await;

    let (session_scope, caller) = session_caller(&root);
    register_live_session(&session_scope, &session_scope);
    let mut visited = root
        .event_bus()
        .subscribe_observer(&topics::TOOL_FILE_VISITED, ScopeFilter::All)
        .unwrap();
    let mut completed = root
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .unwrap();

    let results = execute(
        &caller,
        vec![call("visit-a", "read", json!({ "path": file_a.to_string_lossy() }))],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);

    let events = drain(&mut visited);
    assert_eq!(events.len(), 1, "expected exactly one visit event");
    let envelope = &events[0];
    assert_eq!(envelope.scope_id, caller.id());
    assert_ne!(envelope.scope_id, root.id());
    assert_eq!(envelope.scope_lineage.last(), Some(&envelope.scope_id));
    assert!(envelope.scope_lineage.contains(&session_scope.id()));
    assert!(envelope.scope_lineage.contains(&caller.id()));
    let payload = &envelope.payload;
    assert_eq!(payload.session_id, SessionId::new("session-1"));
    assert_eq!(payload.agent_id, AgentId::new("agent-1"));
    assert_eq!(payload.turn_id, TurnId::new("turn-1"));
    assert_eq!(payload.call_id, "visit-a");
    assert_eq!(payload.path, canonical_b);
    assert_ne!(payload.path, file_a.canonicalize().unwrap());
    assert_ne!(payload.path, link_b);
    let json = serde_json::to_value(payload).unwrap();
    assert!(json.get("tool_name").is_none());

    let completions = completed.drain_observer_snapshot().unwrap();
    assert_eq!(completions.len(), 1);
    assert!(envelope.id < completions[0].id, "visit must publish before tool.call.completed");
}

#[tokio::test]
async fn w06_write_and_edit_emit_one_canonical_local_target_each() {
    let temp = TempDir::new().unwrap();
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let workspace = workspace.canonicalize().unwrap();
    std::fs::write(workspace.join("a.txt"), "old\n").unwrap();

    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({ "edit_mode": "replace" }),
    )));
    let _extension = init(&root).await;
    let (session_scope, caller) = session_caller(&root);
    register_live_session(&session_scope, &session_scope);
    caller.set_local(&keys::WORKSPACE_POLICY, tool_policy(&workspace));
    let mut visited = root
        .event_bus()
        .subscribe_observer(&topics::TOOL_FILE_VISITED, ScopeFilter::All)
        .unwrap();

    let write_results = execute(
        &caller,
        vec![call("visit-w", "write", json!({ "path": "./b.txt", "content": "created\n" }))],
    )
    .await;
    assert!(!write_results[0].is_error, "{}", write_results[0].output);
    let write_events = drain(&mut visited);
    assert_eq!(write_events.len(), 1);
    assert_eq!(
        write_events[0].payload.path,
        workspace.join("b.txt").canonicalize().unwrap()
    );
    assert!(write_events[0].payload.path.is_absolute());
    assert_eq!(write_events[0].payload.call_id, "visit-w");

    let edit_results = execute(
        &caller,
        vec![call(
            "visit-e",
            "edit",
            json!({ "path": "a.txt", "old_string": "old", "new_string": "new" }),
        )],
    )
    .await;
    assert!(!edit_results[0].is_error, "{}", edit_results[0].output);
    let edit_events = drain(&mut visited);
    assert_eq!(edit_events.len(), 1);
    assert_eq!(
        edit_events[0].payload.path,
        workspace.join("a.txt").canonicalize().unwrap()
    );
    assert_eq!(edit_events[0].payload.call_id, "visit-e");
}

fn fail_read_after<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload.result.call_id == "fail-after" {
            payload.result.is_error = true;
        }
        Ok(HookOutcome::Continue)
    })
}

fn short_circuit_read<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload.call.id == "short-circuit" {
            payload.short_circuit_result = Some(ToolCallResult {
                call_id: payload.call.id.clone(),
                name: payload.call.name.clone(),
                output: "hook-approved without execution".to_string(),
                is_error: false,
                truncated: false,
                images: Vec::new(),
            });
            return Ok(HookOutcome::ShortCircuit);
        }
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn w06_failures_short_circuits_vfs_and_custom_tools_emit_zero() {
    let temp = TempDir::new().unwrap();
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let workspace = workspace.canonicalize().unwrap();
    std::fs::write(workspace.join("ok.txt"), "fine\n").unwrap();
    std::fs::write(temp.path().join("outside.txt"), "outside secret\n").unwrap();

    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({
            "virtual_files": [{"path": "mem://note", "action": "allow"}]
        }),
    )));
    register_tool(&root, Arc::new(EchoTool::new("echo"))).unwrap();
    root.hooks().register(&hooks::TOOL_AFTER_EXECUTE, 0, fail_read_after).unwrap();
    root.hooks().register(&hooks::TOOL_BEFORE_EXECUTE, 0, short_circuit_read).unwrap();
    let _extension = init(&root).await;
    let registry = root.get_or_init_service::<VirtualFileRegistry, _>(|| {
        Arc::new(rcode_protocol::VirtualFileRegistry::new())
    });
    registry.register("mem", Arc::new(StaticTextProvider)).unwrap();

    let (session_scope, caller) = session_caller(&root);
    register_live_session(&session_scope, &session_scope);
    caller.set_local(&keys::WORKSPACE_POLICY, tool_policy(&workspace));
    let mut visited = root
        .event_bus()
        .subscribe_observer(&topics::TOOL_FILE_VISITED, ScopeFilter::All)
        .unwrap();

    let cases = vec![
        call("missing", "read", json!({ "path": "missing.txt" })),
        call("escape", "read", json!({ "path": temp.path().join("outside.txt").to_string_lossy() })),
        call("virtual", "read", json!({ "path": "mem://note" })),
        call("custom", "echo", json!({ "tag": "hello" })),
        call("fail-after", "read", json!({ "path": "ok.txt" })),
        call("short-circuit", "read", json!({ "path": "ok.txt" })),
        call("bad-schema", "read", json!({ "path": 12345 })),
    ];
    for request in cases {
        let label = request.id.clone();
        let results = execute(&caller, vec![request]).await;
        if matches!(label.as_str(), "virtual" | "custom" | "short-circuit") {
            assert!(!results[0].is_error, "{label} should succeed: {}", results[0].output);
        }
        assert!(drain(&mut visited).is_empty(), "{label} must emit zero visits");
    }
}

#[tokio::test]
async fn w06_root_only_invocation_emits_nothing_even_with_live_controller() {
    let temp = TempDir::new().unwrap();
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let workspace = workspace.canonicalize().unwrap();
    std::fs::write(workspace.join("ok.txt"), "fine\n").unwrap();

    let (root, _extension) = common::initialized(section(&workspace)).await;
    let live_session = root.fork();
    register_live_session(&root, &live_session);

    let seed = common::caller(&root);
    root.set_local(
        &keys::AGENT_CONTEXT,
        seed.get_local::<AgentContextState>(&keys::AGENT_CONTEXT).unwrap().unwrap(),
    );
    root.set_local(
        &keys::TURN_STATE,
        seed.get_local::<rcode_protocol::TurnState>(&keys::TURN_STATE).unwrap().unwrap(),
    );
    root.set_local(&keys::WORKSPACE_POLICY, tool_policy(&workspace));
    root.set_local(&keys::SESSION_META, session_meta("session-1"));
    let mut visited = root
        .event_bus()
        .subscribe_observer(&topics::TOOL_FILE_VISITED, ScopeFilter::All)
        .unwrap();

    let results = execute(&root, vec![call("root-only", "read", json!({ "path": "ok.txt" }))]).await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(drain(&mut visited).is_empty(), "root-only scope must never emit");
}

#[tokio::test]
async fn w06_missing_controller_and_unrelated_matching_metadata_emit_zero() {
    let temp = TempDir::new().unwrap();
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let workspace = workspace.canonicalize().unwrap();
    std::fs::write(workspace.join("ok.txt"), "fine\n").unwrap();

    let (root, _extension) = common::initialized(section(&workspace)).await;
    let mut visited = root
        .event_bus()
        .subscribe_observer(&topics::TOOL_FILE_VISITED, ScopeFilter::All)
        .unwrap();

    // Matching SESSION_META in lineage, but no authoritative live SessionController service.
    let session_like = root.fork();
    session_like.set_local(&keys::SESSION_META, session_meta("session-1"));
    let no_controller_caller = common::caller(&session_like);
    no_controller_caller.set_local(&keys::WORKSPACE_POLICY, tool_policy(&workspace));
    let results = execute(
        &no_controller_caller,
        vec![call("no-controller", "read", json!({ "path": "ok.txt" }))],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(drain(&mut visited).is_empty(), "missing controller must skip despite metadata");

    // Authoritative controller reports the live Session Scope as a DIFFERENT branch's id, while
    // this unrelated descendant carries matching SESSION_META locally.
    let live_session = root.fork();
    let unrelated = root.fork();
    unrelated.set_local(&keys::SESSION_META, session_meta("session-1"));
    let foreign_caller = common::caller(&unrelated);
    foreign_caller.set_local(&keys::SESSION_META, session_meta("session-1"));
    foreign_caller.set_local(&keys::WORKSPACE_POLICY, tool_policy(&workspace));
    let controller = LiveFixtureController {
        live: vec![(session_meta("session-1"), live_session.id())],
        status_reads: AtomicUsize::new(0),
    };
    let controller = Arc::new(controller);
    unrelated
        .register_service::<dyn SessionController>(controller.clone())
        .unwrap();

    let results = execute(
        &foreign_caller,
        vec![call("foreign-lineage", "read", json!({ "path": "ok.txt" }))],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(controller.status_reads.load(Ordering::SeqCst) >= 1);
    assert!(
        drain(&mut visited).is_empty(),
        "unrelated scope with matching metadata but foreign Session lineage must emit zero"
    );
}

#[tokio::test]
async fn w06_publish_failure_is_best_effort_and_keeps_completed_event_and_result() {
    let temp = TempDir::new().unwrap();
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let workspace = workspace.canonicalize().unwrap();
    std::fs::write(workspace.join("ok.txt"), "fine\n").unwrap();

    let (root, _extension) = common::initialized(section(&workspace)).await;
    let (session_scope, caller) = session_caller(&root);
    register_live_session(&session_scope, &session_scope);
    caller.set_local(&keys::WORKSPACE_POLICY, tool_policy(&workspace));

    // Poison the topic name with a conflicting payload type so typed publication fails.
    let conflicting: EventTopic<String> =
        EventTopic::new("tool.file_visited", DeliveryMode::Broadcast);
    root.event_bus()
        .publish(&conflicting, &root, "test", None, "occupied".to_string())
        .await
        .expect("conflicting registration publish");

    let mut completed = root
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .unwrap();
    let results = execute(&caller, vec![call("visit-poison", "read", json!({ "path": "ok.txt" }))]).await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(results[0].output.contains("fine"));
    assert_eq!(completed.drain_observer_snapshot().unwrap().len(), 1);
}

const AFTER_GATE: StateKey<Arc<Semaphore>> = StateKey::new("test.w06.after_gate");

fn gated_after<'a>(
    scope: &'a Scope,
    _payload: &'a mut ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if let Some(gate) = scope.get_inherited(&AFTER_GATE).ok().flatten() {
            if let Ok(permit) = gate.acquire().await {
                permit.forget();
            }
        }
        Ok(HookOutcome::Continue)
    })
}

struct BackgroundOwner {
    session_scope: Scope,
    job: Mutex<Option<tokio::task::JoinHandle<ToolCallResult>>>,
}

#[async_trait]
impl BgTaskOwner for BackgroundOwner {
    fn delay(&self, duration: Duration) -> BgTaskDelay {
        Box::pin(tokio::time::sleep(duration))
    }

    fn admit(&self, caller: &Scope, invocation: &BgTaskInvocation) -> CoreResult<BgTaskAdmission> {
        let id = BgTaskId::new(
            invocation
                .options
                .id
                .clone()
                .unwrap_or_else(|| "w06-visit-task".to_string()),
        );
        id.validate()?;
        let scope = caller.fork_supervised(&self.session_scope)?;
        Ok(BgTaskAdmission::new(id, invocation.origin()?, scope))
    }

    fn abandon_pending(&self, _admission: &BgTaskAdmission) {}

    fn transfer(
        &self,
        admission: BgTaskAdmission,
        invocation: BgTaskInvocation,
        work: BgTaskWork,
    ) -> CoreResult<BgTaskAck> {
        let ack = BgTaskAck {
            version: BGTASK_RECORD_VERSION,
            task_id: admission.task_id.clone(),
            description: invocation.options.description.clone(),
            policy: invocation.options.policy,
            origin: invocation.origin()?,
        };
        ack.validate()?;
        let delivery_scope = admission.scope.clone();
        let (future, delivery) = work.into_parts(delivery_scope.clone());
        *self.job.lock().unwrap() = Some(tokio::spawn(async move {
            let result = future.await;
            match delivery {
                Some(delivery) => delivery(delivery_scope, result, Some(4_096)).await,
                None => result,
            }
        }));
        Ok(ack)
    }

    async fn state(&self, _: &Scope, _: &BgTaskId) -> CoreResult<Option<BgTaskStatus>> { Ok(None) }
    async fn list(&self, _: &Scope) -> CoreResult<Vec<BgTaskSummary>> { Ok(Vec::new()) }
    async fn get(&self, _: &Scope, _: &BgTaskId) -> CoreResult<Option<BgTaskSnapshot>> { Ok(None) }
    async fn stop(&self, _: &Scope, _: &BgTaskId) -> CoreResult<Option<BgTaskStopOutcome>> { Ok(None) }
    async fn wait(&self, _: &Scope, _: BgTaskWaitRequest) -> CoreResult<BgTaskWaitOutcome> {
        Ok(BgTaskWaitOutcome { matched: false, timed_out: false, tasks: Vec::new() })
    }
}

#[tokio::test]
async fn w06_background_ack_emits_zero_and_final_delivery_emits_once() {
    let temp = TempDir::new().unwrap();
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).unwrap();
    let workspace = workspace.canonicalize().unwrap();
    std::fs::write(workspace.join("ok.txt"), "bg content\n").unwrap();

    let root = Scope::new_root(config_document(section(&workspace)));
    root.hooks().register(&hooks::TOOL_AFTER_EXECUTE, 0, gated_after).unwrap();
    let _extension = init(&root).await;

    let (session_scope, caller) = session_caller(&root);
    register_live_session(&session_scope, &session_scope);
    caller.set_local(&keys::WORKSPACE_POLICY, tool_policy(&workspace));
    let gate = Arc::new(Semaphore::new(0));
    caller.set_local(&AFTER_GATE, Arc::clone(&gate));

    let owner = Arc::new(BackgroundOwner {
        session_scope: session_scope.clone(),
        job: Mutex::new(None),
    });
    let owner_service: Arc<dyn BgTaskOwner> = owner.clone();
    caller.register_service::<dyn BgTaskOwner>(owner_service).unwrap();

    let mut visited = root
        .event_bus()
        .subscribe_observer(&topics::TOOL_FILE_VISITED, ScopeFilter::All)
        .unwrap();

    let results = execute(
        &caller,
        vec![call(
            "bg-visit-call",
            "read",
            json!({
                "path": "ok.txt",
                "description": "background visit",
                "bgtask": { "id": "w06-visit-task", "mode": "background", "policy": "never" }
            }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(drain(&mut visited).is_empty(), "background acknowledgement must not emit visits");

    gate.add_permits(1);
    let handle = owner
        .job
        .lock()
        .unwrap()
        .take()
        .expect("background job spawned");
    handle.await.expect("background task joins");

    let events = drain(&mut visited);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].payload.path, workspace.join("ok.txt").canonicalize().unwrap());
    assert_eq!(events[0].payload.call_id, "bg-visit-call");
    assert!(events[0].scope_lineage.contains(&session_scope.id()));
}
