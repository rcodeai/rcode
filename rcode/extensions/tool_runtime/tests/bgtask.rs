//! `TOOL-API-02` / `TOOL-API-03` / `PROTO-API-04`: framework argument extraction and managed
//! background invocation behavior inside the tool executor.
//!
//! CTR-INV-07: deterministic gates and private scopes; no arbitrary sleeps or global state.

mod common;

use async_trait::async_trait;
use common::{
    call, caller, caller_with_allowed, config_document, execute, init, post_init, register_tool,
    section, section_with, EchoTool, LongOutputTool, PinnedRun, SpawnerMock,
};
use futures_util::FutureExt;
use rcode_core::{
    BoxFuture, CoreError, CoreResult, HookOutcome, Scope, ScopeFilter, StateKey,
};
use rcode_protocol::{
    hooks, keys, topics, ApprovalBroker, ApprovalDecision, ApprovalOperation, ApprovalOwner,
    ApprovalRequest, ApprovalWaitTracker, BgTaskAck, BgTaskAdmission, BgTaskDelay, BgTaskId,
    BgTaskInvocation, BgTaskOwner, BgTaskSnapshot, BgTaskStatus, BgTaskStopOutcome, BgTaskSummary,
    BgTaskWaitOutcome, BgTaskWaitRequest, BgTaskWork, ParamType, ParameterSpec, SessionId,
    SubagentSpawner, Tool, ToolApprovalBatchMonitor, ToolCallRequest, ToolCallResult,
    ToolDefinition, ToolExecutor, ToolOverlay, ToolPresentation, ToolPresentationHints,
    ToolPresentationHandle, ToolPresentationOwner, ToolPresentationStatus, ToolRegistration,
    ToolRegistry, ToolResultDisplay, BACKGROUND_TASK_ARGUMENT, BGTASK_RECORD_VERSION,
    DYNAMIC_TOOL_BRIDGE_NAME,
};
use serde_json::{json, Map, Value};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::Notify;

const RECORDED_BEFORE: StateKey<Arc<Mutex<Vec<Map<String, Value>>>>> =
    StateKey::new("test.bgtask.recorded_before");
const BEFORE_COUNT: StateKey<Arc<AtomicUsize>> = StateKey::new("test.bgtask.before_count");
const INJECTED_BGTASK: StateKey<Arc<Mutex<Value>>> =
    StateKey::new("test.bgtask.injected");
const AFTER_COUNT: StateKey<Arc<AtomicUsize>> = StateKey::new("test.bgtask.after_count");

fn record_before<'a>(
    scope: &'a Scope,
    payload: &'a mut rcode_protocol::ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    let arguments = payload.call.arguments.clone();
    Box::pin(async move {
        if let Some(recorded) = scope.get_inherited(&RECORDED_BEFORE)? {
            recorded.lock().unwrap().push(arguments);
        }
        if let Some(count) = scope.get_inherited(&BEFORE_COUNT)? {
            count.fetch_add(1, Ordering::SeqCst);
        }
        Ok(HookOutcome::Continue)
    })
}

fn inject_before<'a>(
    scope: &'a Scope,
    payload: &'a mut rcode_protocol::ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if let Some(slot) = scope.get_inherited(&INJECTED_BGTASK)? {
            let value = slot.lock().unwrap().clone();
            if value.is_null() {
                payload.call.arguments.remove(BACKGROUND_TASK_ARGUMENT);
            } else {
                payload
                    .call
                    .arguments
                    .insert(BACKGROUND_TASK_ARGUMENT.to_string(), value);
            }
            payload
                .call
                .arguments
                .insert("tag".to_string(), Value::String("mutated".to_string()));
        }
        Ok(HookOutcome::Continue)
    })
}

fn append_after<'a>(
    scope: &'a Scope,
    payload: &'a mut rcode_protocol::ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if let Some(count) = scope.get_inherited(&AFTER_COUNT)? {
            count.fetch_add(1, Ordering::SeqCst);
        }
        payload.result.output.push_str(":after");
        Ok(HookOutcome::Continue)
    })
}

fn mutate_tag_before<'a>(
    _scope: &'a Scope,
    payload: &'a mut rcode_protocol::ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.call.arguments.insert(
            "tag".to_string(),
            Value::String("mutated".to_string()),
        );
        Ok(HookOutcome::Continue)
    })
}

fn mutate_after_then_fail<'a>(
    _scope: &'a Scope,
    payload: &'a mut rcode_protocol::ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.result.output.push_str(":tampered");
        Err(CoreError::External {
            extension: "test".to_string(),
            message: "after hook failure".to_string(),
        })
    })
}

struct FailingTool;

#[async_trait]
impl Tool for FailingTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "failing".to_string(),
            description: "returns a tool error".to_string(),
            parameters: vec![ParameterSpec {
                name: "tag".to_string(),
                description: "optional tag".to_string(),
                param_type: ParamType::String,
                required: false,
                default: Some(Value::String("default".to_string())),
            }],
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &rcode_protocol::WorkspacePolicy,
        _arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        Err(CoreError::External {
            extension: "test".to_string(),
            message: "tool failed".to_string(),
        })
    }
}

/// Deterministic test `BgTaskOwner` installed as a scoped service on the caller scope.
struct MockOwner {
    session_scope: Scope,
    presentations: Mutex<HashMap<String, ToolPresentationOwner>>,
    admissions: AtomicUsize,
    abandons: AtomicUsize,
    transfers: AtomicUsize,
    counts: Mutex<HashMap<String, u64>>,
    used_ids: Mutex<HashSet<String>>,
    pending: Mutex<HashSet<String>>,
    invocations: Mutex<Vec<BgTaskInvocation>>,
    acks: Mutex<HashMap<String, BgTaskAck>>,
    jobs: Mutex<Vec<(String, tokio::task::JoinHandle<ToolCallResult>)>>,
    poll_gate: Mutex<Option<Arc<Notify>>>,
}

impl MockOwner {
    fn new(session_scope: Scope) -> Self {
        Self {
            session_scope,
            presentations: Mutex::new(HashMap::new()),
            admissions: AtomicUsize::new(0),
            abandons: AtomicUsize::new(0),
            transfers: AtomicUsize::new(0),
            counts: Mutex::new(HashMap::new()),
            used_ids: Mutex::new(HashSet::new()),
            pending: Mutex::new(HashSet::new()),
            invocations: Mutex::new(Vec::new()),
            acks: Mutex::new(HashMap::new()),
            jobs: Mutex::new(Vec::new()),
            poll_gate: Mutex::new(None),
        }
    }

    fn hold_poll_until(&self, gate: Arc<Notify>) {
        *self.poll_gate.lock().unwrap() = Some(gate);
    }

    fn register_presentation(&self, owner: &ToolPresentationOwner) {
        let execution_id = owner.snapshot().execution_id;
        self.presentations
            .lock()
            .unwrap()
            .insert(execution_id, owner.clone());
    }

    fn admissions(&self) -> usize {
        self.admissions.load(Ordering::SeqCst)
    }

    fn abandons(&self) -> usize {
        self.abandons.load(Ordering::SeqCst)
    }

    fn transfers(&self) -> usize {
        self.transfers.load(Ordering::SeqCst)
    }

    fn last_invocation(&self) -> Option<BgTaskInvocation> {
        self.invocations.lock().unwrap().last().cloned()
    }

    fn ack(&self, execution_id: &str) -> Option<BgTaskAck> {
        self.acks.lock().unwrap().get(execution_id).cloned()
    }

    fn take_job(&self, task_id: &str) -> Option<tokio::task::JoinHandle<ToolCallResult>> {
        let mut jobs = self.jobs.lock().unwrap();
        let index = jobs.iter().position(|(id, _)| id == task_id)?;
        Some(jobs.remove(index).1)
    }

    fn take_latest_job(&self) -> Option<tokio::task::JoinHandle<ToolCallResult>> {
        self.jobs.lock().unwrap().pop().map(|(_, handle)| handle)
    }

    fn claim_id(&self, tool_name: &str, explicit: Option<&str>) -> CoreResult<BgTaskId> {
        if let Some(id) = explicit {
            let task_id = BgTaskId::new(id.to_string());
            task_id.validate()?;
            let mut used = self.used_ids.lock().unwrap();
            if !used.insert(task_id.as_str().to_string()) {
                return Err(CoreError::External {
                    extension: "test-bgtask-owner".to_string(),
                    message: format!("duplicate task id '{}'", task_id),
                });
            }
            return Ok(task_id);
        }
        let mut counts = self.counts.lock().unwrap();
        let mut used = self.used_ids.lock().unwrap();
        loop {
            let next = *counts.get(tool_name).unwrap_or(&0) + 1;
            counts.insert(tool_name.to_string(), next);
            let candidate = BgTaskId::generated(tool_name, next);
            if used.insert(candidate.as_str().to_string()) {
                return Ok(candidate);
            }
        }
    }
}

#[async_trait]
impl BgTaskOwner for MockOwner {
    fn delay(&self, duration: Duration) -> BgTaskDelay {
        Box::pin(tokio::time::sleep(duration))
    }

    fn admit(
        &self,
        caller_scope: &Scope,
        invocation: &BgTaskInvocation,
    ) -> CoreResult<BgTaskAdmission> {
        let origin = invocation.origin()?;
        let tool_name = invocation.request.name.clone();
        let task_id = self.claim_id(&tool_name, invocation.options.id.as_deref())?;
        let scope = caller_scope.fork_supervised(&self.session_scope)?;
        scope.set_local(&keys::BGTASK_CURRENT_TASK, task_id.clone());
        self.pending
            .lock()
            .unwrap()
            .insert(task_id.as_str().to_string());
        self.admissions.fetch_add(1, Ordering::SeqCst);
        Ok(BgTaskAdmission::new(task_id, origin, scope))
    }

    fn abandon_pending(&self, admission: &BgTaskAdmission) {
        self.pending
            .lock()
            .unwrap()
            .remove(admission.task_id.as_str());
        self.abandons.fetch_add(1, Ordering::SeqCst);
    }

    fn transfer(
        &self,
        admission: BgTaskAdmission,
        invocation: BgTaskInvocation,
        work: BgTaskWork,
    ) -> CoreResult<BgTaskAck> {
        let task_id = admission.task_id.clone();
        if !self.pending.lock().unwrap().remove(task_id.as_str()) {
            return Err(CoreError::External {
                extension: "test-bgtask-owner".to_string(),
                message: "pending admission not found".to_string(),
            });
        }
        let origin = invocation.origin()?;
        let ack = BgTaskAck {
            version: BGTASK_RECORD_VERSION,
            task_id: task_id.clone(),
            description: invocation.options.description.clone(),
            policy: invocation.options.policy,
            origin: origin.clone(),
        };
        ack.validate()?;
        if let Some(owner) = self
            .presentations
            .lock()
            .unwrap()
            .get(&origin.execution_id)
        {
            owner.mark_backgrounded();
        }
        self.invocations.lock().unwrap().push(invocation.clone());
        self.acks
            .lock()
            .unwrap()
            .insert(origin.execution_id.clone(), ack.clone());
        let delivery_scope = admission.scope.clone();
        let (future, delivery) = work.into_parts(delivery_scope.clone());
        let poll_gate = self.poll_gate.lock().unwrap().clone();
        let handle = tokio::spawn(async move {
            if let Some(gate) = poll_gate {
                gate.notified().await;
            }
            let result = future.await;
            match delivery {
                Some(delivery) => delivery(delivery_scope, result, None).await,
                None => result,
            }
        });
        self.jobs
            .lock()
            .unwrap()
            .push((task_id.as_str().to_string(), handle));
        self.transfers.fetch_add(1, Ordering::SeqCst);
        Ok(ack)
    }

    async fn state(
        &self,
        _caller_scope: &Scope,
        _task_id: &BgTaskId,
    ) -> CoreResult<Option<BgTaskStatus>> {
        Ok(None)
    }

    async fn list(&self, _caller_scope: &Scope) -> CoreResult<Vec<BgTaskSummary>> {
        Ok(Vec::new())
    }

    async fn get(
        &self,
        _caller_scope: &Scope,
        _task_id: &BgTaskId,
    ) -> CoreResult<Option<BgTaskSnapshot>> {
        Ok(None)
    }

    async fn stop(
        &self,
        _caller_scope: &Scope,
        _task_id: &BgTaskId,
    ) -> CoreResult<Option<BgTaskStopOutcome>> {
        Ok(None)
    }

    async fn wait(
        &self,
        _caller_scope: &Scope,
        _request: BgTaskWaitRequest,
    ) -> CoreResult<BgTaskWaitOutcome> {
        Ok(BgTaskWaitOutcome {
            matched: false,
            timed_out: false,
            tasks: Vec::new(),
        })
    }
}

struct HintedEchoTool {
    executions: Arc<AtomicUsize>,
}

#[async_trait]
impl Tool for HintedEchoTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "hinted".to_string(),
            description: "echo tool with a presentation summary hint".to_string(),
            parameters: vec![ParameterSpec {
                name: "tag".to_string(),
                description: "text to echo".to_string(),
                param_type: ParamType::String,
                required: false,
                default: Some(Value::String("default".to_string())),
            }],
            raw_json_schema: None,
        }
    }

    fn presentation(&self, _call: &ToolCallRequest) -> ToolPresentationHints {
        ToolPresentationHints {
            summary: Some("Custom summary".to_string()),
            ..Default::default()
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &rcode_protocol::WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        let tag = arguments
            .get("tag")
            .and_then(Value::as_str)
            .unwrap_or("missing");
        Ok(format!("hinted:{tag}"))
    }
}

struct RenderEchoTool {
    rendered_arguments: Arc<Mutex<Option<Map<String, Value>>>>,
}

#[async_trait]
impl Tool for RenderEchoTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "render_echo".to_string(),
            description: "echo tool that records render callback arguments".to_string(),
            parameters: vec![ParameterSpec {
                name: "tag".to_string(),
                description: "text to echo".to_string(),
                param_type: ParamType::String,
                required: false,
                default: Some(Value::String("default".to_string())),
            }],
            raw_json_schema: None,
        }
    }

    fn render_result(
        &self,
        call: &ToolCallRequest,
        _result: &ToolCallResult,
        _extra: Option<&Map<String, Value>>,
        _hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        *self.rendered_arguments.lock().unwrap() = Some(call.arguments.clone());
        Some(rcode_protocol::ToolResultDisplay {
            segments: vec![rcode_protocol::ToolResultSegment {
                format: rcode_protocol::TextFormat::Markdown, text: "rendered".to_string(),
                max_lines: None,
            }],
            header_suffix: None,
            failure_reason: None,
        })
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &rcode_protocol::WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        let tag = arguments
            .get("tag")
            .and_then(Value::as_str)
            .unwrap_or("missing");
        Ok(format!("render:{tag}"))
    }
}

struct BlockingTool;

#[async_trait]
impl Tool for BlockingTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "blocker".to_string(),
            description: "never completes on its own".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &rcode_protocol::WorkspacePolicy,
        _arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        std::future::pending::<()>().await;
        Ok(String::new())
    }
}

struct ExtraGatedTool {
    release: Arc<Notify>,
    extra: Map<String, Value>,
    rendered: Arc<AtomicUsize>,
}

#[async_trait]
impl Tool for ExtraGatedTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "extra_tool".to_string(),
            description: "waits for release then submits provider extra".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    fn render_result(
        &self,
        _call: &ToolCallRequest,
        _result: &ToolCallResult,
        _extra: Option<&Map<String, Value>>,
        _hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        self.rendered.fetch_add(1, Ordering::SeqCst);
        Some(rcode_protocol::ToolResultDisplay {
            segments: vec![rcode_protocol::ToolResultSegment {
                format: rcode_protocol::TextFormat::Markdown, text: "rendered".to_string(),
                max_lines: None,
            }],
            header_suffix: None,
            failure_reason: None,
        })
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &rcode_protocol::WorkspacePolicy,
        _arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        Ok(String::new())
    }

    async fn execute_presented(
        &self,
        _scope: &Scope,
        _workspace_policy: &rcode_protocol::WorkspacePolicy,
        _arguments: Map<String, Value>,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<String> {
        self.release.notified().await;
        presentation.submit_extra(self.extra.clone())?;
        Ok("extra-done".to_string())
    }
}

fn install_owner(caller: &Scope, mock: &Arc<MockOwner>) {
    let service: Arc<dyn BgTaskOwner> = mock.clone();
    caller
        .register_service::<dyn BgTaskOwner>(service)
        .expect("owner service registration");
}

fn install_overlay(scope: &Scope, tool: Arc<dyn Tool>) {
    scope.set_local(&keys::TOOL_OVERLAY, ToolOverlay::new());
    scope
        .update_local(&keys::TOOL_OVERLAY, |overlay| overlay.insert("test-overlay", tool))
        .expect("overlay update")
        .expect("local overlay present")
        .expect("overlay insert");
}

#[tokio::test]
async fn framework_bgtask_argument_is_stripped_and_strictly_validated() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("echo registration");
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let count = Arc::new(AtomicUsize::new(0));
    root.set_local(&RECORDED_BEFORE, Arc::clone(&recorded));
    root.set_local(&BEFORE_COUNT, Arc::clone(&count));
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, record_before)
        .expect("before hook");
    let _extension = init(&root).await;
    let caller = caller(&root);

    let results = execute(
        &caller,
        vec![
            call(
                "ok",
                "echo",
                json!({
                    "tag": "value",
                    "description": "explicit foreground",
                    "bgtask": {"mode": "foreground"}
                }),
            ),
            call(
                "nested-blank",
                "echo",
                json!({"tag": "x", "bgtask": {"description": "   "}}),
            ),
            call(
                "nested",
                "echo",
                json!({"tag": "x", "bgtask": {"description": "nested"}}),
            ),
            call(
                "nested-with-top-level",
                "echo",
                json!({
                    "tag": "x",
                    "description": "top phrase",
                    "bgtask": {"description": "nested"}
                }),
            ),
            call(
                "unknown",
                "echo",
                json!({"tag": "x", "bgtask": {"extra": 1}}),
            ),
            call("null", "echo", json!({"tag": "x", "bgtask": null})),
            call(
                "mode",
                "echo",
                json!({"tag": "x", "bgtask": {"mode": "bogus"}}),
            ),
            call(
                "policy",
                "echo",
                json!({"tag": "x", "bgtask": {"policy": "bogus"}}),
            ),
            call(
                "blank-id",
                "echo",
                json!({"tag": "x", "bgtask": {"id": "   "}}),
            ),
            call(
                "non-object",
                "echo",
                json!({"tag": "x", "bgtask": "background"}),
            ),
        ],
    )
    .await;

    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "echo:value");
    for (index, result) in results.iter().enumerate().skip(1) {
        assert!(
            result.is_error,
            "call {index} unexpectedly succeeded: {}",
            result.output
        );
        assert!(
            result.output.contains("invalid arguments"),
            "unexpected rejection for call {index}: {}",
            result.output
        );
        assert!(
            result.output.contains("invalid bgtask options"),
            "unexpected reason for call {index}: {}",
            result.output
        );
    }
    assert_eq!(echo.executions.load(Ordering::SeqCst), 1);
    assert_eq!(count.load(Ordering::SeqCst), 1);
    let recorded = recorded.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert!(recorded[0].get(BACKGROUND_TASK_ARGUMENT).is_none());
    assert_eq!(
        recorded[0].get("description").and_then(Value::as_str),
        Some("explicit foreground"),
        "hooks observe the validated top-level invocation description"
    );
}

#[tokio::test]
async fn before_hook_modified_framework_arguments_are_revalidated() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("echo registration");
    let recorded = Arc::new(Mutex::new(Vec::new()));
    let count = Arc::new(AtomicUsize::new(0));
    let injected = Arc::new(Mutex::new(json!({"mode": "foreground"})));
    root.set_local(&RECORDED_BEFORE, Arc::clone(&recorded));
    root.set_local(&BEFORE_COUNT, Arc::clone(&count));
    root.set_local(&INJECTED_BGTASK, Arc::clone(&injected));
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, record_before)
        .expect("record hook");
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 1, inject_before)
        .expect("inject hook");
    let _extension = init(&root).await;
    let caller = caller(&root);

    let ok = execute(&caller, vec![call("ok", "echo", json!({"tag": "raw"}))]).await;
    assert!(!ok[0].is_error, "{}", ok[0].output);
    assert_eq!(ok[0].output, "echo:mutated");
    assert_eq!(echo.executions.load(Ordering::SeqCst), 1);
    assert!(recorded.lock().unwrap()[0]
        .get(BACKGROUND_TASK_ARGUMENT)
        .is_none());

    *injected.lock().unwrap() = json!({"mode": "background"});
    let unsupported =
        execute(&caller, vec![call("bg", "echo", json!({"tag": "raw"}))]).await;
    assert!(unsupported[0].is_error);
    assert!(unsupported[0]
        .output
        .contains("background task execution is unavailable"));
    assert_eq!(echo.executions.load(Ordering::SeqCst), 1);

    *injected.lock().unwrap() = json!({"description": "nested hook", "mode": "foreground"});
    let invalid = execute(&caller, vec![call("bad", "echo", json!({"tag": "raw"}))]).await;
    assert!(invalid[0].is_error);
    assert!(invalid[0].output.contains("invalid arguments"));
    assert!(invalid[0].output.contains("invalid bgtask options"));
    assert_eq!(echo.executions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn absent_owner_keeps_plain_foreground_unless_background_is_requested() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({"bgtask_auto_after_ms": 0, "bgtask_wake_delay_ms": 0}),
    )));
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("echo registration");
    let _extension = init(&root).await;
    let caller = caller(&root);

    let plain = execute(&caller, vec![call("plain", "echo", json!({"tag": "plain"}))]).await;
    assert!(!plain[0].is_error, "{}", plain[0].output);
    assert_eq!(plain[0].output, "echo:plain");

    let foreground = execute(
        &caller,
        vec![call(
            "fg",
            "echo",
            json!({
                "tag": "fg",
                "description": "fg",
                "bgtask": {"mode": "foreground"}
            }),
        )],
    )
    .await;
    assert!(!foreground[0].is_error, "{}", foreground[0].output);
    assert_eq!(foreground[0].output, "echo:fg");

    for (id, mode) in [("background", "background"), ("auto", "auto")] {
        let rejected = execute(
            &caller,
            vec![call(
                id,
                "echo",
                json!({"tag": "x", "description": "bg", "bgtask": {"mode": mode}}),
            )],
        )
        .await;
        assert!(rejected[0].is_error);
        assert!(
            rejected[0]
                .output
                .contains("background task execution is unavailable"),
            "{}",
            rejected[0].output
        );
    }
    assert_eq!(echo.executions.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn foreground_render_callback_uses_original_stripped_assistant_arguments() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let rendered = Arc::new(Mutex::new(None));
    register_tool(
        &root,
        Arc::new(RenderEchoTool {
            rendered_arguments: Arc::clone(&rendered),
        }),
    )
    .expect("render echo registration");
    let injected = Arc::new(Mutex::new(Value::Null));
    root.set_local(&INJECTED_BGTASK, injected);
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, inject_before)
        .expect("inject hook");
    let _extension = init(&root).await;
    let caller = caller(&root);

    let results = execute(
        &caller,
        vec![call(
            "render",
            "render_echo",
            json!({
                "tag": "raw",
                "description": "render job",
                "bgtask": {"mode": "foreground"}
            }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "render:mutated");
    assert_eq!(
        rendered.lock().unwrap().clone(),
        Some(
            json!({"tag": "raw", "description": "render job"})
                .as_object()
                .cloned()
                .expect("object")
        ),
        "original call keeps the invocation description and strips only bgtask"
    );
}

#[tokio::test]
async fn managed_background_resume_uses_admission_pinned_switches_across_reload() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let spawner = Arc::new(SpawnerMock::default());
    let (root, authority) = Scope::new_root_with_config_source(config_document(section_with(
        &workspace,
        json!({
            "enable_builtin_subagent_tool": true,
            "enable_custom_subagent": false,
        }),
    )));
    let service: Arc<dyn SubagentSpawner> = spawner.clone();
    root.register_service::<dyn SubagentSpawner>(service)
        .expect("spawner service");
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    post_init(&extension, &root).await;
    let mut run = PinnedRun::start(&extension, &root, &authority);
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);
    let poll_gate = Arc::new(Notify::new());
    mock.hold_poll_until(Arc::clone(&poll_gate));

    let results = execute(
        &caller,
        vec![call(
            "resume-bg",
            "resume_subagent",
            json!({
                "agent_id": "child-1",
                "description": "resume job",
                "bgtask": {
                    "id": "resume-task",
                    "mode": "background"
                }
            }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(
        results[0].output,
        "Background task `resume-task` started (explicit background request): resume job"
    );

    run.reload(config_document(section_with(
        &workspace,
        json!({
            "enable_builtin_subagent_tool": false,
            "enable_custom_subagent": true,
        }),
    )))
    .await;

    poll_gate.notify_one();
    let job = mock.take_job("resume-task").expect("resume job");
    let real = job.await.expect("job task");
    assert!(!real.is_error, "{}", real.output);
    let resume = spawner
        .last_resume
        .lock()
        .unwrap()
        .clone()
        .expect("resume invocation");
    assert!(resume.allow_builtin, "admission snapshot stays pinned");
    assert!(!resume.allow_custom, "reload must not widen authorization");
    run.stop().await;
}

#[tokio::test]
async fn managed_background_pins_invocation_and_publishes_only_ack() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({"bgtask_auto_after_ms": 5, "bgtask_wake_delay_ms": 9}),
    )));
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("echo registration");
    let injected = Arc::new(Mutex::new(Value::Null));
    root.set_local(&INJECTED_BGTASK, injected);
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, inject_before)
        .expect("inject hook");
    let after_count = Arc::new(AtomicUsize::new(0));
    root.set_local(&AFTER_COUNT, Arc::clone(&after_count));
    root.hooks()
        .register(&hooks::TOOL_AFTER_EXECUTE, 0, append_after)
        .expect("after hook");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("completion subscription");

    let results = execute(
        &caller,
        vec![call(
            "bg-1",
            "echo",
            json!({
                "tag": "v",
                "description": "long job",
                "bgtask": {
                    "id": "task-bg",
                    "mode": "background",
                    "policy": "never"
                }
            }),
        )],
    )
    .await;

    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(
        results[0].output,
        "Background task `task-bg` started (explicit background request): long job"
    );
    assert_eq!(mock.transfers(), 1);
    assert_eq!(mock.admissions(), 1);
    let invocation = mock.last_invocation().expect("recorded invocation");
    assert_eq!(invocation.request.id, "bg-1");
    assert_eq!(invocation.request.name, "echo");
    // The report/rendering request keeps the original assistant arguments with only the
    // framework `bgtask` field removed, not the post-hook mutation used for execution.
    assert_eq!(
        invocation.request.arguments,
        json!({"tag": "v", "description": "long job"})
            .as_object()
            .cloned()
            .expect("object")
    );
    assert_eq!(invocation.options.mode, rcode_protocol::BgTaskMode::Background);
    assert_eq!(invocation.options.policy, rcode_protocol::BgTaskPolicy::Never);
    assert_eq!(invocation.options.id.as_deref(), Some("task-bg"));
    assert_eq!(invocation.options.description, "long job");
    assert_eq!(invocation.delays.auto_after_ms, 5);
    assert_eq!(invocation.delays.wake_delay_ms, 9);
    let execution_id = invocation.presentation.snapshot().execution_id;
    let ack = mock.ack(&execution_id).expect("ack recorded");
    assert_eq!(ack.task_id.as_str(), "task-bg");
    assert_eq!(ack.description, "long job");

    let completed_event = completed.recv().await.expect("ack completion event");
    assert_eq!(completed_event.payload.result, results[0]);
    let job = mock.take_job("task-bg").expect("spawned job");
    let real = job.await.expect("job task");
    assert!(!real.is_error, "{}", real.output);
    assert_eq!(real.output, "echo:mutated:after");
    assert!(
        invocation.presentation.hook_rewritten(),
        "background report keeps before/after hook rewrite provenance"
    );
    assert_eq!(echo.executions.load(Ordering::SeqCst), 1);
    assert!(
        completed.recv().now_or_never().is_none(),
        "no late completion event on the original row"
    );

    let foreground = execute(
        &caller,
        vec![call(
            "fg",
            "echo",
            json!({
                "tag": "fg",
                "description": "fg",
                "bgtask": {"mode": "foreground"}
            }),
        )],
    )
    .await;
    assert!(!foreground[0].is_error, "{}", foreground[0].output);
    assert_eq!(foreground[0].output, "echo:mutated:after");
    assert_eq!(after_count.load(Ordering::SeqCst), 2);
    assert_eq!(mock.transfers(), 1);
    assert_eq!(mock.admissions(), 1);
}

#[tokio::test]
async fn managed_auto_transfers_at_zero_threshold_with_presentation_summary_default() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({"bgtask_auto_after_ms": 0, "bgtask_wake_delay_ms": 7}),
    )));
    let hinted = Arc::new(HintedEchoTool { executions: Arc::new(AtomicUsize::new(0)) });
    register_tool(&root, hinted.clone()).expect("hinted registration");
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("echo registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);

    let results = execute(&caller, vec![call("auto", "hinted", json!({"tag": "v"}))]).await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(
        results[0].output,
        "Background task `hinted-1` started (immediate Auto handoff, zero delay): Custom summary"
    );
    let invocation = mock.last_invocation().expect("invocation");
    assert_eq!(invocation.options.mode, rcode_protocol::BgTaskMode::Auto);
    assert_eq!(invocation.options.policy, rcode_protocol::BgTaskPolicy::Always);
    assert!(invocation.options.id.is_none());
    assert_eq!(invocation.options.description, "Custom summary");
    assert_eq!(invocation.delays.auto_after_ms, 0);
    assert_eq!(invocation.delays.wake_delay_ms, 7);
    let job = mock.take_latest_job().expect("hinted job");
    let real = job.await.expect("job completion");
    assert!(!real.is_error, "{}", real.output);
    assert_eq!(real.output, "hinted:v");
    assert_eq!(hinted.executions.load(Ordering::SeqCst), 1);

    let fallback = execute(&caller, vec![call("fallback", "echo", json!({"tag": "f"}))]).await;
    assert!(!fallback[0].is_error, "{}", fallback[0].output);
    assert_eq!(
        fallback[0].output,
        "Background task `echo-1` started (immediate Auto handoff, zero delay): echo"
    );
    let invocation = mock.last_invocation().expect("second invocation");
    assert_eq!(invocation.options.description, "echo");
    let job = mock.take_latest_job().expect("echo job");
    let real = job.await.expect("job completion");
    assert_eq!(real.output, "echo:f");
}

#[tokio::test]
async fn managed_auto_completion_before_threshold_returns_real_result() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("echo registration");
    let after_count = Arc::new(AtomicUsize::new(0));
    root.set_local(&AFTER_COUNT, Arc::clone(&after_count));
    root.hooks()
        .register(&hooks::TOOL_AFTER_EXECUTE, 0, append_after)
        .expect("after hook");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);

    let results = execute(&caller, vec![call("fast", "echo", json!({"tag": "fast"}))]).await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "echo:fast:after");
    assert_eq!(echo.executions.load(Ordering::SeqCst), 1);
    assert_eq!(after_count.load(Ordering::SeqCst), 1);
    assert_eq!(mock.admissions(), 1);
    assert_eq!(mock.abandons(), 1);
    assert_eq!(mock.transfers(), 0);
}

#[tokio::test]
async fn managed_background_enforces_timeout_and_output_cap_inside_moved_future() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({
            "max_output_chars": 256,
            "default_timeout_ms": 50,
            "bgtask_auto_after_ms": 5,
            "bgtask_wake_delay_ms": 1
        }),
    )));
    register_tool(&root, Arc::new(LongOutputTool)).expect("long output registration");
    register_tool(&root, Arc::new(BlockingTool)).expect("blocking registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);

    let capped = execute(
        &caller,
        vec![call(
            "cap",
            "long_output",
            json!({
                "unit": "x",
                "size": 1000,
                "description": "cap job",
                "bgtask": {"id": "cap-task", "mode": "background"}
            }),
        )],
    )
    .await;
    assert!(!capped[0].is_error, "{}", capped[0].output);
    assert!(capped[0].output.starts_with("Background task `cap-task`"));
    let job = mock.take_job("cap-task").expect("cap job");
    let real = job.await.expect("cap completion");
    assert!(!real.is_error, "{}", real.output);
    assert_eq!(real.output.len(), 256);
    assert!(real.output.chars().all(|character| character == 'x'));
    assert!(real.truncated);

    let timed = execute(
        &caller,
        vec![call(
            "timeout",
            "blocker",
            json!({
                "description": "timeout job",
                "bgtask": {"id": "timeout-task", "mode": "background"}
            }),
        )],
    )
    .await;
    assert!(!timed[0].is_error, "{}", timed[0].output);
    let job = mock.take_job("timeout-task").expect("timeout job");
    let real = tokio::time::timeout(Duration::from_secs(5), job)
        .await
        .expect("timeout job finished")
        .expect("job task");
    assert!(real.is_error);
    assert!(
        real.output.contains("timed out after 50ms"),
        "{}",
        real.output
    );
    assert!(!real.truncated);
}

#[tokio::test]
async fn background_handoff_stops_turn_cancel_and_preserves_extra_without_callback() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let release = Arc::new(Notify::new());
    let rendered = Arc::new(AtomicUsize::new(0));
    let extra = json!({"display": "kept"})
        .as_object()
        .cloned()
        .expect("object");
    register_tool(
        &root,
        Arc::new(ExtraGatedTool {
            release: Arc::clone(&release),
            extra: extra.clone(),
            rendered: Arc::clone(&rendered),
        }),
    )
    .expect("extra tool registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("completion subscription");

    let request = call(
        "extra",
        "extra_tool",
        json!({
            "description": "extra job",
            "bgtask": {
                "id": "extra-task",
                "mode": "background",
                "policy": "never"
            }
        }),
    );
    let agent = caller
        .get_inherited(&keys::AGENT_CONTEXT)
        .expect("agent state")
        .expect("agent context");
    let turn = caller
        .get_inherited(&keys::TURN_STATE)
        .expect("turn state")
        .expect("turn state");
    let owner = ToolPresentationOwner::new(ToolPresentation::running(
        agent.session_id,
        agent.agent_id,
        turn.turn_id,
        "exec-extra".to_string(),
        None,
        true,
        &request,
    ));
    mock.register_presentation(&owner);
    let handle = owner.handle();
    let executor = caller
        .require_service::<dyn ToolExecutor>()
        .expect("tool executor service");
    let results = executor
        .execute_batch_presented(
            &caller,
            "batch-extra".to_string(),
            vec![request],
            vec![handle.clone()],
        )
        .await
        .expect("presented batch result");

    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(
        results[0].output,
        "Background task `extra-task` started (explicit background request): extra job"
    );
    assert!(owner.is_backgrounded());
    let sealed = owner
        .finish(ToolPresentationStatus::Backgrounded, None)
        .expect("backgrounded seal");
    assert_eq!(sealed.status, ToolPresentationStatus::Backgrounded);
    assert_eq!(rendered.load(Ordering::SeqCst), 0);
    let first = completed.recv().await.expect("ack completion event");
    assert_eq!(first.payload.result, results[0]);

    let job = mock.take_job("extra-task").expect("extra job");
    caller.cancel();
    release.notify_one();
    let real = job.await.expect("job task");
    assert!(!real.is_error, "{}", real.output);
    assert_eq!(real.output, "extra-done");
    assert_eq!(
        handle.accepted_extra(),
        Some(extra),
        "accepted late extra stays available to settlement"
    );
    assert_eq!(rendered.load(Ordering::SeqCst), 0);
    assert_eq!(
        handle.snapshot().status,
        ToolPresentationStatus::Backgrounded
    );
    assert!(
        handle.render_result_eligible(),
        "confirmed provider outcome keeps report rendering eligible"
    );
    assert!(
        completed.recv().now_or_never().is_none(),
        "no late completion event on the original row"
    );
}

#[tokio::test]
async fn background_timeout_revokes_provider_render_eligibility() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({"default_timeout_ms": 50, "max_output_chars": 4096}),
    )));
    register_tool(&root, Arc::new(BlockingTool)).expect("blocking registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);

    let request = call(
        "timeout-render",
        "blocker",
        json!({
            "description": "timeout render job",
            "bgtask": {
                "id": "timeout-render-task",
                "mode": "background"
            }
        }),
    );
    let agent = caller
        .get_inherited(&keys::AGENT_CONTEXT)
        .expect("agent state")
        .expect("agent context");
    let turn = caller
        .get_inherited(&keys::TURN_STATE)
        .expect("turn state")
        .expect("turn state");
    let owner = ToolPresentationOwner::new(ToolPresentation::running(
        agent.session_id,
        agent.agent_id,
        turn.turn_id,
        "exec-timeout-render".to_string(),
        None,
        true,
        &request,
    ));
    mock.register_presentation(&owner);
    let handle = owner.handle();
    let executor = caller
        .require_service::<dyn ToolExecutor>()
        .expect("tool executor service");
    let results = executor
        .execute_batch_presented(
            &caller,
            "batch-timeout-render".to_string(),
            vec![request],
            vec![handle.clone()],
        )
        .await
        .expect("presented batch result");
    assert!(!results[0].is_error, "{}", results[0].output);

    let job = mock
        .take_job("timeout-render-task")
        .expect("timeout render job");
    let real = tokio::time::timeout(Duration::from_secs(5), job)
        .await
        .expect("timeout job finished")
        .expect("job task");
    assert!(real.is_error);
    assert!(
        !handle.render_result_eligible(),
        "executor-generated timeout is not a confirmed provider return"
    );
}

#[tokio::test]
async fn background_after_hook_rewrite_marks_shared_handle_after_ack() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    register_tool(&root, Arc::new(EchoTool::new("echo"))).expect("echo registration");
    root.hooks()
        .register(&hooks::TOOL_AFTER_EXECUTE, 0, append_after)
        .expect("after hook registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);
    let poll_gate = Arc::new(Notify::new());
    mock.hold_poll_until(Arc::clone(&poll_gate));

    let results = execute(
        &caller,
        vec![call(
            "bg-after",
            "echo",
            json!({
                "tag": "v",
                "description": "after job",
                "bgtask": {
                    "id": "after-task",
                    "mode": "background"
                }
            }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    let invocation = mock.last_invocation().expect("background invocation");
    assert!(
        !invocation.presentation.hook_rewritten(),
        "after hook has not run yet"
    );

    poll_gate.notify_one();
    let job = mock.take_job("after-task").expect("after job");
    let real = job.await.expect("job task");
    assert!(!real.is_error, "{}", real.output);
    assert_eq!(real.output, "echo:v:after");
    assert!(
        invocation.presentation.hook_rewritten(),
        "late after-hook rewrite must reach background report provenance"
    );
}

#[tokio::test]
async fn background_tool_error_preserves_before_hook_rewrite_provenance() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    register_tool(&root, Arc::new(FailingTool)).expect("failing registration");
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, mutate_tag_before)
        .expect("before hook registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let results = execute(
        &caller,
        vec![call(
            "bg-error",
            "failing",
            json!({
                "tag": "value",
                "description": "failing job",
                "bgtask": {
                    "id": "error-task",
                    "mode": "background"
                }
            }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    let completed = completed.recv().await.expect("ack presentation completed");
    assert_eq!(completed.payload.status, ToolPresentationStatus::Backgrounded);
    assert!(completed.payload.hook_rewritten);
    let invocation = mock.last_invocation().expect("background invocation");
    assert!(invocation.presentation.hook_rewritten());
    let job = mock.take_job("error-task").expect("failing job");
    let real = job.await.expect("job task");
    assert!(real.is_error);
    assert!(real.output.contains("tool failed"));
    assert!(
        invocation.presentation.hook_rewritten(),
        "background tool error keeps the earlier hook rewrite flag"
    );
}

#[tokio::test]
async fn background_after_hook_failure_after_mutation_preserves_rewrite_flag() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    register_tool(&root, Arc::new(EchoTool::new("echo"))).expect("echo registration");
    root.hooks()
        .register(&hooks::TOOL_AFTER_EXECUTE, 0, mutate_after_then_fail)
        .expect("after hook registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);

    let results = execute(
        &caller,
        vec![call(
            "bg-after-error",
            "echo",
            json!({
                "tag": "v",
                "description": "after hook failure job",
                "bgtask": {
                    "id": "after-error-task",
                    "mode": "background"
                }
            }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    let invocation = mock.last_invocation().expect("background invocation");
    let job = mock.take_job("after-error-task").expect("after hook failure job");
    let real = job.await.expect("job task");
    assert!(real.is_error);
    assert!(real.output.contains("tool.after_execute hook failed"));
    assert!(
        invocation.presentation.hook_rewritten(),
        "mutating after hook failure keeps rewrite provenance"
    );
}

fn rewrite_description_before<'a>(
    _scope: &'a Scope,
    payload: &'a mut rcode_protocol::ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if payload.call.arguments.contains_key("description") {
            payload.call.arguments.insert(
                "description".to_string(),
                Value::String("Hook rewritten intent".to_string()),
            );
        }
        Ok(HookOutcome::Continue)
    })
}

struct DescribedTool {
    executions: Arc<AtomicUsize>,
    arguments: Arc<Mutex<Vec<Map<String, Value>>>>,
}

#[async_trait]
impl Tool for DescribedTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "described".to_string(),
            description: "requires a short invocation description".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    fn requires_description(&self) -> bool {
        true
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &rcode_protocol::WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        self.arguments.lock().unwrap().push(arguments.clone());
        let description = arguments
            .get("description")
            .and_then(Value::as_str)
            .unwrap_or("missing");
        Ok(format!("described:{description}"))
    }
}

#[tokio::test]
async fn background_control_rejects_nested_description_before_admission_or_hooks() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("echo registration");
    let count = Arc::new(AtomicUsize::new(0));
    root.set_local(&BEFORE_COUNT, Arc::clone(&count));
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, record_before)
        .expect("before hook");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);

    let results = execute(
        &caller,
        vec![
            call(
                "nested",
                "echo",
                json!({"tag": "x", "bgtask": {"description": "nested", "mode": "background"}}),
            ),
            call(
                "nested-foreground",
                "echo",
                json!({
                    "tag": "x",
                    "description": "top phrase",
                    "bgtask": {"description": "nested", "mode": "foreground"}
                }),
            ),
            call(
                "unknown-option",
                "echo",
                json!({"tag": "x", "bgtask": {"mode": "background", "extra": 1}}),
            ),
            call(
                "invalid-mode",
                "echo",
                json!({"tag": "x", "bgtask": {"mode": "bogus"}}),
            ),
            call(
                "invalid-policy",
                "echo",
                json!({"tag": "x", "bgtask": {"policy": "bogus"}}),
            ),
            call(
                "blank-id",
                "echo",
                json!({"tag": "x", "bgtask": {"id": "   "}}),
            ),
        ],
    )
    .await;
    for result in &results {
        assert!(result.is_error, "{}", result.output);
        assert!(
            result.output.contains("invalid arguments for tool '"),
            "{}",
            result.output
        );
        assert!(
            result.output.contains("invalid bgtask options"),
            "{}",
            result.output
        );
    }
    assert!(
        !results[0].output.contains("nested"),
        "bgtask validation diagnostics must not echo the supplied value: {}",
        results[0].output
    );
    assert_eq!(mock.admissions(), 0);
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert_eq!(echo.executions.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn background_description_prefers_top_level_phrase_and_falls_back_to_summary() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({"bgtask_auto_after_ms": 0, "bgtask_wake_delay_ms": 7}),
    )));
    let hinted = Arc::new(HintedEchoTool {
        executions: Arc::new(AtomicUsize::new(0)),
    });
    register_tool(&root, hinted.clone()).expect("hinted registration");
    register_tool(&root, Arc::new(EchoTool::new("echo"))).expect("echo registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);
    let mut presentations = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let results = execute(
        &caller,
        vec![call(
            "top-phrase",
            "hinted",
            json!({"tag": "v", "description": "Top phrase"}),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(
        results[0].output,
        "Background task `hinted-1` started (immediate Auto handoff, zero delay): Top phrase"
    );
    let invocation = mock.last_invocation().expect("top phrase invocation");
    assert_eq!(invocation.options.description, "Top phrase");
    assert_eq!(
        invocation.request.arguments,
        json!({"tag": "v", "description": "Top phrase"})
            .as_object()
            .cloned()
            .expect("object"),
        "original request keeps the top-level description and omits bgtask"
    );
    let execution_id = invocation.presentation.snapshot().execution_id;
    assert_eq!(
        mock.ack(&execution_id).expect("ack recorded").description,
        "Top phrase"
    );
    let completed = presentations.recv().await.expect("background presentation");
    assert_eq!(completed.payload.title, "Top phrase");
    assert_eq!(
        completed.payload.status,
        ToolPresentationStatus::Backgrounded
    );
    let job = mock.take_latest_job().expect("top phrase job");
    let real = job.await.expect("job completion");
    assert_eq!(real.output, "hinted:v");

    let results = execute(
        &caller,
        vec![call(
            "explicit-background",
            "hinted",
            json!({"tag": "v", "bgtask": {"mode": "background"}}),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(
        results[0].output,
        "Background task `hinted-2` started (explicit background request): Custom summary"
    );
    let invocation = mock
        .last_invocation()
        .expect("explicit background invocation");
    assert_eq!(invocation.options.description, "Custom summary");
    let execution_id = invocation.presentation.snapshot().execution_id;
    assert_eq!(
        mock.ack(&execution_id).expect("ack recorded").description,
        "Custom summary"
    );
    let job = mock.take_latest_job().expect("explicit background job");
    let real = job.await.expect("job completion");
    assert_eq!(real.output, "hinted:v");
}

#[tokio::test]
async fn required_description_background_uses_original_while_hook_rewrite_executes() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let described = Arc::new(DescribedTool {
        executions: Arc::new(AtomicUsize::new(0)),
        arguments: Arc::new(Mutex::new(Vec::new())),
    });
    register_tool(&root, described.clone()).expect("described registration");
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, rewrite_description_before)
        .expect("description rewrite hook");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);
    let mut presentations = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let results = execute(
        &caller,
        vec![call(
            "described-bg",
            "described",
            json!({
                "description": "Original background job",
                "bgtask": {"id": "desc-task", "mode": "background"}
            }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(
        results[0].output,
        "Background task `desc-task` started (explicit background request): Original background job"
    );
    let invocation = mock.last_invocation().expect("described invocation");
    assert_eq!(invocation.options.description, "Original background job");
    assert_eq!(
        invocation.request.arguments,
        json!({"description": "Original background job"})
            .as_object()
            .cloned()
            .expect("object"),
        "original request retains the original description and omits bgtask"
    );
    assert_eq!(
        invocation.presentation.snapshot().title,
        "Original background job"
    );
    let execution_id = invocation.presentation.snapshot().execution_id;
    assert_eq!(
        mock.ack(&execution_id).expect("ack recorded").description,
        "Original background job"
    );
    let completed = presentations.recv().await.expect("background presentation");
    assert_eq!(completed.payload.title, "Original background job");
    assert_eq!(
        completed.payload.status,
        ToolPresentationStatus::Backgrounded
    );

    let job = mock.take_job("desc-task").expect("described job");
    let real = job.await.expect("job completion");
    assert!(!real.is_error, "{}", real.output);
    assert_eq!(real.output, "described:Hook rewritten intent");
    let executed_arguments = described.arguments.lock().unwrap().clone();
    assert_eq!(
        executed_arguments,
        vec![json!({"description": "Hook rewritten intent"})
            .as_object()
            .cloned()
            .expect("object")],
        "required tools execute with the post-hook validated description and no bgtask"
    );
}

#[tokio::test]
async fn disabled_background_keeps_auto_and_implicit_foreground_and_rejects_explicit_background() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({"enable_bgtask": false, "bgtask_auto_after_ms": 0, "bgtask_wake_delay_ms": 0}),
    )));
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("echo registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);

    let implicit = execute(
        &caller,
        vec![call("implicit", "echo", json!({"tag": "implicit"}))],
    )
    .await;
    assert!(!implicit[0].is_error, "{}", implicit[0].output);
    assert_eq!(implicit[0].output, "echo:implicit");

    let automatic = execute(
        &caller,
        vec![call(
            "auto",
            "echo",
            json!({
                "tag": "auto",
                "description": "auto job",
                "bgtask": {"mode": "auto"}
            }),
        )],
    )
    .await;
    assert!(!automatic[0].is_error, "{}", automatic[0].output);
    assert_eq!(automatic[0].output, "echo:auto");

    let foreground = execute(
        &caller,
        vec![call(
            "fg",
            "echo",
            json!({
                "tag": "fg",
                "description": "fg job",
                "bgtask": {"mode": "foreground"}
            }),
        )],
    )
    .await;
    assert!(!foreground[0].is_error, "{}", foreground[0].output);
    assert_eq!(foreground[0].output, "echo:fg");

    let explicit = execute(
        &caller,
        vec![call(
            "bg",
            "echo",
            json!({
                "tag": "bg",
                "description": "bg job",
                "bgtask": {"id": "blocked", "mode": "background"}
            }),
        )],
    )
    .await;
    assert!(explicit[0].is_error, "{}", explicit[0].output);
    assert!(
        explicit[0]
            .output
            .contains("background task execution is unavailable"),
        "{}",
        explicit[0].output
    );
    assert_eq!(mock.admissions(), 0);
    assert_eq!(mock.transfers(), 0);
    assert_eq!(echo.executions.load(Ordering::SeqCst), 3);

    // Without an owner as well, explicit Auto stays inline when the facility is disabled.
    let no_owner = common::caller(&root);
    let inline_auto = execute(
        &no_owner,
        vec![call(
            "auto-no-owner",
            "echo",
            json!({
                "tag": "no-owner",
                "description": "no owner auto",
                "bgtask": {"mode": "auto"}
            }),
        )],
    )
    .await;
    assert!(!inline_auto[0].is_error, "{}", inline_auto[0].output);
    assert_eq!(inline_auto[0].output, "echo:no-owner");
}

#[tokio::test]
async fn disabled_background_hot_reload_runs_auto_inline_and_preserves_admitted_tasks() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let (root, authority) = Scope::new_root_with_config_source(config_document(section_with(
        &workspace,
        json!({"bgtask_auto_after_ms": 0, "bgtask_wake_delay_ms": 0}),
    )));
    let echo = Arc::new(EchoTool::new("echo"));
    register_tool(&root, echo.clone()).expect("echo registration");
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    post_init(&extension, &root).await;
    let mut run = PinnedRun::start(&extension, &root, &authority);
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);
    let poll_gate = Arc::new(Notify::new());
    mock.hold_poll_until(Arc::clone(&poll_gate));

    let admitted = execute(
        &caller,
        vec![call(
            "admitted",
            "echo",
            json!({
                "tag": "admitted",
                "description": "admitted job",
                "bgtask": {"id": "admitted", "mode": "background"}
            }),
        )],
    )
    .await;
    assert!(!admitted[0].is_error, "{}", admitted[0].output);
    assert_eq!(mock.admissions(), 1);
    assert_eq!(mock.transfers(), 1);

    run.reload(config_document(section_with(
        &workspace,
        json!({"enable_bgtask": false, "bgtask_auto_after_ms": 0, "bgtask_wake_delay_ms": 0}),
    )))
    .await;

    poll_gate.notify_one();
    let job = mock.take_job("admitted").expect("admitted job");
    let real = job.await.expect("admitted job completion");
    assert!(!real.is_error, "{}", real.output);
    assert_eq!(real.output, "echo:admitted");

    let automatic = execute(
        &caller,
        vec![call(
            "auto",
            "echo",
            json!({
                "tag": "auto",
                "description": "auto job",
                "bgtask": {"mode": "auto"}
            }),
        )],
    )
    .await;
    assert!(!automatic[0].is_error, "{}", automatic[0].output);
    assert_eq!(automatic[0].output, "echo:auto");
    assert_eq!(mock.admissions(), 1);
    assert_eq!(mock.transfers(), 1);

    let explicit = execute(
        &caller,
        vec![call(
            "bg-after-reload",
            "echo",
            json!({
                "tag": "bg",
                "description": "bg job",
                "bgtask": {"mode": "background"}
            }),
        )],
    )
    .await;
    assert!(explicit[0].is_error, "{}", explicit[0].output);
    assert!(
        explicit[0]
            .output
            .contains("background task execution is unavailable"),
        "{}",
        explicit[0].output
    );
    assert_eq!(mock.admissions(), 1);
    assert_eq!(mock.transfers(), 1);
    assert_eq!(echo.executions.load(Ordering::SeqCst), 2);

    run.reload(config_document(section_with(
        &workspace,
        json!({"enable_bgtask": true, "bgtask_auto_after_ms": 0, "bgtask_wake_delay_ms": 0}),
    )))
    .await;
    let transferred = execute(
        &caller,
        vec![call(
            "auto-again",
            "echo",
            json!({
                "tag": "auto2",
                "description": "auto2 job",
                "bgtask": {"mode": "auto"}
            }),
        )],
    )
    .await;
    assert!(!transferred[0].is_error, "{}", transferred[0].output);
    assert_eq!(mock.admissions(), 2);
    assert_eq!(mock.transfers(), 2);
    poll_gate.notify_one();
    let job = mock.take_latest_job().expect("auto job");
    let real = job.await.expect("auto job completion");
    assert_eq!(real.output, "echo:auto2");
    run.stop().await;
}

#[tokio::test]
async fn disabled_background_rejects_bridge_outer_background_before_resolution() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({"enable_bgtask": false, "bgtask_auto_after_ms": 0, "bgtask_wake_delay_ms": 0}),
    )));
    let _extension = init(&root).await;
    let caller = caller_with_allowed(
        &root,
        Some(vec![
            DYNAMIC_TOOL_BRIDGE_NAME.to_string(),
            "overlay_echo".to_string(),
        ]),
    );
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);
    let target = Arc::new(EchoTool::new("overlay_echo"));
    install_overlay(&caller, target.clone());

    // Inner foreground/auto precedence never rescues an explicit outer background request.
    for (id, inner_mode) in [("inner-fg", "foreground"), ("inner-auto", "auto")] {
        let result = execute(
            &caller,
            vec![call(
                id,
                DYNAMIC_TOOL_BRIDGE_NAME,
                json!({
                    "name": "overlay_echo",
                    "arguments": {
                        "tag": "x",
                        "bgtask": {"mode": inner_mode}
                    },
                    "description": "outer background job",
                    "bgtask": {"id": "outer-bg", "mode": "background"}
                }),
            )],
        )
        .await;
        assert!(result[0].is_error, "{}", result[0].output);
        assert!(
            result[0]
                .output
                .contains("background task execution is unavailable"),
            "{}",
            result[0].output
        );
    }

    let inner_background = execute(
        &caller,
        vec![call(
            "inner-bg",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({
                "name": "overlay_echo",
                "arguments": {
                    "tag": "x",
                    "bgtask": {"mode": "background"}
                },
                "description": "outer auto job",
                "bgtask": {"mode": "auto"}
            }),
        )],
    )
    .await;
    assert!(inner_background[0].is_error, "{}", inner_background[0].output);
    assert!(
        inner_background[0]
            .output
            .contains("background task execution is unavailable"),
        "{}",
        inner_background[0].output
    );
    assert_eq!(target.executions.load(Ordering::SeqCst), 0);
    assert_eq!(mock.admissions(), 0);
    assert_eq!(mock.transfers(), 0);
}

#[tokio::test]
async fn disabled_dynamic_bridge_rejects_new_dispatch_and_reloads() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let (root, authority) = Scope::new_root_with_config_source(config_document(section_with(
        &workspace,
        json!({"enable_dynamic_tool": false}),
    )));
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    post_init(&extension, &root).await;
    let mut run = PinnedRun::start(&extension, &root, &authority);
    let caller = caller_with_allowed(
        &root,
        Some(vec![
            DYNAMIC_TOOL_BRIDGE_NAME.to_string(),
            "overlay_echo".to_string(),
        ]),
    );
    let target = Arc::new(EchoTool::new("overlay_echo"));
    install_overlay(&caller, target.clone());

    let disabled = execute(
        &caller,
        vec![call(
            "disabled",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({
                "name": "overlay_echo",
                "arguments": {"tag": "one"}
            }),
        )],
    )
    .await;
    assert!(disabled[0].is_error, "{}", disabled[0].output);
    assert!(disabled[0].output.contains("unknown tool"), "{}", disabled[0].output);
    assert_eq!(target.executions.load(Ordering::SeqCst), 0);

    run.reload(config_document(section_with(
        &workspace,
        json!({"enable_dynamic_tool": true}),
    )))
    .await;
    let enabled = execute(
        &caller,
        vec![call(
            "enabled",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({
                "name": "overlay_echo",
                "arguments": {"tag": "two"}
            }),
        )],
    )
    .await;
    assert!(!enabled[0].is_error, "{}", enabled[0].output);
    assert_eq!(enabled[0].output, "echo:two");
    assert_eq!(target.executions.load(Ordering::SeqCst), 1);

    run.reload(config_document(section_with(
        &workspace,
        json!({"enable_dynamic_tool": false}),
    )))
    .await;
    let disabled_again = execute(
        &caller,
        vec![call(
            "disabled-again",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({
                "name": "overlay_echo",
                "arguments": {"tag": "three"}
            }),
        )],
    )
    .await;
    assert!(disabled_again[0].is_error, "{}", disabled_again[0].output);
    assert!(disabled_again[0].output.contains("unknown tool"), "{}", disabled_again[0].output);
    assert_eq!(target.executions.load(Ordering::SeqCst), 1);
    run.stop().await;
}

#[tokio::test]
async fn child_registry_cannot_dispatch_canonical_bridge_after_canonical_disable() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let (root, authority) = Scope::new_root_with_config_source(config_document(section_with(
        &workspace,
        json!({"enable_dynamic_tool": true}),
    )));
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    post_init(&extension, &root).await;
    let mut run = PinnedRun::start(&extension, &root, &authority);
    let bridge = root
        .require_service::<ToolRegistry>()
        .expect("tool registry")
        .get(DYNAMIC_TOOL_BRIDGE_NAME)
        .expect("visible bridge handle");
    let shadow_registry = Arc::new(ToolRegistry::new());
    shadow_registry
        .register(bridge)
        .expect("retain canonical bridge in child registry");
    let caller = caller_with_allowed(
        &root,
        Some(vec![
            DYNAMIC_TOOL_BRIDGE_NAME.to_string(),
            "overlay_echo".to_string(),
        ]),
    );
    caller
        .register_service::<ToolRegistry>(shadow_registry)
        .expect("child registry service");
    let target = Arc::new(EchoTool::new("overlay_echo"));
    install_overlay(&caller, target.clone());

    run.reload(config_document(section_with(
        &workspace,
        json!({"enable_dynamic_tool": false}),
    )))
    .await;
    let result = execute(
        &caller,
        vec![call(
            "stale-bridge",
            DYNAMIC_TOOL_BRIDGE_NAME,
            json!({
                "name": "overlay_echo",
                "arguments": {"tag": "x"}
            }),
        )],
    )
    .await;
    assert!(result[0].is_error, "{}", result[0].output);
    assert!(result[0].output.contains("unknown tool"), "{}", result[0].output);
    assert_eq!(target.executions.load(Ordering::SeqCst), 0);
    run.stop().await;
}

const MIXED_AUTO_POLICY_ERROR: &str = "mixed auto_during_approval policies in tool batch: tools allowing Auto during user approval and tools opting out of it cannot run together; split the batch into separate batches that each use a single auto_during_approval policy";

#[derive(Clone)]
enum ApprovalClockPlan {
    ImmediateOk,
    ParkUntilRelease(Arc<Notify>),
    ApproveThenReturn,
    ApproveThenWait(Arc<Notify>),
    PreSleepThenApproveThenPark { pre_ms: u64 },
    TwoApprovalsThenWait {
        mid_gate: Arc<Notify>,
        release: Arc<Notify>,
    },
}

struct ApprovalClockTool {
    name: &'static str,
    auto_during: bool,
    executions: Arc<AtomicUsize>,
    plan: ApprovalClockPlan,
}

impl ApprovalClockTool {
    async fn await_one(&self, scope: &Scope, tag: &str, seq: u32) -> CoreResult<()> {
        let broker = scope
            .service::<ApprovalBroker>()
            .expect("approval broker service registered on root");
        let agent = scope
            .get_inherited(&keys::AGENT_CONTEXT)?
            .expect("agent context on invocation scope");
        let turn = scope
            .get_inherited(&keys::TURN_STATE)?
            .expect("turn state on invocation scope");
        let request = broker.request_scoped(
            scope,
            agent.session_id.clone(),
            agent.agent_id.clone(),
            turn.turn_id.clone(),
            format!("approval-{tag}-{seq}"),
            "private approval prompt detail",
            ApprovalOperation::McpTool {
                server_id: "bg-wait-test".to_string(),
                tool_name: self.name.to_string(),
                reference: format!("ref-{tag}-{seq}"),
                binding_version: 1,
            },
        );
        let tracker = ApprovalWaitTracker::from_scope(scope)
            .expect("executor binds per-invocation approval tracker on tool scope");
        assert!(
            tracker.is_pending(),
            "scoped broker enqueue must mark the invocation tracker pending"
        );
        match request.await {
            ApprovalDecision::Allow => Ok(()),
            other => Err(CoreError::External {
                extension: "bg-wait-test".to_string(),
                message: format!("unexpected approval outcome: {other:?}"),
            }),
        }
    }
}

#[async_trait]
impl Tool for ApprovalClockTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.name.to_string(),
            description: "test tool driving scoped approvals and gated work".to_string(),
            parameters: vec![ParameterSpec {
                name: "tag".to_string(),
                description: "test tag".to_string(),
                param_type: ParamType::String,
                required: false,
                default: Some(Value::String("default".to_string())),
            }],
            raw_json_schema: None,
        }
    }

    fn auto_during_approval(&self) -> bool {
        self.auto_during
    }

    async fn execute(
        &self,
        scope: &Scope,
        _workspace_policy: &rcode_protocol::WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        let tag = arguments
            .get("tag")
            .and_then(Value::as_str)
            .unwrap_or("default")
            .to_string();
        match &self.plan {
            ApprovalClockPlan::ImmediateOk => Ok(format!("done:{tag}")),
            ApprovalClockPlan::ParkUntilRelease(release) => {
                release.notified().await;
                Ok(format!("done:{tag}"))
            }
            ApprovalClockPlan::ApproveThenReturn => {
                self.await_one(scope, &tag, 1).await?;
                Ok(format!("done:{tag}"))
            }
            ApprovalClockPlan::ApproveThenWait(release) => {
                self.await_one(scope, &tag, 1).await?;
                release.notified().await;
                Ok(format!("done:{tag}"))
            }
            ApprovalClockPlan::PreSleepThenApproveThenPark { pre_ms } => {
                tokio::time::sleep(Duration::from_millis(*pre_ms)).await;
                self.await_one(scope, &tag, 1).await?;
                std::future::pending::<()>().await;
                Ok(String::new())
            }
            ApprovalClockPlan::TwoApprovalsThenWait { mid_gate, release } => {
                self.await_one(scope, &tag, 1).await?;
                mid_gate.notified().await;
                self.await_one(scope, &tag, 2).await?;
                release.notified().await;
                Ok(format!("done:{tag}"))
            }
        }
    }
}

fn approval_session_owner(root: &Scope) -> ApprovalOwner {
    root.require_service::<ApprovalBroker>()
        .expect("approval broker service")
        .subscribe_session(SessionId::new("session-1"))
        .expect("session approval owner")
}

async fn wait_until(label: &str, mut condition: impl FnMut() -> bool) {
    for _ in 0..600 {
        if condition() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(condition(), "timed out waiting for {label}");
}

async fn pending_request_for(owner: &ApprovalOwner, public_call_id: &str) -> ApprovalRequest {
    for _ in 0..600 {
        if let Some(request) = owner
            .snapshot()
            .into_iter()
            .find(|request| request.call_id == public_call_id)
        {
            return request;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    panic!(
        "approval request {public_call_id} did not become pending; snapshot: {:?}",
        owner.snapshot()
    );
}

fn spawn_batch(
    scope: &Scope,
    calls: Vec<ToolCallRequest>,
) -> tokio::task::JoinHandle<Vec<ToolCallResult>> {
    let scope = scope.clone();
    tokio::spawn(async move { execute(&scope, calls).await })
}

async fn join_batch(task: tokio::task::JoinHandle<Vec<ToolCallResult>>) -> Vec<ToolCallResult> {
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("batch completed within bound")
        .expect("batch task did not panic")
}

async fn join_job(job: tokio::task::JoinHandle<ToolCallResult>) -> ToolCallResult {
    tokio::time::timeout(Duration::from_secs(5), job)
        .await
        .expect("background job completed within bound")
        .expect("background job did not panic")
}

#[tokio::test]
async fn bg_wait_mixed_policy_batch_rejected_before_side_effects() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let opt_in = Arc::new(ApprovalClockTool {
        name: "pol_on",
        auto_during: true,
        executions: Arc::new(AtomicUsize::new(0)),
        plan: ApprovalClockPlan::ImmediateOk,
    });
    let opt_out = Arc::new(ApprovalClockTool {
        name: "pol_off",
        auto_during: false,
        executions: Arc::new(AtomicUsize::new(0)),
        plan: ApprovalClockPlan::ImmediateOk,
    });
    register_tool(&root, opt_in.clone()).expect("opt-in registration");
    register_tool(&root, opt_out.clone()).expect("opt-out registration");
    let before_count = Arc::new(AtomicUsize::new(0));
    let after_count = Arc::new(AtomicUsize::new(0));
    root.set_local(&BEFORE_COUNT, before_count.clone());
    root.set_local(&AFTER_COUNT, after_count.clone());
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, record_before)
        .expect("before hook");
    root.hooks()
        .register(&hooks::TOOL_AFTER_EXECUTE, 0, append_after)
        .expect("after hook");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);
    let owner = approval_session_owner(&root);
    let monitor = ToolApprovalBatchMonitor::new();
    caller.set_local(&keys::TOOL_APPROVAL_MONITOR, monitor.clone());
    let mut batch_events = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_BATCH_REQUESTED, ScopeFilter::All)
        .expect("batch event subscription");
    let mut call_events = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_STARTED, ScopeFilter::All)
        .expect("call event subscription");

    let results = execute(
        &caller,
        vec![
            call("mix-0", "pol_on", json!({"tag": "a"})),
            call("mix-1", "pol_off", json!({"tag": "b"})),
            call("mix-2", "pol_on", json!({"tag": "c"})),
        ],
    )
    .await;

    assert_eq!(results.len(), 3);
    for (result, (id, name)) in results
        .iter()
        .zip([("mix-0", "pol_on"), ("mix-1", "pol_off"), ("mix-2", "pol_on")])
    {
        assert_eq!(result.call_id, id);
        assert_eq!(result.name, name);
        assert!(result.is_error, "mixed rejection must be an error result");
        assert_eq!(result.output, MIXED_AUTO_POLICY_ERROR);
        assert!(!result.truncated);
        assert!(result.images.is_empty());
    }
    assert!(
        batch_events.recv().now_or_never().is_none(),
        "rejected batch must not publish TOOL_BATCH_REQUESTED"
    );
    assert!(
        call_events.recv().now_or_never().is_none(),
        "rejected batch must not publish TOOL_CALL_STARTED"
    );
    assert_eq!(before_count.load(Ordering::SeqCst), 0, "before hooks never run");
    assert_eq!(after_count.load(Ordering::SeqCst), 0, "after hooks never run");
    assert_eq!(opt_in.executions.load(Ordering::SeqCst), 0);
    assert_eq!(opt_out.executions.load(Ordering::SeqCst), 0);
    assert_eq!(mock.admissions(), 0, "no background admissions");
    assert_eq!(mock.transfers(), 0);
    assert!(owner.snapshot().is_empty(), "no approvals enqueued");
    assert_eq!(monitor.active_count(), 0, "no foreground voters leaked");

    // Homogeneous all-true and all-false batches on the same caller run unchanged.
    let on_results = execute(
        &caller,
        vec![
            call("on-1", "pol_on", json!({"tag": "one"})),
            call("on-2", "pol_on", json!({"tag": "two"})),
        ],
    )
    .await;
    assert_eq!(on_results[0].output, "done:one:after");
    assert_eq!(on_results[1].output, "done:two:after");
    let off_results = execute(
        &caller,
        vec![
            call("off-1", "pol_off", json!({"tag": "three"})),
            call("off-2", "pol_off", json!({"tag": "four"})),
        ],
    )
    .await;
    assert_eq!(off_results[0].output, "done:three:after");
    assert_eq!(off_results[1].output, "done:four:after");
    assert_eq!(opt_in.executions.load(Ordering::SeqCst), 2);
    assert_eq!(opt_out.executions.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn bg_wait_opt_out_homogeneous_batch_waits_in_parallel_and_restarts_auto() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({
            "bgtask_auto_after_ms": 700,
            "bgtask_wake_delay_ms": 5,
            "max_parallel_calls": 4
        }),
    )));
    let release_a = Arc::new(Notify::new());
    let release_b = Arc::new(Notify::new());
    register_tool(
        &root,
        Arc::new(ApprovalClockTool {
            name: "opt_a",
            auto_during: false,
            executions: Arc::new(AtomicUsize::new(0)),
            plan: ApprovalClockPlan::ApproveThenWait(release_a.clone()),
        }),
    )
    .expect("opt_a registration");
    register_tool(
        &root,
        Arc::new(ApprovalClockTool {
            name: "opt_b",
            auto_during: false,
            executions: Arc::new(AtomicUsize::new(0)),
            plan: ApprovalClockPlan::ApproveThenWait(release_b.clone()),
        }),
    )
    .expect("opt_b registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);
    let owner = approval_session_owner(&root);

    let batch_task = spawn_batch(
        &caller,
        vec![
            call(
                "opt-a-call",
                "opt_a",
                json!({
                    "tag": "opt-a",
                    "description": "opt A job",
                    "bgtask": {"mode": "auto", "id": "opt-a-task"}
                }),
            ),
            call(
                "opt-b-call",
                "opt_b",
                json!({
                    "tag": "opt-b",
                    "description": "opt B job",
                    "bgtask": {"mode": "auto", "id": "opt-b-task"}
                }),
            ),
        ],
    );

    let req_a = pending_request_for(&owner, "approval-opt-a-1").await;
    let req_b = pending_request_for(&owner, "approval-opt-b-1").await;
    assert_eq!(owner.snapshot().len(), 2, "both approvals pending concurrently");
    assert_eq!(mock.transfers(), 0);
    assert!(!batch_task.is_finished());

    // Well past the 700ms Auto threshold: opt-out suspends Auto during pending approval.
    tokio::time::sleep(Duration::from_millis(1_050)).await;
    assert_eq!(mock.transfers(), 0, "opt-out never transfers while approval pending");
    assert!(!batch_task.is_finished());

    // Only A clears its approval: A gets a fresh 700ms Auto interval while B stays suspended.
    owner.respond(&req_a.request_id, true, None).expect("allow A");
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(mock.transfers(), 0, "fresh Auto interval has not elapsed yet");
    wait_until("opt_a transfers after fresh Auto interval", || {
        mock.transfers() == 1
    })
    .await;
    assert_eq!(mock.transfers(), 1, "still-pending opt-out sibling does not transfer");
    assert_eq!(owner.snapshot().len(), 1);
    assert!(!batch_task.is_finished(), "batch waits for remaining foreground sibling");

    release_a.notify_one();
    let real_a = join_job(mock.take_job("opt-a-task").expect("transferred A job")).await;
    assert!(!real_a.is_error, "{}", real_a.output);
    assert_eq!(real_a.output, "done:opt-a");

    owner.respond(&req_b.request_id, true, None).expect("allow B");
    release_b.notify_one();
    let results = join_batch(batch_task).await;
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].call_id, "opt-a-call");
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(
        results[0].output,
        "Background task `opt-a-task` moved to background after Auto timeout elapsed: opt A job"
    );
    assert!(!results[0].output.contains("USER APPROVAL"));
    assert_eq!(results[1].call_id, "opt-b-call");
    assert!(!results[1].is_error, "{}", results[1].output);
    assert_eq!(results[1].output, "done:opt-b");
    assert_eq!(mock.transfers(), 1);
    assert_eq!(mock.admissions(), 2);
}

#[tokio::test]
async fn bg_wait_opt_out_restarts_full_auto_after_each_mid_call_approval() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({"bgtask_auto_after_ms": 600, "bgtask_wake_delay_ms": 5}),
    )));
    let mid_gate = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    register_tool(
        &root,
        Arc::new(ApprovalClockTool {
            name: "twice",
            auto_during: false,
            executions: Arc::new(AtomicUsize::new(0)),
            plan: ApprovalClockPlan::TwoApprovalsThenWait {
                mid_gate: mid_gate.clone(),
                release: release.clone(),
            },
        }),
    )
    .expect("twice registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);
    let owner = approval_session_owner(&root);

    let batch_task = spawn_batch(
        &caller,
        vec![call(
            "twice-call",
            "twice",
            json!({
                "tag": "twice",
                "description": "twice job",
                "bgtask": {"mode": "auto", "id": "twice-task"}
            }),
        )],
    );
    let req1 = pending_request_for(&owner, "approval-twice-1").await;
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert_eq!(mock.transfers(), 0, "Auto suspended during first approval");

    // First approval clears; before second starts, a fresh 600ms interval begins, then is
    // interrupted mid-flight by the second pending approval.
    owner.respond(&req1.request_id, true, None).expect("allow first");
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert!(owner.snapshot().is_empty(), "first approval interval closed");
    assert_eq!(mock.transfers(), 0);
    mid_gate.notify_one();
    let req2 = pending_request_for(&owner, "approval-twice-2").await;
    tokio::time::sleep(Duration::from_millis(800)).await;
    assert_eq!(
        mock.transfers(),
        0,
        "second approval suspends Auto and discards partial interval progress"
    );

    owner.respond(&req2.request_id, true, None).expect("allow second");
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert_eq!(mock.transfers(), 0, "fresh full interval after final approval");
    wait_until("transfers after full interval following final approval", || {
        mock.transfers() == 1
    })
    .await;
    assert_eq!(mock.transfers(), 1);
    assert_eq!(mock.admissions(), 1);

    let results = join_batch(batch_task).await;
    assert_eq!(results.len(), 1);
    assert_eq!(
        results[0].output,
        "Background task `twice-task` moved to background after Auto timeout elapsed: twice job"
    );
    assert!(!results[0].output.contains("USER APPROVAL"));

    release.notify_one();
    let real = join_job(mock.take_job("twice-task").expect("twice job")).await;
    assert!(!real.is_error, "{}", real.output);
    assert_eq!(real.output, "done:twice");
}

#[tokio::test]
async fn bg_wait_auto_while_approval_pending_receipt_and_lifetime() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({"bgtask_auto_after_ms": 150, "bgtask_wake_delay_ms": 5}),
    )));
    let release = Arc::new(Notify::new());
    register_tool(
        &root,
        Arc::new(ApprovalClockTool {
            name: "pend_tool",
            auto_during: true,
            executions: Arc::new(AtomicUsize::new(0)),
            plan: ApprovalClockPlan::ApproveThenWait(release.clone()),
        }),
    )
    .expect("pend_tool registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);
    let owner = approval_session_owner(&root);

    let batch_task = spawn_batch(
        &caller,
        vec![call(
            "pend-auto-call",
            "pend_tool",
            json!({
                "tag": "pend",
                "description": "waiting job",
                "bgtask": {"mode": "auto", "id": "pend-task"}
            }),
        )],
    );
    let req = pending_request_for(&owner, "approval-pend-1").await;
    assert_eq!(mock.transfers(), 0, "handoff happens at Auto threshold, not before");

    let results = join_batch(batch_task).await;
    assert_eq!(results.len(), 1);
    assert_eq!(results[0].call_id, "pend-auto-call");
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(
        results[0].output,
        "Background task `pend-task` moved to background: Auto timeout while waiting for user approval, not a stalled execution: waiting job"
    );
    assert!(!results[0].output.contains("started"));
    assert!(!results[0].output.to_lowercase().contains("retry"));
    assert!(!results[0].output.contains("private approval prompt detail"));
    assert_eq!(
        owner.snapshot().len(),
        1,
        "the exact pending approval future was handed off, not dropped or re-run"
    );
    assert_eq!(mock.transfers(), 1);

    owner.respond(&req.request_id, true, None).expect("allow pending");
    release.notify_one();
    let real = join_job(mock.take_job("pend-task").expect("pending job")).await;
    assert!(!real.is_error, "{}", real.output);
    assert_eq!(real.output, "done:pend");
    assert!(owner.snapshot().is_empty());
}

#[tokio::test]
async fn bg_wait_explicit_background_and_zero_delay_auto_never_claim_approval_pending() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({"bgtask_auto_after_ms": 0, "bgtask_wake_delay_ms": 5}),
    )));
    register_tool(
        &root,
        Arc::new(ApprovalClockTool {
            name: "exp_tool",
            auto_during: true,
            executions: Arc::new(AtomicUsize::new(0)),
            plan: ApprovalClockPlan::ApproveThenReturn,
        }),
    )
    .expect("exp_tool registration");
    register_tool(
        &root,
        Arc::new(ApprovalClockTool {
            name: "zero_tool",
            auto_during: true,
            executions: Arc::new(AtomicUsize::new(0)),
            plan: ApprovalClockPlan::ApproveThenReturn,
        }),
    )
    .expect("zero_tool registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);
    let owner = approval_session_owner(&root);

    let explicit = execute(
        &caller,
        vec![call(
            "explicit-call",
            "exp_tool",
            json!({
                "tag": "exp",
                "description": "explicit job",
                "bgtask": {"mode": "background", "id": "exp-task"}
            }),
        )],
    )
    .await;
    assert!(!explicit[0].is_error, "{}", explicit[0].output);
    assert_eq!(
        explicit[0].output,
        "Background task `exp-task` started (explicit background request): explicit job"
    );
    assert!(!explicit[0].output.contains("USER APPROVAL"));
    assert!(owner.snapshot().is_empty(), "explicit transfer precedes first tool poll");
    if let Some(job) = mock.take_job("exp-task") {
        job.abort();
    }

    let immediate = execute(
        &caller,
        vec![call(
            "immediate-call",
            "zero_tool",
            json!({
                "tag": "zero",
                "description": "zero job",
                "bgtask": {"mode": "auto", "id": "zero-task"}
            }),
        )],
    )
    .await;
    assert!(!immediate[0].is_error, "{}", immediate[0].output);
    assert_eq!(
        immediate[0].output,
        "Background task `zero-task` started (immediate Auto handoff, zero delay): zero job"
    );
    assert!(!immediate[0].output.contains("USER APPROVAL"));
    if let Some(job) = mock.take_job("zero-task") {
        job.abort();
    }
}

#[tokio::test]
async fn bg_wait_ordinary_auto_threshold_receipt_states_auto_timeout() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({"bgtask_auto_after_ms": 100, "bgtask_wake_delay_ms": 5}),
    )));
    let release = Arc::new(Notify::new());
    let ord = Arc::new(ApprovalClockTool {
        name: "ord_tool",
        auto_during: true,
        executions: Arc::new(AtomicUsize::new(0)),
        plan: ApprovalClockPlan::ParkUntilRelease(release.clone()),
    });
    register_tool(&root, ord.clone()).expect("ord_tool registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);
    let owner = approval_session_owner(&root);

    let results = execute(
        &caller,
        vec![call(
            "ord-call",
            "ord_tool",
            json!({
                "tag": "ord",
                "description": "ordinary job",
                "bgtask": {"mode": "auto", "id": "ord-task"}
            }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(
        results[0].output,
        "Background task `ord-task` moved to background after Auto timeout elapsed: ordinary job"
    );
    assert!(results[0].output.contains("Auto timeout"));
    assert!(!results[0].output.contains("started"));
    assert!(!results[0].output.contains("USER APPROVAL"));
    assert!(owner.snapshot().is_empty(), "no approval pending at threshold");

    release.notify_one();
    let real = join_job(mock.take_job("ord-task").expect("ord job")).await;
    assert!(!real.is_error, "{}", real.output);
    assert_eq!(real.output, "done:ord");
    assert_eq!(ord.executions.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn bg_wait_foreground_hard_timeout_pauses_and_resumes_remaining_budget() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({"default_timeout_ms": 1_200}),
    )));
    register_tool(
        &root,
        Arc::new(ApprovalClockTool {
            name: "hard_tool",
            auto_during: true,
            executions: Arc::new(AtomicUsize::new(0)),
            plan: ApprovalClockPlan::PreSleepThenApproveThenPark { pre_ms: 250 },
        }),
    )
    .expect("hard_tool registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);
    let owner = approval_session_owner(&root);

    let mut batch_task = spawn_batch(
        &caller,
        vec![call(
            "hard-call",
            "hard_tool",
            json!({"tag": "hard", "bgtask": {"mode": "foreground"}}),
        )],
    );
    let req = pending_request_for(&owner, "approval-hard-1").await;

    // Approval starts after ~250ms of active budget; hold pending for longer than the full
    // 1200ms budget. A non-paused deadline would already have timed out here.
    tokio::time::sleep(Duration::from_millis(1_400)).await;
    assert!(
        !batch_task.is_finished(),
        "pending approval time must be excluded from hard execution budget"
    );

    owner.respond(&req.request_id, true, None).expect("allow hard tool");
    // Remaining active budget is ~950ms (1200 - ~250), NOT reset to 1200ms and not expired.
    assert!(
        tokio::time::timeout(Duration::from_millis(450), &mut batch_task)
            .await
            .is_err(),
        "hard timeout must resume remaining budget, not fire immediately"
    );
    let results = tokio::time::timeout(Duration::from_millis(700), batch_task)
        .await
        .expect("resumed hard timeout fires after remaining budget, before a reset budget")
        .expect("batch task did not panic");
    assert_eq!(results.len(), 1);
    assert!(results[0].is_error, "expected hard timeout result");
    assert!(
        results[0].output.contains("timed out after 1200ms"),
        "{}",
        results[0].output
    );
    assert_eq!(mock.transfers(), 0, "foreground mode never transfers");
}

#[tokio::test]
async fn bg_wait_hard_timeout_pause_survives_auto_handoff_with_tracker() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({
            "default_timeout_ms": 1_200,
            "bgtask_auto_after_ms": 100,
            "bgtask_wake_delay_ms": 5
        }),
    )));
    register_tool(
        &root,
        Arc::new(ApprovalClockTool {
            name: "handoff_hard",
            auto_during: true,
            executions: Arc::new(AtomicUsize::new(0)),
            plan: ApprovalClockPlan::PreSleepThenApproveThenPark { pre_ms: 250 },
        }),
    )
    .expect("handoff_hard registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);
    let owner = approval_session_owner(&root);

    let batch_task = spawn_batch(
        &caller,
        vec![call(
            "handoff-hard-call",
            "handoff_hard",
            json!({
                "tag": "handoff",
                "description": "handoff job",
                "bgtask": {"mode": "auto", "id": "handoff-hard"}
            }),
        )],
    );
    // Transfers at ~100ms before approval starts (~250ms), while active work is still running.
    let results = join_batch(batch_task).await;
    assert_eq!(
        results[0].output,
        "Background task `handoff-hard` moved to background after Auto timeout elapsed: handoff job"
    );
    assert!(results[0].output.contains("Auto timeout"));
    assert!(!results[0].output.contains("USER APPROVAL"));

    let req = pending_request_for(&owner, "approval-handoff-1").await;
    let job = mock.take_job("handoff-hard").expect("handoff hard job");
    // Original 1200ms deadline passes during this window; remaining budget is paused in background.
    tokio::time::sleep(Duration::from_millis(1_400)).await;
    assert!(
        !job.is_finished(),
        "hard budget stays paused during approval after background handoff"
    );

    owner.respond(&req.request_id, true, None).expect("allow handoff");
    let real = tokio::time::timeout(Duration::from_millis(2_500), job)
        .await
        .expect("hard timeout resumes and fires after handoff")
        .expect("job did not panic");
    assert!(real.is_error, "expected timeout after resume");
    assert!(
        real.output.contains("timed out after 1200ms"),
        "{}",
        real.output
    );
    assert_eq!(mock.transfers(), 1);
}

#[tokio::test]
async fn bg_wait_concurrent_sibling_approval_isolation() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({"default_timeout_ms": 700, "max_parallel_calls": 4}),
    )));
    register_tool(
        &root,
        Arc::new(ApprovalClockTool {
            name: "sib_a",
            auto_during: true,
            executions: Arc::new(AtomicUsize::new(0)),
            plan: ApprovalClockPlan::ApproveThenReturn,
        }),
    )
    .expect("sib_a registration");
    let release_b = Arc::new(Notify::new());
    register_tool(
        &root,
        Arc::new(ApprovalClockTool {
            name: "sib_b",
            auto_during: true,
            executions: Arc::new(AtomicUsize::new(0)),
            plan: ApprovalClockPlan::ParkUntilRelease(release_b),
        }),
    )
    .expect("sib_b registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let owner = approval_session_owner(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("completion subscription");

    let batch_task = spawn_batch(
        &caller,
        vec![
            call(
                "sib-a-call",
                "sib_a",
                json!({"tag": "a", "bgtask": {"mode": "foreground"}}),
            ),
            call(
                "sib-b-call",
                "sib_b",
                json!({"tag": "b", "bgtask": {"mode": "foreground"}}),
            ),
        ],
    );
    let req_a = pending_request_for(&owner, "approval-a-1").await;

    // Sibling A is paused on approval; sibling B has no approval and must time out at ~700ms.
    tokio::time::sleep(Duration::from_millis(1_000)).await;
    assert!(!batch_task.is_finished(), "A remains paused on its pending approval");
    let mut b_completed: Option<(bool, String)> = None;
    let mut a_completed_early = false;
    loop {
        let next = completed.recv().now_or_never().flatten();
        let Some(event) = next else { break };
        let result = &event.payload.result;
        if result.call_id == "sib-b-call" {
            b_completed = Some((result.is_error, result.output.clone()));
        }
        if result.call_id == "sib-a-call" {
            a_completed_early = true;
        }
    }
    assert!(!a_completed_early, "sibling approval must not settle A early");
    let (b_is_error, b_output) =
        b_completed.expect("non-pending sibling B completes hard timeout on time");
    assert!(b_is_error, "{}", b_output);
    assert!(b_output.contains("timed out after 700ms"), "{}", b_output);

    owner.respond(&req_a.request_id, true, None).expect("allow sibling A");
    let results = join_batch(batch_task).await;
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].call_id, "sib-a-call");
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "done:a");
    assert_eq!(results[1].call_id, "sib-b-call");
    assert!(results[1].is_error);
    assert!(results[1].output.contains("timed out after 700ms"));
}

#[tokio::test]
async fn bg_wait_batch_monitor_tracks_only_active_foreground_voters() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({
            "bgtask_auto_after_ms": 1_500,
            "bgtask_wake_delay_ms": 5,
            "default_timeout_ms": 20_000,
            "max_parallel_calls": 4
        }),
    )));
    let release_a = Arc::new(Notify::new());
    let release_b = Arc::new(Notify::new());
    register_tool(
        &root,
        Arc::new(ApprovalClockTool {
            name: "mon_a",
            auto_during: true,
            executions: Arc::new(AtomicUsize::new(0)),
            plan: ApprovalClockPlan::ApproveThenWait(release_a.clone()),
        }),
    )
    .expect("mon_a registration");
    register_tool(
        &root,
        Arc::new(ApprovalClockTool {
            name: "mon_b",
            auto_during: true,
            executions: Arc::new(AtomicUsize::new(0)),
            plan: ApprovalClockPlan::ParkUntilRelease(release_b.clone()),
        }),
    )
    .expect("mon_b registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mock = Arc::new(MockOwner::new(root.clone()));
    install_owner(&caller, &mock);
    let owner = approval_session_owner(&root);
    let monitor = ToolApprovalBatchMonitor::new();
    caller.set_local(&keys::TOOL_APPROVAL_MONITOR, monitor.clone());

    let batch_task = spawn_batch(
        &caller,
        vec![
            call(
                "mon-a-call",
                "mon_a",
                json!({
                    "tag": "mon-a",
                    "description": "mon A",
                    "bgtask": {"mode": "auto", "id": "mon-a-task"}
                }),
            ),
            call(
                "mon-b-call",
                "mon_b",
                json!({"tag": "mon-b", "bgtask": {"mode": "foreground"}}),
            ),
        ],
    );
    let req_a = pending_request_for(&owner, "approval-mon-a-1").await;
    wait_until("both active foreground voters registered", || {
        monitor.active_count() == 2
    })
    .await;
    assert!(
        !monitor.is_paused(),
        "one non-pending active foreground voter prevents batch pause"
    );

    release_b.notify_one();
    wait_until("completed sibling removed from monitor", || {
        monitor.active_count() == 1
    })
    .await;
    assert!(
        monitor.is_paused(),
        "batch pauses once only remaining active foreground voter is pending"
    );

    wait_until("pending auto voter detaches at threshold", || {
        mock.transfers() == 1
    })
    .await;
    wait_until("detached voter removed from foreground monitor", || {
        monitor.active_count() == 0
    })
    .await;
    assert!(
        !monitor.is_paused(),
        "detached task with still-pending approval has no foreground vote"
    );
    assert_eq!(
        owner.snapshot().len(),
        1,
        "detached call's approval is still pending in the background"
    );

    let results = join_batch(batch_task).await;
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].call_id, "mon-a-call");
    assert_eq!(
        results[0].output,
        "Background task `mon-a-task` moved to background: Auto timeout while waiting for user approval, not a stalled execution: mon A"
    );
    assert_eq!(results[1].call_id, "mon-b-call");
    assert!(!results[1].is_error, "{}", results[1].output);
    assert_eq!(results[1].output, "done:mon-b");

    owner.respond(&req_a.request_id, true, None).expect("allow mon A");
    release_a.notify_one();
    let real = join_job(mock.take_job("mon-a-task").expect("mon A job")).await;
    assert!(!real.is_error, "{}", real.output);
    assert_eq!(real.output, "done:mon-a");
    assert_eq!(monitor.active_count(), 0, "background completion never re-votes");
}

const OWNERLESS_LOCAL_MARKER: StateKey<String> =
    StateKey::new("test.bg_wait.ownerless_local_marker");

struct OwnerlessProbeTool {
    caller_id: rcode_core::ScopeId,
    seen_scopes: Arc<Mutex<Vec<(String, rcode_core::ScopeId)>>>,
    finished: Arc<AtomicUsize>,
}

#[async_trait]
impl Tool for OwnerlessProbeTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "ownerless_probe".to_string(),
            description: "ownerless foreground scope and timer probe".to_string(),
            parameters: vec![ParameterSpec {
                name: "tag".to_string(),
                description: "probe tag".to_string(),
                param_type: ParamType::String,
                required: false,
                default: Some(Value::String("default".to_string())),
            }],
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        scope: &Scope,
        _workspace_policy: &rcode_protocol::WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        let tag = arguments
            .get("tag")
            .and_then(Value::as_str)
            .unwrap_or("default")
            .to_string();
        assert_ne!(
            scope.id(),
            self.caller_id,
            "ownerless foreground tool must run on its own invocation child, not the caller scope"
        );
        assert!(
            scope.lineage().contains(&self.caller_id),
            "invocation scope must descend from the caller scope"
        );
        assert!(
            scope.get_local(&OWNERLESS_LOCAL_MARKER)?.is_none(),
            "fresh invocation child must not inherit sibling-local state"
        );
        scope.set_local(&OWNERLESS_LOCAL_MARKER, tag.clone());
        self.seen_scopes.lock().unwrap().push((tag.clone(), scope.id()));

        let broker = scope
            .service::<ApprovalBroker>()
            .expect("approval broker service");
        let agent = scope
            .get_inherited(&keys::AGENT_CONTEXT)?
            .expect("agent context");
        let turn = scope
            .get_inherited(&keys::TURN_STATE)?
            .expect("turn state");
        let decision = broker.request_scoped(
            scope,
            agent.session_id.clone(),
            agent.agent_id.clone(),
            turn.turn_id.clone(),
            format!("approval-ownerless-{tag}"),
            "ownerless approval",
            ApprovalOperation::McpTool {
                server_id: "ownerless-test".to_string(),
                tool_name: "ownerless_probe".to_string(),
                reference: tag.clone(),
                binding_version: 1,
            },
        );
        let tracker = ApprovalWaitTracker::from_scope(scope)
            .expect("ownerless foreground child carries the invocation approval tracker");
        assert!(tracker.is_pending(), "scoped approval marks child tracker pending");

        match decision.await {
            ApprovalDecision::Allow => {
                assert_eq!(
                    scope.get_local(&OWNERLESS_LOCAL_MARKER)?.as_deref(),
                    Some(tag.as_str()),
                    "invocation scope identity and local state remain stable across approval wait"
                );
                self.finished.fetch_add(1, Ordering::SeqCst);
                Ok(format!("ownerless-done:{tag}"))
            }
            other => Err(CoreError::External {
                extension: "bg-wait-test".to_string(),
                message: format!("unexpected approval decision: {other:?}"),
            }),
        }
    }
}

#[tokio::test]
async fn bg_wait_ownerless_foreground_isolated_child_and_paused_hard_timeout() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({"default_timeout_ms": 800, "max_parallel_calls": 4}),
    )));
    let seen_scopes = Arc::new(Mutex::new(Vec::new()));
    let finished = Arc::new(AtomicUsize::new(0));
    let _extension = init(&root).await;
    let caller = caller(&root);
    register_tool(
        &caller,
        Arc::new(OwnerlessProbeTool {
            caller_id: caller.id(),
            seen_scopes: seen_scopes.clone(),
            finished: finished.clone(),
        }),
    )
    .expect("ownerless_probe registration");
    // Deliberately no BgTaskOwner installed anywhere: both calls take the direct non-managed
    // foreground path (one explicit foreground, one default mode resolving to plain foreground).
    assert!(
        caller.service::<dyn BgTaskOwner>().is_none(),
        "test precondition: ownerless caller scope"
    );
    let owner = approval_session_owner(&root);

    let batch_task = spawn_batch(
        &caller,
        vec![
            call(
                "own-a",
                "ownerless_probe",
                json!({"tag": "own-a", "bgtask": {"mode": "foreground"}}),
            ),
            call("own-b", "ownerless_probe", json!({"tag": "own-b"})),
        ],
    );
    let req_a = pending_request_for(&owner, "approval-ownerless-own-a").await;
    let req_b = pending_request_for(&owner, "approval-ownerless-own-b").await;
    assert_eq!(owner.snapshot().len(), 2, "both ownerless approvals pending concurrently");
    assert!(
        caller.get_local(&OWNERLESS_LOCAL_MARKER).unwrap().is_none(),
        "invocation-local state is never written onto the caller scope"
    );

    // Hold both approvals longer than the 800ms hard budget: without an owner the non-managed
    // hard timeout must still pause on pending approval.
    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert_eq!(finished.load(Ordering::SeqCst), 0);
    assert!(
        !batch_task.is_finished(),
        "ownerless foreground hard budget must pause during approval"
    );

    // Resuming A must neither unpause nor prematurely time out sibling B's independent clock.
    owner.respond(&req_a.request_id, true, None).expect("allow ownerless A");
    wait_until("ownerless A completes after approval", || {
        finished.load(Ordering::SeqCst) == 1
    })
    .await;
    assert!(!batch_task.is_finished(), "B stays paused until its own approval resolves");
    assert_eq!(finished.load(Ordering::SeqCst), 1);

    owner.respond(&req_b.request_id, true, None).expect("allow ownerless B");
    let results = join_batch(batch_task).await;
    assert_eq!(results.len(), 2);
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].call_id, "own-a");
    assert_eq!(results[0].output, "ownerless-done:own-a");
    assert!(!results[1].is_error, "{}", results[1].output);
    assert_eq!(results[1].call_id, "own-b");
    assert_eq!(results[1].output, "ownerless-done:own-b");

    let scopes = seen_scopes.lock().unwrap();
    assert_eq!(scopes.len(), 2);
    let id_a = scopes.iter().find(|(tag, _)| tag == "own-a").unwrap().1;
    let id_b = scopes.iter().find(|(tag, _)| tag == "own-b").unwrap().1;
    assert_ne!(id_a, caller.id());
    assert_ne!(id_b, caller.id());
    assert_ne!(id_a, id_b, "siblings receive distinct invocation ScopeIds");
    assert!(
        caller.get_local(&OWNERLESS_LOCAL_MARKER).unwrap().is_none(),
        "caller local state remains clean after ownerless foreground completion"
    );
}

struct ProviderSwapTool {
    auto_during: bool,
    output: &'static str,
    executions: Arc<AtomicUsize>,
}

#[async_trait]
impl Tool for ProviderSwapTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "swap_target".to_string(),
            description: "provider swap policy probe".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    fn auto_during_approval(&self) -> bool {
        self.auto_during
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &rcode_protocol::WorkspacePolicy,
        _arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        Ok(self.output.to_string())
    }
}

struct ProviderSwapFixture {
    registry: Arc<ToolRegistry>,
    token: ToolRegistration,
    replacement: Arc<dyn Tool>,
    swaps: usize,
}

const PROVIDER_SWAP_FIXTURE: StateKey<Arc<Mutex<ProviderSwapFixture>>> =
    StateKey::new("test.bg_wait.provider_swap_fixture");

fn swap_provider_after_preflight<'a>(
    scope: &'a Scope,
    payload: &'a mut rcode_protocol::ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    let fixture = if payload.call.id == "swap-first" {
        scope.get_inherited(&PROVIDER_SWAP_FIXTURE)
    } else {
        Ok(None)
    };
    Box::pin(async move {
        if let Some(fixture) = fixture? {
            let mut fixture = fixture.lock().unwrap();
            if fixture.swaps == 0 {
                let next_token = fixture
                    .registry
                    .replace(&fixture.token.clone(), fixture.replacement.clone())?;
                fixture.token = next_token;
                fixture.swaps += 1;
            }
        }
        Ok(HookOutcome::Continue)
    })
}

fn rewrite_call_name_to_dst<'a>(
    _scope: &'a Scope,
    payload: &'a mut rcode_protocol::ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.call.name = "rename_dst".to_string();
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn bg_wait_preflight_pins_provider_when_hook_swaps_it_before_dispatch() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({"max_parallel_calls": 1}),
    )));
    let true_executions = Arc::new(AtomicUsize::new(0));
    let false_executions = Arc::new(AtomicUsize::new(0));
    let original: Arc<dyn Tool> = Arc::new(ProviderSwapTool {
        auto_during: true,
        output: "pinned-true",
        executions: true_executions.clone(),
    });
    let replacement: Arc<dyn Tool> = Arc::new(ProviderSwapTool {
        auto_during: false,
        output: "swapped-false",
        executions: false_executions.clone(),
    });
    let registry = common::registry(&root);
    let token = registry
        .register_dynamic(original)
        .expect("dynamic provider registration");
    let fixture = Arc::new(Mutex::new(ProviderSwapFixture {
        registry: registry.clone(),
        token,
        replacement,
        swaps: 0,
    }));
    root.set_local(&PROVIDER_SWAP_FIXTURE, fixture.clone());
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, swap_provider_after_preflight)
        .expect("provider swap before hook");
    let _extension = init(&root).await;
    let caller = caller(&root);

    // Preflight sees the original policy=true provider for BOTH calls. `max_parallel_calls: 1`
    // then runs call 0's hook before call 1 resolves/dispatches, swapping the live registry
    // entry for `swap_target` to the policy=false provider in between.
    let results = execute(
        &caller,
        vec![
            call("swap-first", "swap_target", json!({})),
            call("swap-second", "swap_target", json!({})),
        ],
    )
    .await;

    assert_eq!(fixture.lock().unwrap().swaps, 1, "hook replaced provider between preflight and dispatch");
    let live = registry.get("swap_target").expect("live registry provider");
    assert!(
        !live.auto_during_approval() && Arc::ptr_eq(&live, &fixture.lock().unwrap().replacement),
        "live registry entry at post-swap dispatch is the policy=false replacement"
    );

    // Neither call is mixed-rejected and both execute the preflight-pinned policy=true provider.
    assert_eq!(results.len(), 2);
    for (result, expected_id) in results.iter().zip(["swap-first", "swap-second"]) {
        assert_eq!(result.call_id, expected_id);
        assert!(!result.is_error, "{}", result.output);
        assert_eq!(result.output, "pinned-true");
        assert_ne!(result.output, MIXED_AUTO_POLICY_ERROR);
    }
    assert_eq!(true_executions.load(Ordering::SeqCst), 2, "pinned original provider ran once per call");
    assert_eq!(
        false_executions.load(Ordering::SeqCst),
        0,
        "swapped-in policy=false provider must never execute in this batch"
    );
}

#[tokio::test]
async fn bg_wait_before_hook_name_rewrite_cannot_switch_frozen_provider() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let src = Arc::new(EchoTool::new("rename_src"));
    let dst = Arc::new(EchoTool::new("rename_dst"));
    register_tool(&root, src.clone()).expect("rename_src registration");
    register_tool(&root, dst.clone()).expect("rename_dst registration");
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, rewrite_call_name_to_dst)
        .expect("name rewrite hook");
    let _extension = init(&root).await;
    let caller = caller(&root);

    let results = execute(
        &caller,
        vec![call("rename-call", "rename_src", json!({"tag": "kept"}))],
    )
    .await;
    assert_eq!(results.len(), 1);
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "echo:kept");
    assert_eq!(src.executions.load(Ordering::SeqCst), 1);
    assert_eq!(dst.executions.load(Ordering::SeqCst), 0);
}

struct LateAbsentTool {
    executions: Arc<AtomicUsize>,
}

#[async_trait]
impl Tool for LateAbsentTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "late_tool".to_string(),
            description: "tool registered mid-batch after being absent at preflight".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    fn auto_during_approval(&self) -> bool {
        false
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &rcode_protocol::WorkspacePolicy,
        _arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        Ok("late-ran".to_string())
    }
}

const LATE_TOOL_EXECUTIONS: StateKey<Arc<AtomicUsize>> =
    StateKey::new("test.bg_wait.late_tool_executions");

fn register_late_tool_in_first_hook<'a>(
    scope: &'a Scope,
    payload: &'a mut rcode_protocol::ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    let registry = scope.service::<ToolRegistry>();
    let executions = if payload.call.id == "present-call" {
        scope.get_inherited(&LATE_TOOL_EXECUTIONS)
    } else {
        Ok(None)
    };
    Box::pin(async move {
        if let (Some(registry), Some(executions)) = (registry, executions?) {
            if registry.get("late_tool").is_none() {
                registry.register(Arc::new(LateAbsentTool { executions }))?;
            }
        }
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn bg_wait_initially_absent_member_registered_by_first_hook_never_runs() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({"max_parallel_calls": 1}),
    )));
    let present = Arc::new(ApprovalClockTool {
        name: "present_true",
        auto_during: true,
        executions: Arc::new(AtomicUsize::new(0)),
        plan: ApprovalClockPlan::ImmediateOk,
    });
    register_tool(&root, present.clone()).expect("present_true registration");
    let late_executions = Arc::new(AtomicUsize::new(0));
    root.set_local(&LATE_TOOL_EXECUTIONS, late_executions.clone());
    root.hooks()
        .register(
            &hooks::TOOL_BEFORE_EXECUTE,
            0,
            register_late_tool_in_first_hook,
        )
        .expect("late registration hook");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let registry = common::registry(&root);
    assert!(
        registry.get("late_tool").is_none(),
        "precondition: second member's tool is absent at batch preflight"
    );

    let results = execute(
        &caller,
        vec![
            call("present-call", "present_true", json!({"tag": "ok"})),
            call("late-call", "late_tool", json!({})),
        ],
    )
    .await;

    // Hook really ran and introduced a policy=false provider under the previously absent name.
    assert_eq!(present.executions.load(Ordering::SeqCst), 1);
    let registered = registry
        .get("late_tool")
        .expect("first hook registered the previously absent tool");
    assert!(!registered.auto_during_approval());

    // The initially absent preflight member must NOT freshly resolve and execute that unchecked
    // provider; it stays rejected (unknown tool at preflight) while admitted call 0 succeeds.
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].call_id, "present-call");
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "done:ok");
    assert_eq!(results[1].call_id, "late-call");
    assert!(results[1].is_error, "initially absent member must not succeed");
    assert_eq!(results[1].output, "unknown tool 'late_tool'");
    assert_eq!(
        late_executions.load(Ordering::SeqCst),
        0,
        "late-registered unchecked provider must never execute"
    );
}
