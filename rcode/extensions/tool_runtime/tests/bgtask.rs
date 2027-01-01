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
    hooks, keys, topics, BgTaskAck, BgTaskAdmission, BgTaskDelay, BgTaskId, BgTaskInvocation,
    BgTaskOwner, BgTaskSnapshot, BgTaskStatus, BgTaskStopOutcome, BgTaskSummary,
    BgTaskWaitOutcome, BgTaskWaitRequest, BgTaskWork, ParamType, ParameterSpec, SubagentSpawner,
    Tool, ToolCallRequest, ToolCallResult, ToolDefinition, ToolExecutor, ToolOverlay,
    ToolPresentation, ToolPresentationHints, ToolPresentationHandle, ToolPresentationOwner,
    ToolPresentationStatus, ToolRegistry, ToolResultDisplay, BACKGROUND_TASK_ARGUMENT,
    BGTASK_RECORD_VERSION, DYNAMIC_TOOL_BRIDGE_NAME,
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
        "Background task `resume-task` started: resume job"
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
        "Background task `task-bg` started: long job"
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
    assert!(
        results[0].output.starts_with("Background task `hinted-"),
        "{}",
        results[0].output
    );
    assert!(
        results[0].output.ends_with("started: Custom summary"),
        "{}",
        results[0].output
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
    assert!(fallback[0]
        .output
        .ends_with("started: echo"));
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
        "Background task `extra-task` started: extra job"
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
    assert!(
        results[0].output.ends_with("started: Top phrase"),
        "{}",
        results[0].output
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
    assert!(
        results[0].output.ends_with("started: Custom summary"),
        "{}",
        results[0].output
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
        "Background task `desc-task` started: Original background job"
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
