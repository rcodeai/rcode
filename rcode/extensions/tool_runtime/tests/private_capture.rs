//! `PROTO-API-16` private tool result capture behavior through the public executor.
//!
//! CTR-INV-07: deterministic fixtures; each test owns its private scope and workspace.

mod common;

use async_trait::async_trait;
use common::{
    call, caller, caller_with_policy, config_document, execute, init, policy, post_init,
    register_tool, section, section_with, LongOutputTool, PinnedRun,
};
use rcode_core::{BoxFuture, CoreError, CoreResult, HookOutcome, Scope, ScopeFilter, StateKey};
use rcode_protocol::{
    hooks, keys, topics, AgentId, BgTaskAck, BgTaskAdmission, BgTaskDelay, BgTaskId,
    BgTaskInvocation, BgTaskOwner, BgTaskSnapshot, BgTaskStatus, BgTaskStopOutcome,
    BgTaskSummary, BgTaskWaitOutcome, BgTaskWaitRequest, BgTaskWork, PrivateResultAccess,
    PrivateToolResult, SessionId, Tool, ToolCallRequest, ToolCallResult, ToolDefinition,
    ToolExecutor, ToolPresentation, ToolPresentationHandle, ToolPresentationOwner,
    ToolResultHookPayload, TurnId, WorkspacePolicy, BGTASK_RECORD_VERSION,
};
use serde_json::{json, Map, Value};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::Notify;

const SEEN_OUTPUTS: StateKey<Arc<Mutex<Vec<String>>>> =
    StateKey::new("test.private_capture.seen_outputs");

#[derive(Default)]
struct MockGrant {
    captures: Mutex<Vec<(String, String, bool)>>,
    next: AtomicUsize,
    fail: AtomicBool,
}

impl MockGrant {
    fn captures(&self) -> Vec<(String, String, bool)> {
        self.captures.lock().unwrap().clone()
    }

    fn failing() -> Arc<Self> {
        let grant = Arc::new(Self::default());
        grant.fail.store(true, Ordering::SeqCst);
        grant
    }
}

#[async_trait]
impl PrivateResultAccess for MockGrant {
    async fn capture(
        &self,
        _scope: &Scope,
        tool: &str,
        text: String,
        complete: bool,
    ) -> CoreResult<String> {
        if self.fail.load(Ordering::SeqCst) {
            return Err(CoreError::External {
                extension: "test-private-results".to_string(),
                message: "capture unavailable".to_string(),
            });
        }
        let id = format!("amber-river-{}", self.next.fetch_add(1, Ordering::SeqCst));
        self.captures
            .lock()
            .unwrap()
            .push((tool.to_string(), text, complete));
        Ok(id)
    }

    async fn recall(&self, _scope: &Scope, _id: &str) -> CoreResult<PrivateToolResult> {
        Err(CoreError::External {
            extension: "test-private-results".to_string(),
            message: "recall not used".to_string(),
        })
    }
}

struct ForegroundOwner;

#[async_trait]
impl BgTaskOwner for ForegroundOwner {
    fn delay(&self, duration: Duration) -> BgTaskDelay {
        Box::pin(tokio::time::sleep(duration))
    }

    fn admit(
        &self,
        _caller_scope: &Scope,
        _invocation: &BgTaskInvocation,
    ) -> CoreResult<BgTaskAdmission> {
        Err(CoreError::External {
            extension: "test-owner".to_string(),
            message: "admission not used".to_string(),
        })
    }

    fn abandon_pending(&self, _admission: &BgTaskAdmission) {}

    fn transfer(
        &self,
        _admission: BgTaskAdmission,
        _invocation: BgTaskInvocation,
        _work: BgTaskWork,
    ) -> CoreResult<BgTaskAck> {
        Err(CoreError::External {
            extension: "test-owner".to_string(),
            message: "transfer not used".to_string(),
        })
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

struct ReportingOwner {
    lifetime: Scope,
    budget: usize,
    supervised_grant: Option<Arc<MockGrant>>,
    next: AtomicUsize,
    job: Mutex<Option<tokio::task::JoinHandle<ToolCallResult>>>,
}

impl ReportingOwner {
    fn new(lifetime: Scope, budget: usize) -> Arc<Self> {
        Arc::new(Self {
            lifetime,
            budget,
            supervised_grant: None,
            next: AtomicUsize::new(1),
            job: Mutex::new(None),
        })
    }

    fn with_supervised_grant(
        lifetime: Scope,
        budget: usize,
        supervised_grant: Arc<MockGrant>,
    ) -> Arc<Self> {
        Arc::new(Self {
            lifetime,
            budget,
            supervised_grant: Some(supervised_grant),
            next: AtomicUsize::new(1),
            job: Mutex::new(None),
        })
    }

    async fn finish(&self) -> ToolCallResult {
        let handle = self.job.lock().unwrap().take().expect("transferred job");
        handle.await.expect("job join")
    }
}

#[async_trait]
impl BgTaskOwner for ReportingOwner {
    fn delay(&self, duration: Duration) -> BgTaskDelay {
        Box::pin(tokio::time::sleep(duration))
    }

    fn admit(
        &self,
        caller_scope: &Scope,
        invocation: &BgTaskInvocation,
    ) -> CoreResult<BgTaskAdmission> {
        let task_id = BgTaskId::new(format!(
            "task-{}",
            self.next.fetch_add(1, Ordering::SeqCst)
        ));
        let scope = caller_scope.fork_supervised(&self.lifetime)?;
        scope.set_local(&keys::BGTASK_CURRENT_TASK, task_id.clone());
        if let Some(grant) = &self.supervised_grant {
            let access: Arc<dyn PrivateResultAccess> = grant.clone();
            scope.set_local(&keys::PRIVATE_RESULTS, access);
        }
        Ok(BgTaskAdmission::new(
            task_id,
            invocation.origin()?,
            scope,
        ))
    }

    fn abandon_pending(&self, _admission: &BgTaskAdmission) {}

    fn transfer(
        &self,
        admission: BgTaskAdmission,
        invocation: BgTaskInvocation,
        work: BgTaskWork,
    ) -> CoreResult<BgTaskAck> {
        let origin = invocation.origin()?;
        let ack = BgTaskAck {
            version: BGTASK_RECORD_VERSION,
            task_id: admission.task_id.clone(),
            description: invocation.options.description.clone(),
            policy: invocation.options.policy,
            origin,
        };
        ack.validate()?;
        let delivery_scope = admission.scope.clone();
        let (future, delivery) = work.into_parts(delivery_scope.clone());
        let budget = self.budget;
        let handle = tokio::spawn(async move {
            let result = future.await;
            match delivery {
                Some(delivery) => delivery(delivery_scope, result, Some(budget)).await,
                None => result,
            }
        });
        *self.job.lock().unwrap() = Some(handle);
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

fn record_after<'a>(
    scope: &'a Scope,
    payload: &'a mut ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        if let Some(seen) = scope.get_inherited(&SEEN_OUTPUTS)? {
            seen.lock().unwrap().push(payload.result.output.clone());
        }
        Ok(HookOutcome::Continue)
    })
}

fn rewrite_after<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.result.output.push_str(":rewritten");
        Ok(HookOutcome::Continue)
    })
}

fn clear_truncated_after<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.result.truncated = false;
        Ok(HookOutcome::Continue)
    })
}

fn rewrite_before<'a>(
    _scope: &'a Scope,
    payload: &'a mut rcode_protocol::ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload
            .call
            .arguments
            .insert("unit".to_string(), json!("z"));
        Ok(HookOutcome::Continue)
    })
}

struct AutoInlineOwner {
    lifetime: Scope,
    supervised_grant: Arc<MockGrant>,
    next: AtomicUsize,
}

impl AutoInlineOwner {
    fn new(lifetime: Scope, supervised_grant: Arc<MockGrant>) -> Arc<Self> {
        Arc::new(Self {
            lifetime,
            supervised_grant,
            next: AtomicUsize::new(1),
        })
    }
}

#[async_trait]
impl BgTaskOwner for AutoInlineOwner {
    fn delay(&self, duration: Duration) -> BgTaskDelay {
        Box::pin(tokio::time::sleep(duration))
    }

    fn admit(
        &self,
        caller_scope: &Scope,
        invocation: &BgTaskInvocation,
    ) -> CoreResult<BgTaskAdmission> {
        let task_id = BgTaskId::new(format!(
            "task-{}",
            self.next.fetch_add(1, Ordering::SeqCst)
        ));
        let scope = caller_scope.fork_supervised(&self.lifetime)?;
        scope.set_local(&keys::BGTASK_CURRENT_TASK, task_id.clone());
        let access: Arc<dyn PrivateResultAccess> = self.supervised_grant.clone();
        scope.set_local(&keys::PRIVATE_RESULTS, access);
        Ok(BgTaskAdmission::new(
            task_id,
            invocation.origin()?,
            scope,
        ))
    }

    fn abandon_pending(&self, _admission: &BgTaskAdmission) {}

    fn transfer(
        &self,
        _admission: BgTaskAdmission,
        _invocation: BgTaskInvocation,
        _work: BgTaskWork,
    ) -> CoreResult<BgTaskAck> {
        Err(CoreError::External {
            extension: "test-owner".to_string(),
            message: "auto inline work completed without transfer".to_string(),
        })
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

fn enrolled_owner(call: &ToolCallRequest) -> (ToolPresentationOwner, ToolPresentationHandle) {
    let owner = ToolPresentationOwner::new_enrolled(ToolPresentation::running(
        SessionId::new("session-1"),
        AgentId::new("agent-1"),
        TurnId::new("turn-1"),
        "exec-enrolled-1".to_string(),
        None,
        false,
        call,
    ));
    let handle = owner.handle();
    (owner, handle)
}

async fn execute_enrolled(
    scope: &Scope,
    handle: ToolPresentationHandle,
    call: ToolCallRequest,
) -> Vec<ToolCallResult> {
    let executor = scope
        .require_service::<dyn ToolExecutor>()
        .expect("tool executor service");
    executor
        .execute_batch_presented(scope, "batch-enrolled".to_string(), vec![call], vec![handle])
        .await
        .expect("presented batch")
}

fn long_workspace() -> (TempDir, std::path::PathBuf, Scope) {
    long_workspace_with(json!({}))
}

fn long_workspace_with(overrides: Value) -> (TempDir, std::path::PathBuf, Scope) {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(&workspace, overrides)));
    register_tool(&root, Arc::new(LongOutputTool)).expect("long output tool");
    (temp, workspace, root)
}

struct GatedLongTool {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

#[async_trait]
impl Tool for GatedLongTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "gated_long".to_string(),
            description: "block until released then emit long output".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        _arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok("g".repeat(6_000))
    }
}

#[tokio::test]
async fn disabled_capture_keeps_ordinary_truncation_and_ordinary_files() {
    let (_temp, workspace, root) = long_workspace_with(json!({
        "enable_result_capture": false,
    }));
    std::fs::write(workspace.join("ordinary.txt"), "ordinary-file-payload")
        .expect("ordinary file fixture");
    let grant = Arc::new(MockGrant::default());
    let _extension = init(&root).await;
    let caller = caller(&root);
    let grant_handle: Arc<dyn PrivateResultAccess> = grant.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, grant_handle);

    let results = execute(
        &caller,
        vec![call("off", "long_output", json!({"unit": "x", "size": 6000}))],
    )
    .await;
    let result = &results[0];
    assert!(!result.is_error, "{}", result.output);
    assert!(result.truncated);
    assert_eq!(result.output, "x".repeat(4096));
    assert!(!result.output.contains("artifact"));
    assert!(grant.captures().is_empty());

    let read = execute(
        &caller,
        vec![call("read", "read", json!({"path": "ordinary.txt"}))],
    )
    .await;
    assert!(!read[0].is_error, "{}", read[0].output);
    assert!(
        read[0].output.contains("ordinary-file-payload"),
        "{}",
        read[0].output
    );
    assert!(grant.captures().is_empty());
}

#[tokio::test]
async fn capture_hot_reload_toggles_future_invocations_and_keeps_inflight_semantics() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let (root, authority) = Scope::new_root_with_config_source(config_document(
        section_with(&workspace, json!({"enable_result_capture": true})),
    ));
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    register_tool(&root, Arc::new(LongOutputTool)).expect("long output tool");
    register_tool(
        &root,
        Arc::new(GatedLongTool {
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        }),
    )
    .expect("gated tool");
    let grant = Arc::new(MockGrant::default());
    let extension = init(&root).await;
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    post_init(&extension, &root).await;
    let mut run = PinnedRun::start(&extension, &root, &authority);
    let caller = caller(&root);
    let grant_handle: Arc<dyn PrivateResultAccess> = grant.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, grant_handle);

    // An in-flight invocation sampled capture enabled before the reload off keeps its semantics.
    let inflight_scope = caller.clone();
    let task = tokio::spawn(async move {
        execute(&inflight_scope, vec![call("inflight", "gated_long", json!({}))]).await
    });
    entered.notified().await;
    run.reload(config_document(section_with(
        &workspace,
        json!({"enable_result_capture": false}),
    )))
    .await;
    release.notify_one();
    let results = task.await.expect("inflight join");
    let result = &results[0];
    assert!(!result.is_error, "{}", result.output);
    assert!(result.truncated);
    assert!(
        result
            .output
            .starts_with("artifact://amber-river-0 (tool: gated_long; completeness: complete)"),
        "{}",
        &result.output[..result.output.len().min(140)]
    );
    assert_eq!(grant.captures().len(), 1);

    // Future invocations after the committed reload use ordinary truncation only.
    let after = execute(
        &caller,
        vec![call("after", "long_output", json!({"unit": "y", "size": 6000}))],
    )
    .await;
    assert!(after[0].truncated);
    assert_eq!(after[0].output, "y".repeat(4096));
    assert!(!after[0].output.contains("artifact"));
    assert_eq!(grant.captures().len(), 1);

    // Re-enabling capture leaves retained preimages untouched and captures new results.
    run.reload(config_document(section_with(
        &workspace,
        json!({"enable_result_capture": true}),
    )))
    .await;
    let resumed = execute(
        &caller,
        vec![call("resumed", "long_output", json!({"unit": "z", "size": 6000}))],
    )
    .await;
    assert!(
        resumed[0]
            .output
            .starts_with("artifact://amber-river-1 (tool: long_output; completeness: complete)"),
        "{}",
        &resumed[0].output[..resumed[0].output.len().min(140)]
    );
    assert_eq!(grant.captures().len(), 2);
    run.stop().await;
}

#[tokio::test]
async fn capture_stays_enabled_when_result_read_is_disabled() {
    let (_temp, _workspace, root) = long_workspace_with(json!({
        "enable_result_read": false,
    }));
    let grant = Arc::new(MockGrant::default());
    let _extension = init(&root).await;
    let caller = caller(&root);
    let grant_handle: Arc<dyn PrivateResultAccess> = grant.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, grant_handle);

    let results = execute(
        &caller,
        vec![call("capture", "long_output", json!({"unit": "x", "size": 6000}))],
    )
    .await;
    let result = &results[0];
    assert!(!result.is_error, "{}", result.output);
    assert!(result.truncated);
    assert!(
        result
            .output
            .starts_with("artifact://amber-river-0 (tool: long_output; completeness: complete)"),
        "{}",
        &result.output[..result.output.len().min(140)]
    );
    let captures = grant.captures();
    assert_eq!(captures.len(), 1);
    assert_eq!(captures[0].1, "x".repeat(6000));
}

#[tokio::test]
async fn foreground_cap_captures_full_text_and_keeps_hook_visibility() {
    let (_temp, _workspace, root) = long_workspace();
    let seen = Arc::new(Mutex::new(Vec::new()));
    root.set_local(&SEEN_OUTPUTS, Arc::clone(&seen));
    root.hooks()
        .register(&hooks::TOOL_AFTER_EXECUTE, 0, record_after)
        .expect("after hook");
    let grant = Arc::new(MockGrant::default());
    let _extension = init(&root).await;
    let caller = caller(&root);
    let grant_handle: Arc<dyn PrivateResultAccess> = grant.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, grant_handle);

    let results = execute(
        &caller,
        vec![call("cap", "long_output", json!({"unit": "x", "size": 6000}))],
    )
    .await;
    let result = &results[0];
    assert!(!result.is_error, "{}", result.output);
    assert!(result.truncated);
    assert!(result.output.len() <= 4096, "output exceeded ceiling");
    assert!(
        result.output.starts_with("artifact://amber-river-0 (tool: long_output; completeness: complete)"),
        "missing reference prefix: {}",
        &result.output[..result.output.len().min(140)]
    );
    let captures = grant.captures();
    assert_eq!(captures.len(), 1);
    assert_eq!(captures[0].0, "long_output");
    assert_eq!(captures[0].1, "x".repeat(6000));
    assert!(captures[0].2);

    // Hooks observe the ordinary capped result, never the private reference prefix.
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0], "x".repeat(4096));
    assert!(!seen[0].contains("artifact://"));
}

#[tokio::test]
async fn unchanged_hook_output_keeps_truncation_in_foreground_and_managed_paths() {
    let (_temp, workspace, root) = long_workspace();
    root.hooks()
        .register(&hooks::TOOL_AFTER_EXECUTE, 0, clear_truncated_after)
        .expect("after hook");
    let _extension = init(&root).await;
    let foreground = caller_with_policy(&root, policy(Vec::new(), workspace.clone(), 5_000, 256));
    let managed = caller_with_policy(&root, policy(Vec::new(), workspace, 5_000, 256));
    let service: Arc<dyn BgTaskOwner> = Arc::new(ForegroundOwner);
    managed.register_service::<dyn BgTaskOwner>(service).expect("owner service");

    for (scope, arguments) in [
        (&foreground, json!({"unit": "界", "size": 300})),
        (&managed, json!({"unit": "界", "size": 300, "bgtask": {"mode": "foreground"}})),
    ] {
        let results = execute(scope, vec![call("cap", "long_output", arguments)]).await;
        assert!(!results[0].is_error);
        assert!(results[0].truncated);
        assert_eq!(results[0].output, "界".repeat(256));
    }
}

#[tokio::test]
async fn rewritten_results_discard_preimages_and_publish_nothing() {
    let (_temp, _workspace, root) = long_workspace();
    root.hooks()
        .register(&hooks::TOOL_AFTER_EXECUTE, 0, rewrite_after)
        .expect("after hook");
    let grant = Arc::new(MockGrant::default());
    let _extension = init(&root).await;
    let caller = caller(&root);
    let grant_handle: Arc<dyn PrivateResultAccess> = grant.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, grant_handle);

    let results = execute(
        &caller,
        vec![call("rewrite", "long_output", json!({"unit": "x", "size": 6000}))],
    )
    .await;
    assert!(grant.captures().is_empty());
    assert!(!results[0].output.contains("artifact://"));
}

#[tokio::test]
async fn before_hook_rewrites_discard_preimages() {
    let (_temp, _workspace, root) = long_workspace();
    root.hooks()
        .register(&hooks::TOOL_BEFORE_EXECUTE, 0, rewrite_before)
        .expect("before hook");
    let grant = Arc::new(MockGrant::default());
    let _extension = init(&root).await;
    let caller = caller(&root);
    let grant_handle: Arc<dyn PrivateResultAccess> = grant.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, grant_handle);

    let results = execute(
        &caller,
        vec![call("before", "long_output", json!({"unit": "x", "size": 6000}))],
    )
    .await;
    assert!(grant.captures().is_empty());
    assert!(!results[0].output.contains("artifact://"));
}

#[tokio::test]
async fn missing_grant_preserves_ordinary_truncation_behavior() {
    let (_temp, _workspace, root) = long_workspace();
    let _extension = init(&root).await;
    let caller = caller(&root);

    let results = execute(
        &caller,
        vec![call("missing", "long_output", json!({"unit": "x", "size": 6000}))],
    )
    .await;
    assert_eq!(results[0].output, "x".repeat(4096));
    assert!(results[0].truncated);
    assert!(!results[0].is_error);
}

#[tokio::test]
async fn capture_failure_is_marked_unavailable_without_fake_reference() {
    let (_temp, _workspace, root) = long_workspace();
    let grant = MockGrant::failing();
    let _extension = init(&root).await;
    let caller = caller(&root);
    let grant_handle: Arc<dyn PrivateResultAccess> = grant.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, grant_handle);

    let results = execute(
        &caller,
        vec![call("fail", "long_output", json!({"unit": "x", "size": 6000}))],
    )
    .await;
    let result = &results[0];
    assert!(!result.is_error);
    assert!(result.truncated);
    assert!(result.output.len() <= 4096);
    assert!(
        result.output.starts_with("artifact capture unavailable (tool: long_output)"),
        "{}",
        &result.output[..result.output.len().min(120)]
    );
    assert!(!result.output.contains("artifact://"));
}

#[tokio::test]
async fn file_read_results_never_publish_private_references() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    std::fs::write(workspace.join("big.txt"), "a".repeat(10_000)).expect("fixture file");
    let root = Scope::new_root(config_document(section(&workspace)));
    let grant = Arc::new(MockGrant::default());
    let _extension = init(&root).await;
    let caller = caller(&root);
    let grant_handle: Arc<dyn PrivateResultAccess> = grant.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, grant_handle);

    let results = execute(&caller, vec![call("read", "read", json!({"path": "big.txt"}))]).await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(grant.captures().is_empty());
    assert!(!results[0].output.contains("artifact://"));
}

#[tokio::test]
async fn managed_foreground_under_tool_cap_returns_result_directly() {
    let (_temp, workspace, root) = long_workspace();
    let grant = Arc::new(MockGrant::default());
    let _extension = init(&root).await;
    let caller = caller_with_policy(&root, policy(Vec::new(), workspace, 5_000, 30_000));
    let service: Arc<dyn BgTaskOwner> = Arc::new(ForegroundOwner);
    caller
        .register_service::<dyn BgTaskOwner>(service)
        .expect("owner service");
    let grant_handle: Arc<dyn PrivateResultAccess> = grant.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, grant_handle);

    let results = execute(
        &caller,
        vec![call(
            "managed",
            "long_output",
            json!({"unit": "y", "size": 20_000, "bgtask": {"mode": "foreground"}}),
        )],
    )
    .await;
    let result = &results[0];
    assert!(!result.is_error, "{}", result.output);
    assert!(!result.truncated);
    assert_eq!(result.output, "y".repeat(20_000));
    assert!(grant.captures().is_empty());
}

#[tokio::test]
async fn managed_foreground_cap_truncation_publishes_after_delivery() {
    let (_temp, workspace, root) = long_workspace();
    let grant = Arc::new(MockGrant::default());
    let _extension = init(&root).await;
    let caller = caller_with_policy(&root, policy(Vec::new(), workspace, 5_000, 4_096));
    let service: Arc<dyn BgTaskOwner> = Arc::new(ForegroundOwner);
    caller
        .register_service::<dyn BgTaskOwner>(service)
        .expect("owner service");
    let grant_handle: Arc<dyn PrivateResultAccess> = grant.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, grant_handle);

    let results = execute(
        &caller,
        vec![call(
            "managed",
            "long_output",
            json!({"unit": "y", "size": 6_000, "bgtask": {"mode": "foreground"}}),
        )],
    )
    .await;
    let result = &results[0];
    assert!(!result.is_error, "{}", result.output);
    assert!(result.truncated);
    assert!(result.output.len() <= 4_096);
    assert!(
        result
            .output
            .starts_with("artifact://amber-river-0 (tool: long_output; completeness: complete)"),
        "missing managed reference prefix"
    );
    let captures = grant.captures();
    assert_eq!(captures.len(), 1);
    assert_eq!(captures[0].1, "y".repeat(6_000));
    assert!(captures[0].2);
}

#[tokio::test]
async fn managed_report_budget_below_output_publishes_under_tool_cap() {
    let (_temp, workspace, root) = long_workspace();
    let grant = Arc::new(MockGrant::default());
    let _extension = init(&root).await;
    let owner = ReportingOwner::new(root.clone(), 16_000);
    let caller = caller_with_policy(&root, policy(Vec::new(), workspace, 5_000, 30_000));
    let service: Arc<dyn BgTaskOwner> = owner.clone();
    caller
        .register_service::<dyn BgTaskOwner>(service)
        .expect("owner service");
    let grant_handle: Arc<dyn PrivateResultAccess> = grant.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, grant_handle);

    let _ack = execute(
        &caller,
        vec![call(
            "managed",
            "long_output",
            json!({"unit": "y", "size": 20_000, "bgtask": {"mode": "background"}}),
        )],
    )
    .await;
    let result = owner.finish().await;
    assert!(!result.is_error, "{}", result.output);
    assert!(result.truncated);
    assert!(result.output.len() <= 16_000);
    assert!(
        result
            .output
            .starts_with("artifact://amber-river-0 (tool: long_output; completeness: complete)"),
        "missing transferred report reference prefix"
    );
    let captures = grant.captures();
    assert_eq!(captures.len(), 1);
    assert_eq!(captures[0].1, "y".repeat(20_000));
    assert!(captures[0].2);
}

#[tokio::test]
async fn managed_report_byte_limit_captures_multibyte_output_under_scalar_cap() {
    let (_temp, workspace, root) = long_workspace();
    let grant = Arc::new(MockGrant::default());
    let _extension = init(&root).await;
    let owner = ReportingOwner::new(root.clone(), 256);
    let caller = caller_with_policy(&root, policy(Vec::new(), workspace, 5_000, 300));
    let service: Arc<dyn BgTaskOwner> = owner.clone();
    caller.register_service::<dyn BgTaskOwner>(service).expect("owner service");
    let grant_handle: Arc<dyn PrivateResultAccess> = grant.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, grant_handle);

    let _ack = execute(
        &caller,
        vec![call("managed", "long_output", json!({
            "unit": "界", "size": 200, "bgtask": {"mode": "background"}
        }))],
    ).await;
    let result = owner.finish().await;
    let prefix = "artifact://amber-river-0 (tool: long_output; completeness: complete)\n";
    assert!(!result.is_error);
    assert!(result.truncated);
    assert!(result.output.len() <= 256);
    assert!(result.output.chars().count() <= 300);
    assert_eq!(result.output, format!("{}{}", prefix, "界".repeat((256 - prefix.len()) / 3)));
    let captures = grant.captures();
    assert_eq!(captures.len(), 1);
    assert_eq!(captures[0].1, "界".repeat(200));
    assert!(captures[0].2);
}

#[tokio::test]
async fn managed_report_budget_fitting_output_publishes_nothing() {
    let (_temp, workspace, root) = long_workspace();
    let grant = Arc::new(MockGrant::default());
    let _extension = init(&root).await;
    let owner = ReportingOwner::new(root.clone(), 30_000);
    let caller = caller_with_policy(&root, policy(Vec::new(), workspace, 5_000, 30_000));
    let service: Arc<dyn BgTaskOwner> = owner.clone();
    caller
        .register_service::<dyn BgTaskOwner>(service)
        .expect("owner service");
    let grant_handle: Arc<dyn PrivateResultAccess> = grant.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, grant_handle);

    let _ack = execute(
        &caller,
        vec![call(
            "managed",
            "long_output",
            json!({"unit": "y", "size": 20_000, "bgtask": {"mode": "background"}}),
        )],
    )
    .await;
    let result = owner.finish().await;
    assert!(!result.is_error, "{}", result.output);
    assert!(!result.truncated);
    assert_eq!(result.output, "y".repeat(20_000));
    assert!(grant.captures().is_empty());
}

#[tokio::test]
async fn enrolled_foreground_capture_stages_without_locator_until_delivery() {
    let (_temp, _workspace, root) = long_workspace();
    let grant = Arc::new(MockGrant::default());
    let _extension = init(&root).await;
    let caller = caller(&root);
    let grant_handle: Arc<dyn PrivateResultAccess> = grant.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, grant_handle);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("completion subscription");
    let request = call(
        "enrolled-fg",
        "long_output",
        json!({"unit": "x", "size": 6000}),
    );
    let (owner, handle) = enrolled_owner(&request);

    let results = execute_enrolled(&caller, handle, request).await;
    let raw = results[0].clone();
    assert!(!raw.is_error, "{}", raw.output);
    assert!(raw.truncated);
    assert!(raw.output.len() <= 4096);
    assert!(!raw.output.contains("artifact://"), "premature locator: {}", raw.output);
    assert!(grant.captures().is_empty(), "capture published before acceptance");
    let event = completed.recv().await.expect("completion telemetry");
    assert_eq!(event.payload.result.call_id, "enrolled-fg");
    assert!(!event.payload.result.output.contains("artifact://"));

    let action = owner.take_delivery().expect("staged inline delivery");
    let delivered = action(raw.clone()).await;
    assert_eq!(delivered.call_id, raw.call_id);
    assert_eq!(delivered.name, raw.name);
    assert!(delivered.truncated);
    assert!(delivered.output.len() <= 4096);
    assert!(
        delivered
            .output
            .starts_with("artifact://amber-river-0 (tool: long_output; completeness: complete)"),
        "missing delivered locator: {}",
        &delivered.output[..delivered.output.len().min(140)]
    );
    let captures = grant.captures();
    assert_eq!(captures.len(), 1);
    assert_eq!(captures[0].1, "x".repeat(6000));
    assert!(captures[0].2);
}

#[tokio::test]
async fn enrolled_under_cap_stages_no_delivery_and_keeps_raw_output() {
    let (_temp, _workspace, root) = long_workspace();
    let grant = Arc::new(MockGrant::default());
    let _extension = init(&root).await;
    let caller = caller(&root);
    let grant_handle: Arc<dyn PrivateResultAccess> = grant.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, grant_handle);
    let request = call(
        "enrolled-small",
        "long_output",
        json!({"unit": "s", "size": 1000}),
    );
    let (owner, handle) = enrolled_owner(&request);

    let results = execute_enrolled(&caller, handle, request).await;
    assert_eq!(results[0].output, "s".repeat(1000));
    assert!(!results[0].truncated);
    assert!(
        owner.take_delivery().is_none(),
        "under-cap enrolled results do not need a delivery action"
    );
    assert!(grant.captures().is_empty());
}

#[tokio::test]
async fn rejected_inline_delivery_discards_preimage_without_publication() {
    let (_temp, _workspace, root) = long_workspace();
    let grant = Arc::new(MockGrant::default());
    let _extension = init(&root).await;
    let caller = caller(&root);
    let grant_handle: Arc<dyn PrivateResultAccess> = grant.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, grant_handle);
    let request = call(
        "enrolled-rejected",
        "long_output",
        json!({"unit": "r", "size": 6000}),
    );
    let (owner, handle) = enrolled_owner(&request);
    handle.discard_extra();

    let results = execute_enrolled(&caller, handle, request).await;
    let raw = &results[0];
    assert!(!raw.is_error, "{}", raw.output);
    assert!(raw.truncated);
    assert!(raw.output.len() <= 4096);
    assert!(!raw.output.contains("artifact://"));
    assert!(owner.take_delivery().is_none());
    assert!(
        grant.captures().is_empty(),
        "rejected delivery must not publish a capture"
    );
}

#[tokio::test]
async fn enrolled_managed_foreground_capture_stages_without_locator_until_delivery() {
    let (_temp, workspace, root) = long_workspace();
    let grant = Arc::new(MockGrant::default());
    let _extension = init(&root).await;
    let caller = caller_with_policy(&root, policy(Vec::new(), workspace, 5_000, 4_096));
    let service: Arc<dyn BgTaskOwner> = Arc::new(ForegroundOwner);
    caller
        .register_service::<dyn BgTaskOwner>(service)
        .expect("owner service");
    let grant_handle: Arc<dyn PrivateResultAccess> = grant.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, grant_handle);
    let request = call(
        "enrolled-managed",
        "long_output",
        json!({"unit": "y", "size": 6000, "bgtask": {"mode": "foreground"}}),
    );
    let (owner, handle) = enrolled_owner(&request);

    let results = execute_enrolled(&caller, handle, request).await;
    let raw = results[0].clone();
    assert!(!raw.is_error, "{}", raw.output);
    assert!(raw.truncated);
    assert!(!raw.output.contains("artifact://"), "premature locator: {}", raw.output);
    assert!(grant.captures().is_empty(), "capture published before acceptance");

    let action = owner.take_delivery().expect("staged inline delivery");
    let delivered = action(raw.clone()).await;
    assert!(delivered.truncated);
    assert!(
        delivered
            .output
            .starts_with("artifact://amber-river-0 (tool: long_output; completeness: complete)"),
        "missing managed delivered locator"
    );
    let captures = grant.captures();
    assert_eq!(captures.len(), 1);
    assert_eq!(captures[0].1, "y".repeat(6000));
    assert!(captures[0].2);
}

#[tokio::test]
async fn enrolled_auto_inline_capture_uses_original_caller_grant() {
    let (_temp, workspace, root) = long_workspace();
    let ordinary = Arc::new(MockGrant::default());
    let supervised = Arc::new(MockGrant::default());
    let _extension = init(&root).await;
    let caller = caller_with_policy(&root, policy(Vec::new(), workspace, 5_000, 4_096));
    let owner = AutoInlineOwner::new(root.clone(), supervised.clone());
    let service: Arc<dyn BgTaskOwner> = owner;
    caller
        .register_service::<dyn BgTaskOwner>(service)
        .expect("owner service");
    let ordinary_handle: Arc<dyn PrivateResultAccess> = ordinary.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, ordinary_handle);
    let request = call(
        "enrolled-auto",
        "long_output",
        json!({"unit": "z", "size": 6000, "bgtask": {"mode": "auto"}}),
    );
    let (presentation_owner, handle) = enrolled_owner(&request);

    let results = execute_enrolled(&caller, handle, request).await;
    let raw = results[0].clone();
    assert!(!raw.is_error, "{}", raw.output);
    assert!(raw.truncated);
    assert!(!raw.output.contains("artifact://"), "premature locator: {}", raw.output);
    assert!(ordinary.captures().is_empty());
    assert!(supervised.captures().is_empty());

    let action = presentation_owner
        .take_delivery()
        .expect("staged auto-inline delivery");
    let delivered = action(raw).await;
    assert!(
        delivered
            .output
            .starts_with("artifact://amber-river-0 (tool: long_output; completeness: complete)"),
        "missing auto-inline delivered locator"
    );
    let captures = ordinary.captures();
    assert_eq!(captures.len(), 1);
    assert_eq!(captures[0].1, "z".repeat(6000));
    assert!(captures[0].2);
    assert!(
        supervised.captures().is_empty(),
        "inline capture must not use the supervised admission grant"
    );
}

#[tokio::test]
async fn transferred_capture_uses_supervised_scope_grant_not_caller_shadow() {
    let (_temp, workspace, root) = long_workspace();
    let ordinary = Arc::new(MockGrant::default());
    let supervised = Arc::new(MockGrant::default());
    let _extension = init(&root).await;
    let owner = ReportingOwner::with_supervised_grant(root.clone(), 16_000, supervised.clone());
    let caller = caller_with_policy(&root, policy(Vec::new(), workspace, 5_000, 30_000));
    let service: Arc<dyn BgTaskOwner> = owner.clone();
    caller
        .register_service::<dyn BgTaskOwner>(service)
        .expect("owner service");
    let ordinary_handle: Arc<dyn PrivateResultAccess> = ordinary.clone();
    caller.set_local(&keys::PRIVATE_RESULTS, ordinary_handle);

    let _ack = execute(
        &caller,
        vec![call(
            "managed",
            "long_output",
            json!({"unit": "y", "size": 20_000, "bgtask": {"mode": "background"}}),
        )],
    )
    .await;
    let result = owner.finish().await;
    assert!(!result.is_error, "{}", result.output);
    assert!(result.truncated);
    assert!(
        result
            .output
            .starts_with("artifact://amber-river-0 (tool: long_output; completeness: complete)"),
        "missing transferred supervised reference prefix"
    );
    assert!(
        ordinary.captures().is_empty(),
        "transferred capture must not use the shadowed caller grant"
    );
    let captures = supervised.captures();
    assert_eq!(captures.len(), 1);
    assert_eq!(captures[0].1, "y".repeat(20_000));
    assert!(captures[0].2);
}
