//! `TOOL-API-01` / `TOOL-API-04`: reserved background-task management built-ins, missing-owner
//! behavior, human-readable definitions/output, wait request construction, allowlists, and real
//! `Engine` lifecycle registration.
//!
//! CTR-INV-07: isolated scopes, mock owner, unique temp dirs, and deterministic outcomes.

mod common;

use async_trait::async_trait;
use common::{
    call, caller, caller_with_allowed, config_document, execute, init, init_only, post_init,
    section, section_with, workspace_policy, EchoTool,
};
use rcode_core::{
    BoxFuture, CoreError, CoreResult, EngineBuilder, EventReceiver, HookOutcome, Scope, ScopeFilter,
};
use rcode_protocol::{
    accepted_bgtask_wait_report_execution_ids, hooks, keys, topics, AgentContextState, AgentId,
    BgTaskAdmission, BgTaskAck,
    BgTaskDelay, BgTaskId, BgTaskInvocation, BgTaskOrigin, BgTaskOwner, BgTaskPolicy,
    BgTaskSnapshot, BgTaskStatus, BgTaskStopOutcome, BgTaskSummary, BgTaskWaitMode,
    BgTaskWaitOutcome, BgTaskWaitReceipt, BgTaskWaitRequest, BgTaskWork, DialogMessage,
    SessionId, ToolCallRequest, ToolCallResult, ToolPresentation, ToolPresentationOwner,
    ToolExecuteHookPayload, ToolPresentationStatus, ToolRegistry, ToolResultDisplay,
    ToolResultHookPayload, TurnId,
    publish_bgtask_wait_receipt, tool_json_schema,
};
use serde_json::json;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;

const MANAGEMENT_TOOLS: [&str; 4] = [
    "bgtask_get",
    "bgtask_list",
    "bgtask_stop",
    "bgtask_wait",
];

fn workspace(temp: &TempDir) -> std::path::PathBuf {
    let path = temp.path().join("workspace");
    std::fs::create_dir(&path).expect("workspace dir");
    path
}

fn origin_for(task_id: &str) -> BgTaskOrigin {
    BgTaskOrigin {
        session_id: SessionId::new("session-1"),
        agent_id: AgentId::new("agent-1"),
        turn_id: TurnId::new("turn-1"),
        execution_id: format!("execution-{task_id}"),
        call_id: format!("call-{task_id}"),
        tool_name: "shell".to_string(),
        is_root: true,
        parent_execution_id: None,
    }
}

fn caller_agent_id(scope: &Scope) -> String {
    scope
        .get_inherited::<AgentContextState>(&keys::AGENT_CONTEXT)
        .expect("agent context state")
        .expect("agent context")
        .agent_id
        .0
}

fn summary(
    task_id: &str,
    description: &str,
    policy: BgTaskPolicy,
    status: BgTaskStatus,
    started_at_ms: u64,
    finished_at_ms: Option<u64>,
) -> BgTaskSummary {
    BgTaskSummary {
        task_id: BgTaskId::new(task_id),
        description: description.to_string(),
        policy,
        status,
        origin: origin_for(task_id),
        started_at_ms,
        finished_at_ms,
    }
}

fn snapshot(
    task_id: &str,
    description: &str,
    policy: BgTaskPolicy,
    status: BgTaskStatus,
    started_at_ms: u64,
    finished_at_ms: Option<u64>,
    result: Option<(&str, bool, bool)>,
) -> BgTaskSnapshot {
    BgTaskSnapshot {
        task_id: BgTaskId::new(task_id),
        description: description.to_string(),
        policy,
        status,
        origin: origin_for(task_id),
        started_at_ms,
        finished_at_ms,
        result: result.map(|(output, is_error, truncated)| ToolCallResult {
            call_id: format!("call-{task_id}"),
            name: "shell".to_string(),
            output: output.to_string(),
            is_error,
            truncated,
            images: Vec::new(),
        }),
    }
}

#[derive(Default)]
struct WaitReceiptObservations {
    released: AtomicUsize,
    committed: AtomicUsize,
}

#[derive(Default)]
struct MockState {
    summaries: Vec<BgTaskSummary>,
    snapshots: HashMap<String, BgTaskSnapshot>,
    wait_outcome: Option<BgTaskWaitOutcome>,
    peer_summaries: Vec<BgTaskSummary>,
    peer_snapshots: HashMap<String, BgTaskSnapshot>,
    peer_wait_outcome: Option<BgTaskWaitOutcome>,
    publish_receipts_for_peers: bool,
    wait_receipt_observations: Option<Arc<WaitReceiptObservations>>,
    list_calls: usize,
    list_targets: Vec<Option<String>>,
    get_ids: Vec<String>,
    get_targets: Vec<Option<String>>,
    stop_ids: Vec<String>,
    wait_requests: Vec<BgTaskWaitRequest>,
    wait_targets: Vec<Option<String>>,
    admitted: Vec<BgTaskId>,
    abandoned: Vec<BgTaskId>,
    next_pending: u64,
}

struct ManagementOwner {
    state: Mutex<MockState>,
}

impl ManagementOwner {
    fn new() -> Self {
        Self {
            state: Mutex::new(MockState::default()),
        }
    }

    fn set_summaries(&self, summaries: Vec<BgTaskSummary>) {
        self.state.lock().unwrap().summaries = summaries;
    }

    fn insert_snapshot(&self, snapshot: BgTaskSnapshot) {
        self.state
            .lock()
            .unwrap()
            .snapshots
            .insert(snapshot.task_id.as_str().to_string(), snapshot);
    }

    fn set_wait_outcome(&self, outcome: BgTaskWaitOutcome) {
        self.state.lock().unwrap().wait_outcome = Some(outcome);
    }

    fn set_peer_summaries(&self, summaries: Vec<BgTaskSummary>) {
        self.state.lock().unwrap().peer_summaries = summaries;
    }

    fn insert_peer_snapshot(&self, snapshot: BgTaskSnapshot) {
        self.state
            .lock()
            .unwrap()
            .peer_snapshots
            .insert(snapshot.task_id.as_str().to_string(), snapshot);
    }

    fn set_peer_wait_outcome(&self, outcome: BgTaskWaitOutcome) {
        self.state.lock().unwrap().peer_wait_outcome = Some(outcome);
    }

    fn publish_receipts_for_peers(&self) {
        self.state.lock().unwrap().publish_receipts_for_peers = true;
    }

    fn enable_wait_receipts(&self) -> Arc<WaitReceiptObservations> {
        let observations = Arc::new(WaitReceiptObservations::default());
        self.state.lock().unwrap().wait_receipt_observations = Some(Arc::clone(&observations));
        observations
    }

    fn list_calls(&self) -> usize {
        self.state.lock().unwrap().list_calls
    }

    fn list_targets(&self) -> Vec<Option<String>> {
        self.state.lock().unwrap().list_targets.clone()
    }

    fn get_ids(&self) -> Vec<String> {
        self.state.lock().unwrap().get_ids.clone()
    }

    fn get_targets(&self) -> Vec<Option<String>> {
        self.state.lock().unwrap().get_targets.clone()
    }

    fn stop_ids(&self) -> Vec<String> {
        self.state.lock().unwrap().stop_ids.clone()
    }

    fn wait_requests(&self) -> Vec<BgTaskWaitRequest> {
        self.state.lock().unwrap().wait_requests.clone()
    }

    fn wait_targets(&self) -> Vec<Option<String>> {
        self.state.lock().unwrap().wait_targets.clone()
    }

    fn admitted_count(&self) -> usize {
        self.state.lock().unwrap().admitted.len()
    }

    fn abandoned_count(&self) -> usize {
        self.state.lock().unwrap().abandoned.len()
    }
}

#[async_trait]
impl BgTaskOwner for ManagementOwner {
    fn delay(&self, _duration: Duration) -> BgTaskDelay {
        Box::pin(std::future::pending::<()>())
    }

    fn admit(
        &self,
        caller_scope: &Scope,
        invocation: &BgTaskInvocation,
    ) -> CoreResult<BgTaskAdmission> {
        let origin = invocation.origin()?;
        let mut state = self.state.lock().unwrap();
        state.next_pending += 1;
        let task_id = BgTaskId::new(format!("pending-{}", state.next_pending));
        state.admitted.push(task_id.clone());
        let scope = caller_scope.fork();
        Ok(BgTaskAdmission::new(task_id, origin, scope))
    }

    fn abandon_pending(&self, admission: &BgTaskAdmission) {
        self.state
            .lock()
            .unwrap()
            .abandoned
            .push(admission.task_id.clone());
    }

    fn transfer(
        &self,
        _admission: BgTaskAdmission,
        _invocation: BgTaskInvocation,
        _work: BgTaskWork,
    ) -> CoreResult<BgTaskAck> {
        Err(CoreError::External {
            extension: "test-bgtask-management".to_string(),
            message: "unexpected transfer".to_string(),
        })
    }

    async fn state(
        &self,
        _caller_scope: &Scope,
        task_id: &BgTaskId,
    ) -> CoreResult<Option<BgTaskStatus>> {
        Ok(self
            .state
            .lock()
            .unwrap()
            .snapshots
            .get(task_id.as_str())
            .map(|snapshot| snapshot.status))
    }

    async fn list(&self, caller_scope: &Scope) -> CoreResult<Vec<BgTaskSummary>> {
        self.list_for(caller_scope, None).await
    }

    async fn list_for(
        &self,
        caller_scope: &Scope,
        agent_id: Option<&AgentId>,
    ) -> CoreResult<Vec<BgTaskSummary>> {
        let target = agent_id.map(|id| id.0.clone());
        let own = caller_agent_id(caller_scope);
        let peer = target.as_deref().is_some_and(|id| id != own.as_str());
        let mut state = self.state.lock().unwrap();
        state.list_calls += 1;
        state.list_targets.push(target);
        if peer {
            Ok(state.peer_summaries.clone())
        } else {
            Ok(state.summaries.clone())
        }
    }

    async fn get(
        &self,
        caller_scope: &Scope,
        task_id: &BgTaskId,
    ) -> CoreResult<Option<BgTaskSnapshot>> {
        self.get_for(caller_scope, task_id, None).await
    }

    async fn get_for(
        &self,
        caller_scope: &Scope,
        task_id: &BgTaskId,
        agent_id: Option<&AgentId>,
    ) -> CoreResult<Option<BgTaskSnapshot>> {
        let target = agent_id.map(|id| id.0.clone());
        let own = caller_agent_id(caller_scope);
        let peer = target.as_deref().is_some_and(|id| id != own.as_str());
        let mut state = self.state.lock().unwrap();
        state.get_ids.push(task_id.as_str().to_string());
        state.get_targets.push(target);
        if peer {
            Ok(state.peer_snapshots.get(task_id.as_str()).cloned())
        } else {
            Ok(state.snapshots.get(task_id.as_str()).cloned())
        }
    }

    async fn stop(
        &self,
        _caller_scope: &Scope,
        task_id: &BgTaskId,
    ) -> CoreResult<Option<BgTaskStopOutcome>> {
        let mut state = self.state.lock().unwrap();
        state.stop_ids.push(task_id.as_str().to_string());
        let Some(snapshot) = state.snapshots.get(task_id.as_str()).cloned() else {
            return Ok(None);
        };
        let cancellation_requested = !snapshot.status.is_terminal();
        Ok(Some(BgTaskStopOutcome {
            snapshot,
            cancellation_requested,
        }))
    }

    async fn wait(
        &self,
        caller_scope: &Scope,
        request: BgTaskWaitRequest,
    ) -> CoreResult<BgTaskWaitOutcome> {
        self.wait_for(caller_scope, request, None).await
    }

    async fn wait_for(
        &self,
        caller_scope: &Scope,
        request: BgTaskWaitRequest,
        agent_id: Option<&AgentId>,
    ) -> CoreResult<BgTaskWaitOutcome> {
        let target = agent_id.map(|id| id.0.clone());
        let own = caller_agent_id(caller_scope);
        let peer = target.as_deref().is_some_and(|id| id != own.as_str());
        let (outcome, observations) = {
            let mut state = self.state.lock().unwrap();
            state.wait_requests.push(request);
            state.wait_targets.push(target);
            let outcome = if peer {
                state.peer_wait_outcome.clone()
            } else {
                state.wait_outcome.clone()
            }
            .unwrap_or(BgTaskWaitOutcome {
                matched: false,
                timed_out: false,
                tasks: Vec::new(),
            });
            let publish = !peer || state.publish_receipts_for_peers;
            let observations = if publish {
                state.wait_receipt_observations.clone()
            } else {
                None
            };
            (outcome, observations)
        };
        if let Some(observations) = observations {
            let receipt = BgTaskWaitReceipt::for_snapshots(&outcome.tasks, move |committed| {
                if committed {
                    observations.committed.fetch_add(1, Ordering::SeqCst);
                } else {
                    observations.released.fetch_add(1, Ordering::SeqCst);
                }
            });
            publish_bgtask_wait_receipt(caller_scope, receipt);
        }
        Ok(outcome)
    }
}

fn install_owner(scope: &Scope, owner: &Arc<ManagementOwner>) {
    let service: Arc<dyn BgTaskOwner> = owner.clone();
    scope
        .register_service::<dyn BgTaskOwner>(service)
        .expect("background task owner service");
}

fn reject_wait_after_execute<'a>(
    _scope: &'a Scope,
    _payload: &'a mut ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move { Err(CoreError::Config("reject wait output".to_string())) })
}

fn rewrite_wait_after_execute<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.result.output.push_str(":rewritten");
        Ok(HookOutcome::Continue)
    })
}

fn rewrite_wait_before_execute<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolExecuteHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload
            .call
            .arguments
            .insert("mode".to_string(), json!("all"));
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn management_tools_are_reserved_at_init_and_registered_at_post_init() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace(&temp);
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({
            "enable_builtin_fs": false,
            "shell": { "enabled": false },
            "enable_builtin_subagent_tool": false,
            "enable_custom_subagent": false
        }),
    )));
    let extension = init_only(&root).await;
    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");

    assert!(registry.list().is_empty());
    for name in MANAGEMENT_TOOLS {
        assert!(registry.is_reserved(name), "{name} must be reserved during init");
        assert!(!registry.is_registered(name), "{name} must not be bound during init");
        assert!(registry.get(name).is_none());
    }

    post_init(&extension, &root).await;
    assert_eq!(
        registry.list(),
        vec![
            "bgtask_get".to_string(),
            "bgtask_list".to_string(),
            "bgtask_stop".to_string(),
            "bgtask_wait".to_string(),
            "dynamic_tool".to_string()
        ],
        "management tools and the visible dynamic_tool bridge are bound unconditionally even when configurable groups are disabled"
    );
    for name in MANAGEMENT_TOOLS {
        assert!(registry.is_reserved(name));
        assert!(registry.is_registered(name));
        assert!(registry.get(name).is_some(), "{name} must be visible");
    }
    let list = registry.get("bgtask_list").expect("bgtask_list").definition();
    assert!(list.description.contains("background tasks"));
    assert!(list.description.contains("task ID"));
    assert!(list.description.contains("selected agent"));
    assert!(list.description.contains("observational only"));
    let list_agent = list
        .parameters
        .iter()
        .find(|parameter| parameter.name == "agent_id")
        .expect("list agent_id selector");
    assert!(!list_agent.required);
    assert!(list_agent.description.contains("nonblank agent ID"));
    assert!(list_agent.description.contains("observational only"));
    let list_schema = list.raw_json_schema.as_ref().expect("list raw schema");
    assert_eq!(list_schema["properties"]["agent_id"]["type"], json!("string"));
    assert_eq!(list_schema["properties"]["agent_id"]["pattern"], json!("\\S"));
    assert_eq!(list_schema["required"], json!([]));
    let get = registry.get("bgtask_get").expect("bgtask_get").definition();
    assert!(get.description.contains("status"));
    assert!(get.description.contains("result"));
    assert!(get.description.contains("selected agent"));
    assert!(get.description.contains("observational only"));
    let id_parameter = get
        .parameters
        .iter()
        .find(|parameter| parameter.name == "id")
        .expect("get id parameter");
    assert!(id_parameter.required);
    assert!(id_parameter.description.contains("Exact background task ID"));
    let get_agent = get
        .parameters
        .iter()
        .find(|parameter| parameter.name == "agent_id")
        .expect("get agent_id selector");
    assert!(!get_agent.required);
    assert!(get_agent.description.contains("observational only"));
    let get_schema = get.raw_json_schema.as_ref().expect("get raw schema");
    assert_eq!(get_schema["properties"]["agent_id"]["type"], json!("string"));
    assert_eq!(get_schema["properties"]["agent_id"]["pattern"], json!("\\S"));
    let stop = registry.get("bgtask_stop").expect("bgtask_stop").definition();
    assert!(stop.description.contains("cancellation"));
    assert!(stop.description.contains("no agent_id target selector"));
    assert!(stop.parameters.iter().all(|parameter| parameter.name != "agent_id"));
    let stop_schema = stop.raw_json_schema.as_ref().expect("stop raw schema");
    assert!(stop_schema["properties"].get("agent_id").is_none());
    assert_eq!(stop_schema["additionalProperties"], json!(false));
    let wait = registry.get("bgtask_wait").expect("bgtask_wait").definition();
    assert!(wait.description.contains("Wait for one or more background tasks"));
    let wait_schema = wait.raw_json_schema.as_ref().expect("wait raw schema");
    assert_eq!(wait_schema["properties"]["mode"]["enum"], json!(["any", "all"]));
    assert_eq!(wait_schema["properties"]["mode"]["default"], json!("any"));
    assert_eq!(wait_schema["properties"]["timeout_ms"]["minimum"], json!(0));
    assert_eq!(wait_schema["properties"]["ids"]["type"], json!("array"));
    assert_eq!(wait_schema["properties"]["id"]["type"], json!("string"));
    assert_eq!(wait_schema["properties"]["groups"]["minItems"], json!(1));
    assert_eq!(wait_schema["properties"]["groups"]["items"]["type"], json!("array"));
    assert_eq!(wait_schema["properties"]["groups"]["items"]["minItems"], json!(1));
    assert_eq!(wait_schema["properties"]["groups"]["items"]["uniqueItems"], json!(true));
    assert_eq!(wait_schema["properties"]["groups"]["items"]["items"]["pattern"], json!("\\S"));
    assert_eq!(wait_schema["properties"]["agent_id"]["type"], json!("string"));
    assert_eq!(wait_schema["properties"]["agent_id"]["pattern"], json!("\\S"));
    assert!(wait.description.contains("selected agent"));
    assert!(wait.description.contains("explicit peer agent_id"));
    let wait_agent = wait
        .parameters
        .iter()
        .find(|parameter| parameter.name == "agent_id")
        .expect("wait agent_id selector");
    assert!(!wait_agent.required);
    assert!(wait_agent.description.contains("nonblank agent ID"));
    assert!(wait_agent.description.contains("observational only"));
    let projected = tool_json_schema(&wait);
    assert_eq!(projected["properties"]["groups"], wait_schema["properties"]["groups"]);
    assert_eq!(projected["properties"]["agent_id"], wait_schema["properties"]["agent_id"]);
    assert!(projected["properties"]["bgtask"].is_object());
    assert_eq!(projected["properties"]["description"]["type"], json!("string"));
    assert_eq!(projected["properties"]["description"]["minLength"], json!(1));
    assert_eq!(projected["properties"]["description"]["maxLength"], json!(32));
    let bgtask = &projected["properties"]["bgtask"];
    assert!(bgtask["properties"]["id"].is_object());
    assert!(bgtask["properties"]["mode"].is_object());
    assert!(bgtask["properties"]["policy"].is_object());
    assert!(bgtask["properties"].get("description").is_none());
    assert!(bgtask.get("required").is_none());
    assert_eq!(bgtask["additionalProperties"], json!(false));
    assert!(projected
        .get("required")
        .and_then(serde_json::Value::as_array)
        .is_none_or(|required| !required.contains(&json!("description"))));
    assert!(wait.description.contains("one complete group"));
    assert!(wait_schema["properties"]["groups"]["description"].as_str().unwrap().contains("mutually exclusive"));
    assert!(wait_schema["properties"]["timeout_ms"]["description"]
        .as_str()
        .expect("timeout description")
        .contains("milliseconds"));

    // Reserved management names keep ordinary collision rejection.
    assert!(registry.register(Arc::new(EchoTool::new("bgtask_list"))).is_err());
    assert!(registry.reserve("bgtask_wait").is_err());

    // Missing owner is an ordinary tool error from every management tool.
    let caller = caller(&root);
    let results = execute(
        &caller,
        vec![
            call("list", "bgtask_list", json!({})),
            call("get", "bgtask_get", json!({"id": "task-1"})),
            call("stop", "bgtask_stop", json!({"id": "task-1"})),
            call("wait", "bgtask_wait", json!({})),
        ],
    )
    .await;
    for result in &results {
        assert!(result.is_error, "{}", result.output);
        assert!(
            result.output.contains("background task service is unavailable"),
            "{}",
            result.output
        );
    }
}

#[tokio::test]
async fn management_list_get_and_stop_format_human_readable_results() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace(&temp);
    let root = Scope::new_root(config_document(section(&workspace)));
    let _extension = init(&root).await;
    let mock = Arc::new(ManagementOwner::new());
    install_owner(&root, &mock);
    let caller = caller(&root);

    let empty = execute(&caller, vec![call("empty", "bgtask_list", json!({}))]).await;
    assert!(!empty[0].is_error, "{}", empty[0].output);
    assert_eq!(empty[0].output, "No background tasks.");

    mock.set_summaries(vec![
        summary(
            "task-running",
            "compile crate",
            BgTaskPolicy::OnFailure,
            BgTaskStatus::Running,
            1_000,
            None,
        ),
        summary(
            "task-done",
            "run tests",
            BgTaskPolicy::Never,
            BgTaskStatus::Succeeded,
            2_000,
            Some(2_200),
        ),
    ]);
    mock.insert_snapshot(snapshot(
        "task-running",
        "compile crate",
        BgTaskPolicy::OnFailure,
        BgTaskStatus::Running,
        1_000,
        None,
        None,
    ));
    mock.insert_snapshot(snapshot(
        "task-done",
        "run tests",
        BgTaskPolicy::Never,
        BgTaskStatus::Succeeded,
        2_000,
        Some(2_200),
        Some(("all tests passed", false, false)),
    ));

    let results = execute(
        &caller,
        vec![
            call("list", "bgtask_list", json!({})),
            call("get-done", "bgtask_get", json!({"id": "task-done"})),
            call("get-running", "bgtask_get", json!({"id": "task-running"})),
            call("get-missing", "bgtask_get", json!({"id": "missing"})),
            call("stop-running", "bgtask_stop", json!({"id": "task-running"})),
            call("stop-done", "bgtask_stop", json!({"id": "task-done"})),
            call("stop-missing", "bgtask_stop", json!({"id": "missing"})),
        ],
    )
    .await;

    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(results[0].output.contains("Background tasks: 2"));
    assert!(results[0].output.contains("- task-running: running - compile crate"));
    assert!(results[0].output.contains("policy: on failure"));
    assert!(results[0].output.contains("started_at_ms: 1000"));
    assert!(results[0].output.contains("- task-done: succeeded - run tests"));
    assert!(results[0].output.contains("policy: never"));
    assert!(results[0].output.contains("finished_at_ms: 2200"));

    assert!(!results[1].is_error, "{}", results[1].output);
    assert!(results[1].output.contains("task: task-done"));
    assert!(results[1].output.contains("status: succeeded"));
    assert!(results[1].output.contains("description: run tests"));
    assert!(results[1].output.contains("policy: never"));
    assert!(results[1].output.contains("started_at_ms: 2000"));
    assert!(results[1].output.contains("finished_at_ms: 2200"));
    assert!(results[1].output.contains("result_is_error: false"));
    assert!(results[1].output.contains("result_truncated: false"));
    assert!(results[1].output.contains("all tests passed"));

    assert!(!results[2].is_error, "{}", results[2].output);
    assert!(results[2].output.contains("status: running"));
    assert!(results[2].output.contains("result: unavailable"));

    assert!(results[3].is_error);
    assert!(results[3].output.contains("no background task with id 'missing'"));

    assert!(!results[4].is_error, "{}", results[4].output);
    assert!(results[4].output.contains("cancellation_requested: true"));
    assert!(results[4].output.contains("task: task-running"));
    assert!(results[4].output.contains("status: running"));

    assert!(!results[5].is_error, "{}", results[5].output);
    assert!(results[5].output.contains("cancellation_requested: false"));
    assert!(results[5].output.contains("all tests passed"));

    assert!(results[6].is_error);
    assert!(results[6].output.contains("no background task with id 'missing'"));

    assert_eq!(mock.list_calls(), 2);
    let mut get_ids = mock.get_ids();
    get_ids.sort();
    assert_eq!(
        get_ids,
        vec!["missing".to_string(), "task-done".to_string(), "task-running".to_string()]
    );
    let mut stop_ids = mock.stop_ids();
    stop_ids.sort();
    assert_eq!(
        stop_ids,
        vec!["missing".to_string(), "task-done".to_string(), "task-running".to_string()]
    );
    // Management calls are ordinary background-capable tool invocations when an owner exists.
    assert_eq!(mock.admitted_count(), 8);
    assert_eq!(mock.abandoned_count(), 8);
}

#[tokio::test]
async fn management_wait_builds_requests_and_formats_outcomes() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace(&temp);
    let root = Scope::new_root(config_document(section(&workspace)));
    let _extension = init(&root).await;
    let mock = Arc::new(ManagementOwner::new());
    install_owner(&root, &mock);
    let caller = caller(&root);

    mock.set_wait_outcome(BgTaskWaitOutcome {
        matched: true,
        timed_out: false,
        tasks: vec![
            snapshot(
                "one",
                "first task",
                BgTaskPolicy::Always,
                BgTaskStatus::Running,
                10,
                None,
                None,
            ),
            snapshot(
                "two",
                "second task",
                BgTaskPolicy::Always,
                BgTaskStatus::Succeeded,
                20,
                Some(30),
                Some(("second result", false, false)),
            ),
        ],
    });

    let all = execute(&caller, vec![call("all", "bgtask_wait", json!({}))]).await;
    assert!(!all[0].is_error, "{}", all[0].output);
    assert!(all[0].output.contains("matched: true"));
    assert!(all[0].output.contains("timed_out: false"));
    assert!(all[0].output.contains("tasks: 2"));
    assert!(all[0].output.contains("task: one"));
    assert!(all[0].output.contains("task: two"));
    assert!(all[0].output.contains("second result"));
    assert_eq!(
        mock.wait_requests().last().cloned().expect("all wait request"),
        BgTaskWaitRequest {
            ids: None,
            groups: None,
            mode: BgTaskWaitMode::Any,
            timeout_ms: None,
        }
    );

    let single = execute(
        &caller,
        vec![call("single", "bgtask_wait", json!({"id": "one"}))],
    )
    .await;
    assert!(!single[0].is_error, "{}", single[0].output);
    assert_eq!(
        mock.wait_requests().last().cloned().expect("single wait request"),
        BgTaskWaitRequest {
            ids: Some(vec![BgTaskId::new("one")]),
            groups: None,
            mode: BgTaskWaitMode::Any,
            timeout_ms: None,
        }
    );

    let explicit = execute(
        &caller,
        vec![call(
            "explicit",
            "bgtask_wait",
            json!({"ids": ["one", "two"], "mode": "all", "timeout_ms": 0}),
        )],
    )
    .await;
    assert!(!explicit[0].is_error, "{}", explicit[0].output);
    assert_eq!(
        mock.wait_requests().last().cloned().expect("explicit wait request"),
        BgTaskWaitRequest {
            ids: Some(vec![BgTaskId::new("one"), BgTaskId::new("two")]),
            groups: None,
            mode: BgTaskWaitMode::All,
            timeout_ms: Some(0),
        }
    );
    assert_eq!(mock.wait_requests().len(), 3);

    let grouped = execute(
        &caller,
        vec![call("grouped", "bgtask_wait", json!({
            "groups": [["one", "two"], ["two", "three"]],
            "mode": "all",
            "timeout_ms": 0
        }))],
    ).await;
    assert!(!grouped[0].is_error, "{}", grouped[0].output);
    assert_eq!(
        mock.wait_requests().last().cloned().expect("grouped wait request"),
        BgTaskWaitRequest {
            ids: None,
            groups: Some(vec![
                vec![BgTaskId::new("one"), BgTaskId::new("two")],
                vec![BgTaskId::new("two"), BgTaskId::new("three")],
            ]),
            mode: BgTaskWaitMode::All,
            timeout_ms: Some(0),
        }
    );
    let grouped_default = execute(
        &caller,
        vec![call("grouped-default", "bgtask_wait", json!({"groups": [["one"]]}))],
    ).await;
    assert!(!grouped_default[0].is_error, "{}", grouped_default[0].output);
    assert_eq!(
        mock.wait_requests().last().cloned().expect("default grouped request"),
        BgTaskWaitRequest {
            ids: None,
            groups: Some(vec![vec![BgTaskId::new("one")]]),
            mode: BgTaskWaitMode::Any,
            timeout_ms: None,
        }
    );

    mock.set_wait_outcome(BgTaskWaitOutcome {
        matched: false,
        timed_out: true,
        tasks: vec![snapshot(
            "one",
            "first task",
            BgTaskPolicy::Always,
            BgTaskStatus::Running,
            10,
            None,
            None,
        )],
    });
    let timed_out = execute(
        &caller,
        vec![call(
            "timeout",
            "bgtask_wait",
            json!({"id": "one", "timeout_ms": 0}),
        )],
    )
    .await;
    assert!(!timed_out[0].is_error, "{}", timed_out[0].output);
    assert!(timed_out[0].output.contains("matched: false"));
    assert!(timed_out[0].output.contains("timed_out: true"));
    assert!(timed_out[0].output.contains("tasks: 1"));
    assert!(timed_out[0].output.contains("status: running"));
    assert_eq!(
        mock.wait_requests().last().cloned().expect("timeout request"),
        BgTaskWaitRequest {
            ids: Some(vec![BgTaskId::new("one")]),
            groups: None,
            mode: BgTaskWaitMode::Any,
            timeout_ms: Some(0),
        }
    );

    // Invalid wait arguments are rejected before reaching the owner.
    let before = mock.wait_requests().len();
    let rejected = execute(
        &caller,
        vec![
            call("both", "bgtask_wait", json!({"id": "one", "ids": ["two"]})),
            call("mode", "bgtask_wait", json!({"mode": "bogus"})),
            call("negative", "bgtask_wait", json!({"timeout_ms": -1})),
            call("empty", "bgtask_wait", json!({"ids": []})),
            call("duplicate", "bgtask_wait", json!({"ids": ["one", "one"]})),
            call("groups-empty", "bgtask_wait", json!({"groups": []})),
            call("group-empty", "bgtask_wait", json!({"groups": [[]]})),
            call("group-duplicate", "bgtask_wait", json!({"groups": [["one", "one"]]})),
            call("group-blank", "bgtask_wait", json!({"groups": [["  "]]})),
            call("group-type", "bgtask_wait", json!({"groups": [["one", 2]]})),
            call("group-id", "bgtask_wait", json!({"id": "one", "groups": [["two"]]})),
            call("group-ids", "bgtask_wait", json!({"ids": ["one"], "groups": [["two"]]})),
            call("blank", "bgtask_wait", json!({"id": "   "})),
            call("blank-agent", "bgtask_wait", json!({"agent_id": "   "})),
            call("empty-agent", "bgtask_wait", json!({"agent_id": ""})),
        ],
    )
    .await;
    for result in &rejected {
        assert!(result.is_error, "{}", result.output);
    }
    assert!(rejected[0].output.contains("not both"));
    assert_eq!(mock.wait_requests().len(), before);
    assert!(mock.wait_targets().iter().all(|target| target.is_none()));
}

#[tokio::test]
async fn management_tools_target_same_session_peer_agent_observationally() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace(&temp);
    let root = Scope::new_root(config_document(section(&workspace)));
    let _extension = init(&root).await;
    let mock = Arc::new(ManagementOwner::new());
    let observations = mock.enable_wait_receipts();
    mock.publish_receipts_for_peers();
    mock.set_summaries(vec![summary(
        "own-task",
        "caller task",
        BgTaskPolicy::Always,
        BgTaskStatus::Running,
        10,
        None,
    )]);
    mock.set_peer_summaries(vec![summary(
        "peer-task",
        "peer task",
        BgTaskPolicy::Always,
        BgTaskStatus::Succeeded,
        20,
        Some(30),
    )]);
    let own_snapshot = snapshot(
        "own-task",
        "caller task",
        BgTaskPolicy::Always,
        BgTaskStatus::Succeeded,
        10,
        Some(15),
        Some(("own result", false, false)),
    );
    let peer_snapshot = snapshot(
        "peer-task",
        "peer task",
        BgTaskPolicy::Always,
        BgTaskStatus::Succeeded,
        20,
        Some(30),
        Some(("peer result", false, false)),
    );
    mock.insert_snapshot(own_snapshot.clone());
    mock.insert_peer_snapshot(peer_snapshot.clone());
    mock.set_wait_outcome(BgTaskWaitOutcome {
        matched: true,
        timed_out: false,
        tasks: vec![own_snapshot],
    });
    mock.set_peer_wait_outcome(BgTaskWaitOutcome {
        matched: true,
        timed_out: false,
        tasks: vec![peer_snapshot],
    });
    install_owner(&root, &mock);
    let caller = caller(&root);
    let fixture_agent = caller_agent_id(&caller);
    assert_eq!(fixture_agent, "agent-1", "fixture caller identity");
    let peer_agent = "agent-2";
    let registry = common::registry(&root);
    let policy = workspace_policy(&caller);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let peer_results = execute(
        &caller,
        vec![
            call(
                "peer-list",
                "bgtask_list",
                json!({"agent_id": peer_agent}),
            ),
            call(
                "peer-get",
                "bgtask_get",
                json!({"id": "peer-task", "agent_id": peer_agent}),
            ),
            call(
                "peer-wait",
                "bgtask_wait",
                json!({"id": "peer-task", "agent_id": peer_agent}),
            ),
        ],
    )
    .await;
    assert!(!peer_results[0].is_error, "{}", peer_results[0].output);
    assert!(peer_results[0].output.contains("peer-task"));
    assert!(!peer_results[0].output.contains("own-task"));
    assert!(!peer_results[1].is_error, "{}", peer_results[1].output);
    assert!(peer_results[1].output.contains("peer result"));
    assert!(!peer_results[2].is_error, "{}", peer_results[2].output);
    assert!(peer_results[2].output.contains("peer result"));
    let peer_presentations = drain(&mut completed);
    let peer_wait_presentation = peer_presentations
        .iter()
        .find(|presentation| presentation.call_id == "peer-wait")
        .expect("peer wait presentation completion");
    assert_eq!(
        accepted_bgtask_wait_report_execution_ids(
            &caller,
            &peer_wait_presentation.execution_id,
        ),
        None,
        "peer observation must not register a wait receipt"
    );
    assert_eq!(
        observations.committed.load(Ordering::SeqCst),
        0,
        "peer observation must never commit a wait receipt"
    );
    assert_eq!(
        observations.released.load(Ordering::SeqCst),
        1,
        "a peer-published receipt is released rather than consumed"
    );

    let self_results = execute(
        &caller,
        vec![
            call(
                "self-list",
                "bgtask_list",
                json!({"agent_id": fixture_agent.as_str()}),
            ),
            call(
                "self-get",
                "bgtask_get",
                json!({"id": "own-task", "agent_id": fixture_agent.as_str()}),
            ),
        ],
    )
    .await;
    assert!(!self_results[0].is_error, "{}", self_results[0].output);
    assert!(self_results[0].output.contains("own-task"));
    assert!(!self_results[0].output.contains("peer-task"));
    assert!(!self_results[1].is_error, "{}", self_results[1].output);
    assert!(self_results[1].output.contains("own result"));
    let wait_tool = registry.get("bgtask_wait").expect("bgtask_wait tool");
    let self_wait_arguments = json!({
        "id": "own-task",
        "agent_id": fixture_agent.as_str()
    })
    .as_object()
    .cloned()
    .expect("self wait arguments");
    let self_wait = wait_tool
        .execute(&caller, &policy, self_wait_arguments)
        .await
        .expect("direct self wait result");
    assert!(self_wait.contains("own result"));
    assert_eq!(
        observations.committed.load(Ordering::SeqCst),
        1,
        "explicit self preserves ordinary wait receipt semantics"
    );
    assert_eq!(observations.released.load(Ordering::SeqCst), 1);
    assert_eq!(
        mock.list_targets(),
        vec![Some(peer_agent.to_string()), Some(fixture_agent.clone())]
    );
    assert_eq!(
        mock.get_targets(),
        vec![Some(peer_agent.to_string()), Some(fixture_agent.clone())]
    );
    assert_eq!(
        mock.wait_targets(),
        vec![Some(peer_agent.to_string()), Some(fixture_agent.clone())]
    );

    let before_list = mock.list_calls();
    let before_get = mock.get_ids().len();
    let before_wait = mock.wait_requests().len();
    let before_stop = mock.stop_ids().len();
    let rejected = execute(
        &caller,
        vec![
            call("blank-list", "bgtask_list", json!({"agent_id": "   "})),
            call("empty-list", "bgtask_list", json!({"agent_id": ""})),
            call(
                "blank-get",
                "bgtask_get",
                json!({"id": "peer-task", "agent_id": "\t"}),
            ),
            call(
                "blank-wait",
                "bgtask_wait",
                json!({"id": "peer-task", "agent_id": "  "}),
            ),
            call(
                "peer-stop",
                "bgtask_stop",
                json!({"id": "own-task", "agent_id": peer_agent}),
            ),
        ],
    )
    .await;
    for result in &rejected {
        assert!(result.is_error, "{}", result.output);
    }
    assert_eq!(mock.list_calls(), before_list);
    assert_eq!(mock.get_ids().len(), before_get);
    assert_eq!(mock.wait_requests().len(), before_wait);
    assert_eq!(mock.stop_ids().len(), before_stop);

    // Direct execution still rejects a blank list selector and an unsupported stop selector
    // even though provider schema projection already rejects them.
    let list_tool = registry.get("bgtask_list").expect("bgtask_list tool");
    let blank_target = json!({"agent_id": "   "})
        .as_object()
        .cloned()
        .expect("blank target object");
    let error = list_tool
        .execute(&caller, &policy, blank_target)
        .await
        .expect_err("blank list target must be rejected");
    assert!(error.to_string().contains("nonblank agent ID"));
    let stop_tool = registry.get("bgtask_stop").expect("bgtask_stop tool");
    let stop_selector = json!({"id": "own-task", "agent_id": peer_agent})
        .as_object()
        .cloned()
        .expect("stop selector object");
    let error = stop_tool
        .execute(&caller, &policy, stop_selector)
        .await
        .expect_err("bgtask_stop must reject agent_id");
    assert!(error.to_string().contains("not supported by bgtask_stop"));
    assert_eq!(mock.list_calls(), before_list);
    assert_eq!(mock.stop_ids().len(), before_stop);
}

#[derive(Clone, Copy)]
enum WaitHookMode {
    Accept,
    Reject,
    Rewrite,
    BeforeRewrite,
}

async fn run_wait_hook_case(mode: WaitHookMode) {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace(&temp);
    let root = Scope::new_root(config_document(section(&workspace)));
    let mock = Arc::new(ManagementOwner::new());
    let observations = mock.enable_wait_receipts();
    mock.set_wait_outcome(BgTaskWaitOutcome {
        matched: true,
        timed_out: false,
        tasks: vec![snapshot(
            "task-done",
            "run tests",
            BgTaskPolicy::Always,
            BgTaskStatus::Succeeded,
            2_000,
            Some(2_200),
            Some(("all tests passed", false, false)),
        )],
    });
    match mode {
        WaitHookMode::Accept => {}
        WaitHookMode::Reject => root
            .hooks()
            .register(&hooks::TOOL_AFTER_EXECUTE, 0, reject_wait_after_execute)
            .expect("reject after hook"),
        WaitHookMode::Rewrite => root
            .hooks()
            .register(&hooks::TOOL_AFTER_EXECUTE, 0, rewrite_wait_after_execute)
            .expect("rewrite after hook"),
        WaitHookMode::BeforeRewrite => root
            .hooks()
            .register(&hooks::TOOL_BEFORE_EXECUTE, 0, rewrite_wait_before_execute)
            .expect("rewrite before hook"),
    }
    let _extension = init(&root).await;
    install_owner(&root, &mock);
    let caller = caller(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");
    let results = execute(
        &caller,
        vec![call("wait", "bgtask_wait", json!({"id": "task-done"}))],
    )
    .await;
    assert_eq!(results.len(), 1);
    match mode {
        WaitHookMode::Accept => {
            assert!(!results[0].is_error, "{}", results[0].output);
            assert!(results[0].output.contains("all tests passed"));
        }
        WaitHookMode::Reject => {
            assert!(results[0].is_error);
            assert!(results[0].output.contains("tool.after_execute hook failed"));
        }
        WaitHookMode::Rewrite => {
            assert!(!results[0].is_error, "{}", results[0].output);
            assert!(results[0].output.ends_with(":rewritten"));
        }
        WaitHookMode::BeforeRewrite => {
            assert!(!results[0].is_error, "{}", results[0].output);
            assert!(results[0].output.contains("all tests passed"));
        }
    }
    let presentations = drain(&mut completed);
    let wait_presentation = presentations
        .iter()
        .find(|presentation| presentation.call_id == "wait")
        .expect("wait presentation completion");
    let linked = accepted_bgtask_wait_report_execution_ids(
        &caller,
        &wait_presentation.execution_id,
    );
    match mode {
        WaitHookMode::Accept => assert_eq!(
            linked,
            Some(vec![
                "bgtask-report:task-done@execution-task-done".to_string()
            ]),
            "accepted unmodified wait keeps ordered report links pending settlement"
        ),
        WaitHookMode::Reject | WaitHookMode::Rewrite | WaitHookMode::BeforeRewrite => assert_eq!(
            linked, None,
            "rewritten or rejected wait releases report links"
        ),
    }
    let released = observations.released.load(Ordering::SeqCst);
    let committed = observations.committed.load(Ordering::SeqCst);
    match mode {
        WaitHookMode::Accept => {
            assert_eq!(
                released, 0,
                "accepted unmodified wait keeps its receipt pending durable settlement"
            );
            assert_eq!(committed, 0);
        }
        WaitHookMode::Reject | WaitHookMode::Rewrite | WaitHookMode::BeforeRewrite => {
            assert_eq!(
                released, 1,
                "non-delivered wait output releases suppression immediately"
            );
            assert_eq!(committed, 0);
        }
    }
}

#[tokio::test]
async fn wait_receipt_is_released_on_hook_rejection_or_rewrite_and_kept_on_acceptance() {
    run_wait_hook_case(WaitHookMode::Accept).await;
    run_wait_hook_case(WaitHookMode::Reject).await;
    run_wait_hook_case(WaitHookMode::Rewrite).await;
    run_wait_hook_case(WaitHookMode::BeforeRewrite).await;
}

#[tokio::test]
async fn management_tools_honor_ordinary_tool_allowlists_including_child_scopes() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace(&temp);
    let root = Scope::new_root(config_document(section(&workspace)));
    let _extension = init(&root).await;
    let mock = Arc::new(ManagementOwner::new());
    mock.insert_snapshot(snapshot(
        "task-done",
        "run tests",
        BgTaskPolicy::Always,
        BgTaskStatus::Succeeded,
        2_000,
        Some(2_200),
        Some(("ok", false, false)),
    ));
    install_owner(&root, &mock);

    let parent = caller_with_allowed(
        &root,
        Some(vec!["bgtask_list".to_string(), "bgtask_get".to_string()]),
    );
    let parent_results = execute(
        &parent,
        vec![
            call("allowed-list", "bgtask_list", json!({})),
            call("denied-stop", "bgtask_stop", json!({"id": "task-done"})),
            call("denied-wait", "bgtask_wait", json!({})),
        ],
    )
    .await;
    assert!(!parent_results[0].is_error, "{}", parent_results[0].output);
    assert!(parent_results[1].is_error);
    assert!(parent_results[1].output.contains("not allowed"));
    assert!(parent_results[2].is_error);
    assert!(parent_results[2].output.contains("not allowed"));
    assert_eq!(mock.list_calls(), 1);
    assert!(mock.stop_ids().is_empty());

    // A child/subagent scope inherits the ordinary allowlist; management tools are not special.
    let child = parent.fork();
    let child_results = execute(
        &child,
        vec![
            call("child-get", "bgtask_get", json!({"id": "task-done"})),
            call("child-list", "bgtask_list", json!({})),
            call("child-stop", "bgtask_stop", json!({"id": "task-done"})),
        ],
    )
    .await;
    assert!(!child_results[0].is_error, "{}", child_results[0].output);
    assert!(!child_results[1].is_error, "{}", child_results[1].output);
    assert!(child_results[2].is_error);
    assert!(child_results[2].output.contains("not allowed"));
    assert_eq!(mock.get_ids(), vec!["task-done".to_string()]);
    assert_eq!(mock.list_calls(), 2);
}

#[tokio::test]
async fn management_tools_are_registered_and_callable_in_an_engine_composition() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace(&temp);
    let engine = EngineBuilder::new()
        .with_initial_config(config_document(section(&workspace)))
        .register_arc(rcode_tool_runtime::create_extension().expect("factory"))
        .expect("tool runtime extension")
        .build()
        .expect("engine");
    let mock = Arc::new(ManagementOwner::new());
    mock.set_summaries(vec![summary(
        "task-visible",
        "composition task",
        BgTaskPolicy::Always,
        BgTaskStatus::Running,
        5,
        None,
    )]);
    install_owner(&engine.root_scope(), &mock);

    engine.init().await.expect("engine init");
    let root = engine.root_scope();
    let registry = root
        .require_service::<ToolRegistry>()
        .expect("tool registry service");
    for name in MANAGEMENT_TOOLS {
        assert!(registry.is_reserved(name));
        assert!(registry.is_registered(name));
        assert!(registry.get(name).is_some(), "{name} must be visible after composition init");
        assert!(
            registry
                .definitions(None)
                .iter()
                .any(|definition| definition.name == name),
            "{name} must be in visible definitions"
        );
    }
    let composition_caller = caller(&root);
    let results = execute(
        &composition_caller,
        vec![call("list", "bgtask_list", json!({}))],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(results[0].output.contains("Background tasks: 1"));
    assert!(results[0].output.contains("task-visible"));
    assert_eq!(mock.list_calls(), 1);

    root.request_shutdown();
    engine.run().await.expect("engine lifecycle");
}

fn drain<T: Clone + Send + Sync + 'static>(receiver: &mut EventReceiver<T>) -> Vec<T> {
    receiver
        .drain_observer_snapshot()
        .expect("observer subscription")
        .into_iter()
        .map(|envelope| (*envelope.payload).clone())
        .collect()
}

fn replay_result_display(
    registry: &ToolRegistry,
    request: &ToolCallRequest,
    result: &ToolCallResult,
) -> ToolResultDisplay {
    let session_id = SessionId::new("session-1");
    let owner = ToolPresentationOwner::new(ToolPresentation::running(
        session_id.clone(),
        AgentId::new("session-1.agent-0"),
        TurnId::new("turn-1"),
        format!("replay-{}", request.id),
        None,
        true,
        request,
    ));
    let tool = registry.get(&request.name).expect("registered replay tool");
    owner
        .handle()
        .bind_provider(Arc::clone(&tool), request.clone());
    owner
        .finish(ToolPresentationStatus::Succeeded, Some(result))
        .expect("sealed replay snapshot");
    let mut message = DialogMessage::tool_result(result, 2);
    owner.write_metadata(&mut message);
    let messages = vec![
        DialogMessage::assistant("replay", vec![request.clone()], 1),
        message,
    ];
    let mut replay = ToolPresentation::history_results(&session_id, &messages, registry);
    replay.remove(&1).expect("replayed tool result display")
}

#[tokio::test]
async fn management_get_and_list_render_literal_fenced_results_without_framing_wait_or_stop() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = workspace(&temp);
    let root = Scope::new_root(config_document(section(&workspace)));
    let _extension = init(&root).await;
    let mock = Arc::new(ManagementOwner::new());
    install_owner(&root, &mock);
    let caller = caller(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let result_output = "line one\n\n```fence\nline two";
    mock.set_summaries(vec![summary(
        "task-done",
        "run ``` tests",
        BgTaskPolicy::Never,
        BgTaskStatus::Succeeded,
        2_000,
        Some(2_200),
    )]);
    let done_snapshot = snapshot(
        "task-done",
        "run ``` tests",
        BgTaskPolicy::Never,
        BgTaskStatus::Succeeded,
        2_000,
        Some(2_200),
        Some((result_output, false, false)),
    );
    mock.insert_snapshot(done_snapshot.clone());
    mock.set_wait_outcome(BgTaskWaitOutcome {
        matched: true,
        timed_out: false,
        tasks: vec![done_snapshot],
    });

    let list_request = call("list", "bgtask_list", json!({}));
    let get_request = call("get", "bgtask_get", json!({ "id": "task-done" }));
    let results = execute(
        &caller,
        vec![
            list_request.clone(),
            get_request.clone(),
            call("stop", "bgtask_stop", json!({ "id": "task-done" })),
            call("wait", "bgtask_wait", json!({ "id": "task-done" })),
        ],
    )
    .await;
    for result in &results {
        assert!(!result.is_error, "{}", result.output);
    }

    let completed = drain(&mut completed);
    assert_eq!(completed.len(), 4);
    for snapshot in &completed {
        assert_eq!(snapshot.result_header_suffix, None);
    }

    let list = completed
        .iter()
        .find(|snapshot| snapshot.call_id == "list")
        .expect("list presentation");
    assert_eq!(list.status, ToolPresentationStatus::Succeeded);
    let expected_list_segment = rcode_protocol::ToolResultSegment {
        format: rcode_protocol::TextFormat::Markdown, text: format!("````\n{}\n````", results[0].output),
        max_lines: None,
    };
    let expected_list = expected_list_segment.text.clone();
    assert_eq!(list.result_segments.as_slice(), std::slice::from_ref(&expected_list_segment));
    assert!(results[0].output.contains("run ``` tests"));

    let get = completed
        .iter()
        .find(|snapshot| snapshot.call_id == "get")
        .expect("get presentation");
    assert_eq!(get.status, ToolPresentationStatus::Succeeded);
    let expected_get = format!("````\n{}\n````", results[1].output);
    assert_eq!(
        get.result_segments.first().map(|segment| segment.text.as_str()),
        Some(expected_get.as_str())
    );
    assert_eq!(get.result_segments.len(), 1);
    assert_eq!(get.result_segments[0].max_lines, None);
    assert!(results[1].output.contains(result_output));

    for call_id in ["stop", "wait"] {
        let snapshot = completed
            .iter()
            .find(|snapshot| snapshot.call_id == call_id)
            .unwrap_or_else(|| panic!("missing presentation for {call_id}"));
        assert_eq!(snapshot.status, ToolPresentationStatus::Succeeded, "{call_id}");
        assert!(snapshot.result_segments.is_empty(), "{call_id}");
    }

    // The live get/list results replay through persisted presentation metadata and history.
    let registry = common::registry(&root);
    let list_replay = replay_result_display(&registry, &list_request, &results[0]);
    assert_eq!(list_replay.segments.len(), 1);
    assert_eq!(list_replay.segments[0].text, expected_list);
    assert_eq!(list_replay.segments[0].max_lines, None);
    assert_eq!(list_replay.header_suffix, None);
    let get_replay = replay_result_display(&registry, &get_request, &results[1]);
    assert_eq!(get_replay.segments.len(), 1);
    assert_eq!(get_replay.segments[0].text, expected_get);
    assert_eq!(get_replay.segments[0].max_lines, None);
    assert_eq!(get_replay.header_suffix, None);
}
