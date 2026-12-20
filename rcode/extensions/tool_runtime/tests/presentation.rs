//! `TOOL-API-03` / `PROTO-API-13`: executor presentation start/update/standalone completion,
//! managed handle ownership, rejected-call display, and built-in declarations.
//!
//! CTR-INV-07: isolated scopes, unique temp dirs, and deterministic event checks.

mod common;

use async_trait::async_trait;
use common::{call, caller, config_document, execute, init, register_tool, section, section_with};
use rcode_core::{BoxFuture, CoreResult, EventReceiver, HookOutcome, Scope, ScopeFilter};
use rcode_protocol::{
    hooks, keys, topics, AgentId, ChildDisplayEvent, ChildDisplaySink, ParamType, SessionId,
    SubagentResult, SubagentResume, SubagentRoleInfo, SubagentSpawner, SubagentSpec, TokenUsage,
    Tool, ToolCallRequest, ToolDefinition, ToolExecutor, ToolPresentation,
    ToolPresentationHandle, ToolPresentationHints, ToolPresentationMode, ToolPresentationStatus,
    ToolReference, ToolResultHookPayload, TurnId, WorkspacePolicy,
};
use serde_json::{json, Map, Value};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tempfile::TempDir;
use tokio::sync::Notify;

fn drain<T: Clone + Send + Sync + 'static>(receiver: &mut EventReceiver<T>) -> Vec<T> {
    receiver
        .drain_observer_snapshot()
        .expect("observer subscription")
        .into_iter()
        .map(|envelope| (*envelope.payload).clone())
        .collect()
}

#[tokio::test]
async fn builtin_tools_declare_stream_and_reference_modes() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({ "enable_custom_subagent": true }),
    )));
    let spawner: Arc<dyn SubagentSpawner> = Arc::new(common::SpawnerMock::default());
    root.register_service::<dyn SubagentSpawner>(spawner)
        .expect("spawner service");
    let extension = init(&root).await;
    common::post_init(&extension, &root).await;

    let registry = common::registry(&root);
    let command = registry.get("execute_command").expect("execute_command");
    let command_call = call("cmd", "execute_command", json!({ "program": "sh" }));
    let command_hints = command.presentation(&command_call);
    assert_eq!(command_hints.mode, ToolPresentationMode::Stream);
    assert_eq!(command_hints.title.as_deref(), Some("Execute command"));

    for name in ["spawn_subagent", "spawn_custom_subagent", "resume_subagent"] {
        let tool = registry.get(name).expect("subagent tool");
        let request = call("child", name, json!({}));
        let hints = tool.presentation(&request);
        assert_eq!(hints.mode, ToolPresentationMode::Reference, "{name}");
        assert_eq!(hints.title, None, "{name}");
        assert_eq!(hints.summary, None, "{name}");
    }
    for name in ["spawn_subagent", "spawn_custom_subagent"] {
        let tool = registry.get(name).expect("subagent tool");
        let request = call("named-child", name, json!({ "name": "  Research child  " }));
        let hints = tool.presentation(&request);
        assert_eq!(hints.mode, ToolPresentationMode::Reference, "{name}");
        assert_eq!(hints.title.as_deref(), Some("Research child"), "{name}");
        assert_eq!(hints.summary, None, "{name}");
    }

    let read = registry.get("read_file").expect("read_file");
    let read_call = call("read", "read_file", json!({ "path": "x" }));
    assert_eq!(
        read.presentation(&read_call).mode,
        ToolPresentationMode::Collapsible
    );
}

#[tokio::test]
async fn rejected_call_publishes_display_without_raw_start() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let _extension = init(&root).await;
    let caller = caller(&root);

    let mut started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_STARTED, ScopeFilter::All)
        .expect("presentation started subscription");
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");
    let mut raw_started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_STARTED, ScopeFilter::All)
        .expect("raw started subscription");

    let results = execute(
        &caller,
        vec![call("rejected-call", "missing_tool", json!({}))],
    )
    .await;
    assert!(results[0].is_error);

    let started = drain(&mut started);
    let completed = drain(&mut completed);
    assert_eq!(started.len(), 1);
    assert_eq!(completed.len(), 1);
    assert_eq!(started[0].call_id, "rejected-call");
    assert_eq!(started[0].name, "missing_tool");
    assert_eq!(started[0].session_id, SessionId::new("session-1"));
    assert_eq!(started[0].agent_id, AgentId::new("agent-1"));
    assert_eq!(started[0].turn_id, TurnId::new("turn-1"));
    assert!(started[0].is_root);
    assert_eq!(started[0].status, ToolPresentationStatus::Running);
    assert_eq!(started[0].mode, ToolPresentationMode::Collapsible);
    assert!(started[0].duration_ms.is_none());

    assert_eq!(completed[0].status, ToolPresentationStatus::Failed);
    assert!(completed[0].duration_ms.is_some());
    assert!(completed[0].revision > started[0].revision);
    assert!(drain(&mut raw_started).is_empty());
}

struct PresentedProbeTool {
    seen: Arc<Mutex<Option<ToolPresentation>>>,
}

#[async_trait]
impl Tool for PresentedProbeTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "presented_probe".to_string(),
            description: "records the presented handle".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    fn presentation(&self, _call: &ToolCallRequest) -> ToolPresentationHints {
        ToolPresentationHints {
            mode: ToolPresentationMode::Inline,
            title: Some("Probe".to_string()),
            summary: Some("probe summary".to_string()),
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        _arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        Ok("plain".to_string())
    }

    async fn execute_presented(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        _arguments: Map<String, Value>,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<String> {
        *self.seen.lock().expect("seen lock") = Some(presentation.snapshot());
        Ok("presented".to_string())
    }
}

#[tokio::test]
async fn managed_batch_publishes_start_and_keeps_handle_running() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let seen = Arc::new(Mutex::new(None));
    register_tool(&root, Arc::new(PresentedProbeTool { seen: Arc::clone(&seen) }))
        .expect("probe registration");
    let _extension = init(&root).await;
    let caller = caller(&root);

    let request = call("managed-call", "presented_probe", json!({}));
    let initial = ToolPresentation::running(
        SessionId::new("session-1"),
        AgentId::new("agent-1"),
        TurnId::new("turn-1"),
        "managed-exec-1".to_string(),
        Some("parent-exec-0".to_string()),
        false,
        &request,
    );
    let handle = ToolPresentationHandle::new(initial);

    let mut started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_STARTED, ScopeFilter::All)
        .expect("presentation started subscription");
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let executor = caller
        .require_service::<dyn ToolExecutor>()
        .expect("tool executor service");
    let results = executor
        .execute_batch_presented(
            &caller,
            "managed-batch".to_string(),
            vec![request],
            vec![handle.clone()],
        )
        .await
        .expect("managed batch");
    assert_eq!(results[0].output, "presented");

    let seen = seen.lock().expect("seen lock").clone().expect("tool invoked");
    assert_eq!(seen.execution_id, "managed-exec-1");
    assert_eq!(seen.parent_execution_id.as_deref(), Some("parent-exec-0"));
    assert!(!seen.is_root);
    assert_eq!(seen.mode, ToolPresentationMode::Inline);
    assert_eq!(seen.title, "Probe");
    assert_eq!(seen.summary, "probe summary");
    assert_eq!(seen.status, ToolPresentationStatus::Running);

    let started = drain(&mut started);
    assert_eq!(started.len(), 1);
    assert_eq!(started[0].execution_id, "managed-exec-1");
    assert_eq!(started[0].call_id, "managed-call");
    assert_eq!(started[0].mode, ToolPresentationMode::Inline);
    assert_eq!(started[0].title, "Probe");
    assert_eq!(started[0].summary, "probe summary");
    assert_eq!(started[0].status, ToolPresentationStatus::Running);

    let snapshot = handle.snapshot();
    assert_eq!(snapshot.status, ToolPresentationStatus::Running);
    assert!(snapshot.duration_ms.is_none());
    assert!(drain(&mut completed).is_empty());
}

struct PresentedSpawner {
    seen_execution_id: Mutex<Option<String>>,
    seen_parent_execution_id: Mutex<Option<Option<String>>>,
    presented_calls: AtomicUsize,
    plain_calls: AtomicUsize,
    resume_presented_calls: AtomicUsize,
    resume_plain_calls: AtomicUsize,
    last_resume: Mutex<Option<SubagentResume>>,
}

impl PresentedSpawner {
    fn new() -> Self {
        Self {
            seen_execution_id: Mutex::new(None),
            seen_parent_execution_id: Mutex::new(None),
            presented_calls: AtomicUsize::new(0),
            plain_calls: AtomicUsize::new(0),
            resume_presented_calls: AtomicUsize::new(0),
            resume_plain_calls: AtomicUsize::new(0),
            last_resume: Mutex::new(None),
        }
    }
}

#[async_trait]
impl SubagentSpawner for PresentedSpawner {
    async fn run_subagent(
        &self,
        _parent_scope: &Scope,
        _captured_policy: Option<&WorkspacePolicy>,
        _spec: SubagentSpec,
    ) -> CoreResult<SubagentResult> {
        self.plain_calls.fetch_add(1, Ordering::SeqCst);
        Ok(SubagentResult {
            child_agent_id: AgentId::new("actual-child"),
            status: rcode_protocol::TurnCompletionStatus::Completed,
            output: "plain child output".to_string(),
            total_usage: TokenUsage::default(),
        })
    }

    async fn run_subagent_presented(
        &self,
        _parent_scope: &Scope,
        _captured_policy: Option<&WorkspacePolicy>,
        _spec: SubagentSpec,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        self.presented_calls.fetch_add(1, Ordering::SeqCst);
        let snapshot = presentation.snapshot();
        *self.seen_execution_id.lock().expect("execution id lock") =
            Some(snapshot.execution_id);
        *self.seen_parent_execution_id.lock().expect("parent lock") =
            Some(snapshot.parent_execution_id);
        presentation.add_child(AgentId::new("actual-child"));
        Ok(SubagentResult {
            child_agent_id: AgentId::new("actual-child"),
            status: rcode_protocol::TurnCompletionStatus::Completed,
            output: "presented child output".to_string(),
            total_usage: TokenUsage::default(),
        })
    }

    async fn run_subagents_parallel(
        &self,
        _parent_scope: &Scope,
        _captured_policy: Option<&WorkspacePolicy>,
        _specs: Vec<SubagentSpec>,
    ) -> CoreResult<Vec<SubagentResult>> {
        Ok(Vec::new())
    }

    async fn resume_subagent(
        &self,
        _parent_scope: &Scope,
        _captured_policy: Option<&WorkspacePolicy>,
        resume: SubagentResume,
    ) -> CoreResult<SubagentResult> {
        self.resume_plain_calls.fetch_add(1, Ordering::SeqCst);
        *self.last_resume.lock().expect("resume lock") = Some(resume);
        Ok(SubagentResult {
            child_agent_id: AgentId::new("actual-child"),
            status: rcode_protocol::TurnCompletionStatus::Completed,
            output: "plain resumed output".to_string(),
            total_usage: TokenUsage::default(),
        })
    }

    async fn resume_subagent_presented(
        &self,
        _parent_scope: &Scope,
        _captured_policy: Option<&WorkspacePolicy>,
        resume: SubagentResume,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        self.resume_presented_calls.fetch_add(1, Ordering::SeqCst);
        *self.last_resume.lock().expect("resume lock") = Some(resume);
        let snapshot = presentation.snapshot();
        *self.seen_execution_id.lock().expect("execution id lock") =
            Some(snapshot.execution_id);
        *self.seen_parent_execution_id.lock().expect("parent lock") =
            Some(snapshot.parent_execution_id);
        presentation.configure(ToolPresentationHints {
            mode: ToolPresentationMode::Reference,
            title: Some("Registered child".to_string()),
            summary: None,
        });
        presentation.add_child(AgentId::new("actual-child"));
        Ok(SubagentResult {
            child_agent_id: AgentId::new("actual-child"),
            status: rcode_protocol::TurnCompletionStatus::Completed,
            output: "presented resumed output".to_string(),
            total_usage: TokenUsage::default(),
        })
    }

    fn available_roles(&self) -> Vec<SubagentRoleInfo> {
        vec![SubagentRoleInfo {
            name: "researcher".to_string(),
            description: "Researches".to_string(),
        }]
    }
}

#[tokio::test]
async fn spawn_subagent_passes_exact_handle_and_retains_actual_child_reference() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let spawner = Arc::new(PresentedSpawner::new());
    let service: Arc<dyn SubagentSpawner> = spawner.clone();
    root.register_service::<dyn SubagentSpawner>(service)
        .expect("spawner service");
    let extension = init(&root).await;
    common::post_init(&extension, &root).await;
    let caller = caller(&root);

    let mut started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_STARTED, ScopeFilter::All)
        .expect("presentation started subscription");
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let results = execute(
        &caller,
        vec![call(
            "child-call",
            "spawn_subagent",
            json!({ "role": "researcher", "task": "do the work" }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(results[0].output.starts_with("child agent id: actual-child\n"));

    let started = drain(&mut started);
    let completed = drain(&mut completed);
    assert_eq!(started.len(), 1);
    assert_eq!(completed.len(), 1);
    assert_eq!(started[0].mode, ToolPresentationMode::Reference);
    assert_eq!(completed[0].status, ToolPresentationStatus::Succeeded);
    assert!(
        completed[0].content.is_none(),
        "reference presentation must not repeat the bridge body"
    );
    assert_eq!(
        spawner.seen_execution_id.lock().expect("execution id lock").as_deref(),
        Some(started[0].execution_id.as_str())
    );
    assert_eq!(
        *spawner.seen_parent_execution_id.lock().expect("parent lock"),
        Some(None)
    );
    assert_eq!(spawner.presented_calls.load(Ordering::SeqCst), 1);
    assert_eq!(spawner.plain_calls.load(Ordering::SeqCst), 0);
    assert!(
        completed[0].references.iter().any(|reference| matches!(
            reference,
            ToolReference::Subagent { child_agent_id } if child_agent_id == &AgentId::new("actual-child")
        )),
        "expected actual child reference, got {:?}",
        completed[0].references
    );
}

#[tokio::test]
async fn resume_subagent_uses_registered_name_at_admission_and_retains_reference() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let spawner = Arc::new(PresentedSpawner::new());
    let service: Arc<dyn SubagentSpawner> = spawner.clone();
    root.register_service::<dyn SubagentSpawner>(service)
        .expect("spawner service");
    let extension = init(&root).await;
    common::post_init(&extension, &root).await;
    let caller = caller(&root);

    let mut started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_STARTED, ScopeFilter::All)
        .expect("presentation started subscription");
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let results = execute(
        &caller,
        vec![call(
            "resume-call",
            "resume_subagent",
            json!({ "agent_id": "registered-child", "task": "continue the work" }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(results[0].output.starts_with("child agent id: actual-child\n"));

    let started = drain(&mut started);
    let completed = drain(&mut completed);
    assert_eq!(started.len(), 1);
    assert_eq!(completed.len(), 1);
    assert_eq!(started[0].name, "resume_subagent");
    assert_eq!(started[0].mode, ToolPresentationMode::Reference);
    assert_eq!(started[0].title, "resume_subagent");
    assert_eq!(started[0].summary, "running");
    assert!(started[0].content.is_none());
    assert_eq!(completed[0].status, ToolPresentationStatus::Succeeded);
    assert_eq!(completed[0].title, "Registered child");
    assert_eq!(completed[0].summary, "succeeded");
    assert!(completed[0].content.is_none());
    assert!(completed[0].references.iter().any(|reference| matches!(
        reference,
        ToolReference::Subagent { child_agent_id }
            if child_agent_id == &AgentId::new("actual-child")
    )));
    assert_eq!(
        spawner.seen_execution_id.lock().expect("execution id lock").as_deref(),
        Some(started[0].execution_id.as_str())
    );
    assert_eq!(spawner.resume_presented_calls.load(Ordering::SeqCst), 1);
    assert_eq!(spawner.resume_plain_calls.load(Ordering::SeqCst), 0);
    let resume = spawner.last_resume.lock().expect("resume lock").clone().expect("resume");
    assert_eq!(resume.agent_id, AgentId::new("registered-child"));
    assert_eq!(resume.task.as_deref(), Some("continue the work"));
}

#[tokio::test]
async fn child_launch_presentation_titles_use_trimmed_name_only_for_new_launches() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({ "enable_custom_subagent": true }),
    )));
    let spawner = Arc::new(PresentedSpawner::new());
    let service: Arc<dyn SubagentSpawner> = spawner.clone();
    root.register_service::<dyn SubagentSpawner>(service)
        .expect("spawner service");
    let extension = init(&root).await;
    common::post_init(&extension, &root).await;

    let registry = common::registry(&root);
    for tool_name in ["spawn_subagent", "spawn_custom_subagent"] {
        let definition = registry
            .get(tool_name)
            .expect("visible subagent tool")
            .definition();
        let name_parameter = definition
            .parameters
            .iter()
            .find(|parameter| parameter.name == "name")
            .expect("name parameter");
        assert!(!name_parameter.required, "{tool_name}");
        assert_eq!(name_parameter.param_type, ParamType::String, "{tool_name}");
        assert!(
            definition
                .raw_json_schema
                .as_ref()
                .expect("subagent JSON Schema")["properties"]
                .get("name")
                .is_some(),
            "{tool_name}"
        );
    }

    let caller = caller(&root);
    let mut started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_STARTED, ScopeFilter::All)
        .expect("presentation started subscription");

    let cases = [
        (
            "spawn-named",
            "spawn_subagent",
            json!({
                "role": "researcher",
                "task": "do the work",
                "name": "  Research child  "
            }),
            "Research child",
        ),
        (
            "spawn-blank-name",
            "spawn_subagent",
            json!({
                "role": "researcher",
                "task": "do the work",
                "name": " \t "
            }),
            "spawn_subagent",
        ),
        (
            "spawn-unnamed",
            "spawn_subagent",
            json!({ "role": "researcher", "task": "do the work" }),
            "spawn_subagent",
        ),
        (
            "custom-named",
            "spawn_custom_subagent",
            json!({
                "task": "do the work",
                "name": "  Custom child  "
            }),
            "Custom child",
        ),
        (
            "custom-blank-name",
            "spawn_custom_subagent",
            json!({ "task": "do the work", "name": "\n\t" }),
            "spawn_custom_subagent",
        ),
        (
            "custom-unnamed",
            "spawn_custom_subagent",
            json!({ "task": "do the work" }),
            "spawn_custom_subagent",
        ),
        (
            "resume-task",
            "resume_subagent",
            json!({
                "agent_id": "registered-child",
                "task": "replacement task is not a title"
            }),
            "resume_subagent",
        ),
        (
            "resume-retry",
            "resume_subagent",
            json!({ "agent_id": "registered-child" }),
            "resume_subagent",
        ),
    ];

    for (call_id, tool_name, arguments, expected_title) in cases {
        let results = execute(&caller, vec![call(call_id, tool_name, arguments)]).await;
        assert!(!results[0].is_error, "{call_id}: {}", results[0].output);
        let events = drain(&mut started);
        assert_eq!(events.len(), 1, "{call_id}");
        let presentation = &events[0];
        assert_eq!(presentation.call_id, call_id);
        assert_eq!(presentation.name, tool_name, "{call_id}");
        assert_eq!(presentation.mode, ToolPresentationMode::Reference, "{call_id}");
        assert_eq!(presentation.title, expected_title, "{call_id}");
        assert_eq!(presentation.summary, "running", "{call_id}");
        assert!(presentation.content.is_none(), "{call_id}");
    }
}

struct BlockingPresentedTool {
    started: Arc<Notify>,
}

#[async_trait]
impl Tool for BlockingPresentedTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "blocking_presented".to_string(),
            description: "waits forever".to_string(),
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
        self.started.notify_one();
        std::future::pending::<()>().await;
        Ok(String::new())
    }
}

#[tokio::test]
async fn standalone_cancellation_seals_presentation_as_cancelled() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let started = Arc::new(Notify::new());
    register_tool(
        &root,
        Arc::new(BlockingPresentedTool { started: Arc::clone(&started) }),
    )
    .expect("blocking tool registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let handle = tokio::spawn({
        let caller = caller.clone();
        async move {
            execute(
                &caller,
                vec![call("blocking-call", "blocking_presented", json!({}))],
            )
            .await
        }
    });
    started.notified().await;
    caller.cancel();

    let results = handle.await.expect("batch task");
    assert!(results[0].is_error);
    let completed = drain(&mut completed);
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].status, ToolPresentationStatus::Cancelled);
    assert!(completed[0].duration_ms.is_some());
}

#[cfg(unix)]
#[tokio::test]
async fn streaming_command_publishes_replacement_updates_and_standalone_completion() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({ "allowed_commands": ["sh"], "max_output_bytes": 4_096 }),
    )));
    let _extension = init(&root).await;
    let caller = caller(&root);

    let mut started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_STARTED, ScopeFilter::All)
        .expect("presentation started subscription");
    let mut updated = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_UPDATED, ScopeFilter::All)
        .expect("presentation updated subscription");
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");
    let mut raw_completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("raw completed subscription");

    let results = execute(
        &caller,
        vec![call(
            "stream-call",
            "execute_command",
            json!({ "program": "sh", "args": ["-c", "printf alpha; printf beta"] }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "alphabeta");

    let started = drain(&mut started);
    let updated = drain(&mut updated);
    let completed = drain(&mut completed);
    assert_eq!(started.len(), 1);
    assert!(!updated.is_empty(), "expected streaming replacement updates");
    assert_eq!(completed.len(), 1);

    assert_eq!(started[0].mode, ToolPresentationMode::Stream);
    assert_eq!(started[0].title, "Execute command");
    assert_eq!(started[0].status, ToolPresentationStatus::Running);
    assert_eq!(started[0].call_id, "stream-call");
    assert!(started[0].duration_ms.is_none());

    let mut revision = started[0].revision;
    for update in &updated {
        assert_eq!(update.execution_id, started[0].execution_id);
        assert_eq!(update.call_id, "stream-call");
        assert_eq!(update.status, ToolPresentationStatus::Running);
        assert!(update.revision > revision);
        revision = update.revision;
    }
    assert_eq!(completed[0].status, ToolPresentationStatus::Succeeded);
    assert!(completed[0].duration_ms.is_some());
    assert!(completed[0].revision > revision);
    assert!(!completed[0].truncated);

    let raw = drain(&mut raw_completed);
    assert_eq!(raw.len(), 1);
    assert_eq!(raw[0].result, results[0]);
}

fn mark_result_error<'a>(
    _scope: &'a Scope,
    payload: &'a mut ToolResultHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    Box::pin(async move {
        payload.result.is_error = true;
        Ok(HookOutcome::Continue)
    })
}

#[tokio::test]
async fn rejected_known_tool_keeps_generic_hints_without_raw_start() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let _extension = init(&root).await;
    let caller = caller(&root);

    let mut started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_STARTED, ScopeFilter::All)
        .expect("presentation started subscription");
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");
    let mut raw_started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_STARTED, ScopeFilter::All)
        .expect("raw started subscription");

    let results = execute(
        &caller,
        vec![call("bad-args", "execute_command", json!({}))],
    )
    .await;
    assert!(results[0].is_error);

    let started = drain(&mut started);
    let completed = drain(&mut completed);
    assert_eq!(started.len(), 1);
    assert_eq!(completed.len(), 1);
    assert_eq!(started[0].mode, ToolPresentationMode::Collapsible);
    assert_eq!(started[0].title, "execute_command");
    assert_eq!(started[0].summary, "running");
    assert_eq!(completed[0].status, ToolPresentationStatus::Failed);
    assert_eq!(completed[0].title, "execute_command");
    assert_eq!(completed[0].summary, "failed");
    assert!(drain(&mut raw_started).is_empty());
}

#[tokio::test]
async fn rejected_child_launch_keeps_canonical_title_and_status_summary() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let spawner: Arc<dyn SubagentSpawner> = Arc::new(common::SpawnerMock::default());
    root.register_service::<dyn SubagentSpawner>(spawner)
        .expect("spawner service");
    let extension = init(&root).await;
    common::post_init(&extension, &root).await;
    let caller = caller(&root);

    let mut started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_STARTED, ScopeFilter::All)
        .expect("presentation started subscription");
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");
    let mut raw_started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_STARTED, ScopeFilter::All)
        .expect("raw started subscription");

    let results = execute(
        &caller,
        vec![
            call(
                "rejected-spawn",
                "spawn_subagent",
                json!({ "task": "delegate", "name": "Named child" }),
            ),
            call("rejected-resume", "resume_subagent", json!({})),
        ],
    )
    .await;
    assert_eq!(results.len(), 2);
    assert!(results[0].is_error);
    assert!(results[0].output.contains("invalid tool arguments"));
    assert!(results[1].is_error);
    assert!(results[1].output.contains("invalid tool arguments"));

    let started = drain(&mut started);
    let completed = drain(&mut completed);
    assert_eq!(started.len(), 2);
    assert_eq!(completed.len(), 2);
    for (call_id, tool_name) in [
        ("rejected-spawn", "spawn_subagent"),
        ("rejected-resume", "resume_subagent"),
    ] {
        let start = started
            .iter()
            .find(|presentation| presentation.call_id == call_id)
            .expect("started presentation");
        assert_eq!(start.name, tool_name);
        assert_eq!(start.title, tool_name);
        assert_eq!(start.summary, "running");
        assert_eq!(start.mode, ToolPresentationMode::Collapsible);
        assert_eq!(start.status, ToolPresentationStatus::Running);

        let done = completed
            .iter()
            .find(|presentation| presentation.call_id == call_id)
            .expect("completed presentation");
        assert_eq!(done.name, tool_name);
        assert_eq!(done.title, tool_name);
        assert_eq!(done.summary, "failed");
        assert_eq!(done.status, ToolPresentationStatus::Failed);
    }
    assert!(drain(&mut raw_started).is_empty());
}

#[tokio::test]
async fn managed_foreign_handle_is_rejected_before_events() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    register_tool(&root, Arc::new(common::EchoTool::new("echo"))).expect("echo registration");
    let _extension = init(&root).await;
    let caller = caller(&root);

    let request = call("call-1", "echo", json!({ "tag": "x" }));
    let foreign = ToolPresentationHandle::new(ToolPresentation::running(
        SessionId::new("other-session"),
        AgentId::new("agent-1"),
        TurnId::new("turn-1"),
        "foreign-exec-1".to_string(),
        None,
        true,
        &request,
    ));
    let mut requested = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_BATCH_REQUESTED, ScopeFilter::All)
        .expect("batch requested subscription");
    let mut started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_STARTED, ScopeFilter::All)
        .expect("presentation started subscription");

    let executor = caller
        .require_service::<dyn ToolExecutor>()
        .expect("tool executor service");
    let error = executor
        .execute_batch_presented(
            &caller,
            "foreign-batch".to_string(),
            vec![request],
            vec![foreign],
        )
        .await
        .expect_err("foreign presentation handle must be rejected");
    assert!(error.to_string().contains("presentation"));
    assert!(drain(&mut requested).is_empty());
    assert!(drain(&mut started).is_empty());
}

#[tokio::test]
async fn managed_duplicate_handle_is_rejected_before_events() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    register_tool(&root, Arc::new(common::EchoTool::new("echo"))).expect("echo registration");
    let _extension = init(&root).await;
    let caller = caller(&root);

    let request = call("same-call", "echo", json!({ "tag": "x" }));
    let handle = ToolPresentationHandle::new(ToolPresentation::running(
        SessionId::new("session-1"),
        AgentId::new("agent-1"),
        TurnId::new("turn-1"),
        "duplicate-exec-1".to_string(),
        None,
        true,
        &request,
    ));
    let mut requested = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_BATCH_REQUESTED, ScopeFilter::All)
        .expect("batch requested subscription");

    let executor = caller
        .require_service::<dyn ToolExecutor>()
        .expect("tool executor service");
    let error = executor
        .execute_batch_presented(
            &caller,
            "duplicate-batch".to_string(),
            vec![request.clone(), request],
            vec![handle.clone(), handle],
        )
        .await
        .expect_err("duplicate presentation handle must be rejected");
    assert!(error.to_string().contains("presentation"));
    assert!(drain(&mut requested).is_empty());
}

#[tokio::test]
async fn after_hook_error_override_seals_standalone_presentation_failed() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    register_tool(&root, Arc::new(common::EchoTool::new("echo"))).expect("echo registration");
    root.hooks()
        .register(&hooks::TOOL_AFTER_EXECUTE, 0, mark_result_error)
        .expect("after_execute hook registration");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let results = execute(
        &caller,
        vec![call("hook-error", "echo", json!({ "tag": "x" }))],
    )
    .await;
    assert!(results[0].is_error);

    let completed = drain(&mut completed);
    assert_eq!(completed.len(), 1);
    assert_eq!(completed[0].status, ToolPresentationStatus::Failed);
    assert!(completed[0].duration_ms.is_some());
}

#[tokio::test]
async fn repeated_call_ids_get_distinct_standalone_execution_ids() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    register_tool(&root, Arc::new(common::EchoTool::new("echo"))).expect("echo registration");
    let _extension = init(&root).await;
    let caller = caller(&root);

    let mut started = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_STARTED, ScopeFilter::All)
        .expect("presentation started subscription");
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let results = execute(
        &caller,
        vec![
            call("same-id", "echo", json!({ "tag": "one" })),
            call("same-id", "echo", json!({ "tag": "two" })),
        ],
    )
    .await;
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|result| !result.is_error));

    let started = drain(&mut started);
    let completed = drain(&mut completed);
    assert_eq!(started.len(), 2);
    assert_eq!(completed.len(), 2);
    assert_ne!(started[0].execution_id, started[1].execution_id);
    for done in &completed {
        assert_eq!(done.call_id, "same-id");
        assert_eq!(done.status, ToolPresentationStatus::Succeeded);
        assert!(
            started
                .iter()
                .any(|start| start.execution_id == done.execution_id),
            "completed execution '{}' has no matching start",
            done.execution_id
        );
    }
}

#[tokio::test]
async fn managed_batch_rejects_unaligned_presentations_before_side_effects() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mut requested = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_BATCH_REQUESTED, ScopeFilter::All)
        .expect("batch requested subscription");

    let executor = caller
        .require_service::<dyn ToolExecutor>()
        .expect("tool executor service");
    let error = executor
        .execute_batch_presented(
            &caller,
            "mismatch".to_string(),
            vec![call("call-1", "read_file", json!({ "path": "x" }))],
            Vec::new(),
        )
        .await
        .expect_err("unaligned presentation handles must be rejected");
    assert!(error.to_string().contains("presentation"));
    assert!(drain(&mut requested).is_empty());
}

#[tokio::test]
async fn resume_subagent_child_capture_suppresses_reference_body() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let spawner = Arc::new(PresentedSpawner::new());
    let service: Arc<dyn SubagentSpawner> = spawner.clone();
    root.register_service::<dyn SubagentSpawner>(service)
        .expect("spawner service");
    let extension = init(&root).await;
    common::post_init(&extension, &root).await;
    let caller = caller(&root);
    let sink = Arc::new(ReferenceCaptureSink::default());
    caller.set_local(
        &keys::CHILD_DISPLAY_SINK,
        sink.clone() as Arc<dyn ChildDisplaySink>,
    );

    let results = execute(
        &caller,
        vec![call(
            "resume-capture",
            "resume_subagent",
            json!({ "agent_id": "registered-child" }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(
        results[0].output.contains("presented resumed output"),
        "actual result must retain the child body: {}",
        results[0].output
    );

    let events = sink.0.lock().expect("reference sink lock").clone();
    assert_eq!(events.len(), 2, "expected start and completion only: {events:?}");
    match &events[1] {
        CapturedReferenceEvent::Completed {
            call_id,
            output,
            is_error,
            presentation,
        } => {
            assert_eq!(call_id, "resume-capture");
            assert!(
                output.is_empty(),
                "reference bridge body must not reach capture"
            );
            assert!(!is_error);
            let presentation = presentation.as_ref().expect("completed presentation");
            assert_eq!(presentation.mode, ToolPresentationMode::Reference);
            assert!(presentation.content.is_none());
            assert!(presentation.references.iter().any(|reference| matches!(
                reference,
                ToolReference::Subagent { child_agent_id }
                    if child_agent_id == &AgentId::new("actual-child")
            )));
        }
        other => panic!("expected completed event, got {other:?}"),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum CapturedReferenceEvent {
    Started {
        call_id: String,
        name: String,
        presentation: Option<ToolPresentation>,
    },
    Chunk {
        call_id: String,
        text: String,
        presentation: Option<ToolPresentation>,
    },
    Completed {
        call_id: String,
        output: String,
        is_error: bool,
        presentation: Option<ToolPresentation>,
    },
}

#[derive(Default)]
struct ReferenceCaptureSink(Mutex<Vec<CapturedReferenceEvent>>);

impl ChildDisplaySink for ReferenceCaptureSink {
    fn record(&self, event: ChildDisplayEvent<'_>) {
        let captured = match event {
            ChildDisplayEvent::ToolStarted { event, presentation } => {
                CapturedReferenceEvent::Started {
                    call_id: event.call.id.clone(),
                    name: event.call.name.clone(),
                    presentation: presentation.cloned(),
                }
            }
            ChildDisplayEvent::ToolChunk { event, presentation } => {
                CapturedReferenceEvent::Chunk {
                    call_id: event.call_id.clone(),
                    text: event.chunk.clone(),
                    presentation: presentation.cloned(),
                }
            }
            ChildDisplayEvent::ToolCompleted { event, presentation } => {
                CapturedReferenceEvent::Completed {
                    call_id: event.result.call_id.clone(),
                    output: event.result.output.clone(),
                    is_error: event.result.is_error,
                    presentation: presentation.cloned(),
                }
            }
            _ => return,
        };
        self.0.lock().expect("reference sink lock").push(captured);
    }
}

#[tokio::test]
async fn spawn_subagent_child_capture_suppresses_reference_body_and_supplies_presentation() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let root = Scope::new_root(config_document(section(&workspace)));
    let spawner = Arc::new(PresentedSpawner::new());
    let service: Arc<dyn SubagentSpawner> = spawner.clone();
    root.register_service::<dyn SubagentSpawner>(service)
        .expect("spawner service");
    let extension = init(&root).await;
    common::post_init(&extension, &root).await;
    let caller = caller(&root);
    let sink = Arc::new(ReferenceCaptureSink::default());
    caller.set_local(
        &keys::CHILD_DISPLAY_SINK,
        sink.clone() as Arc<dyn ChildDisplaySink>,
    );

    let results = execute(
        &caller,
        vec![call(
            "child-capture",
            "spawn_subagent",
            json!({ "role": "researcher", "task": "do the work" }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(
        results[0].output.contains("presented child output"),
        "actual result must retain the child body: {}",
        results[0].output
    );

    let events = sink.0.lock().expect("reference sink lock").clone();
    assert_eq!(
        events.len(),
        2,
        "expected start and completion only: {events:?}"
    );
    match &events[0] {
        CapturedReferenceEvent::Started {
            call_id,
            name,
            presentation,
        } => {
            assert_eq!(call_id, "child-capture");
            assert_eq!(name, "spawn_subagent");
            let presentation = presentation.as_ref().expect("started presentation");
            assert_eq!(presentation.mode, ToolPresentationMode::Reference);
            assert!(presentation.content.is_none());
        }
        other => panic!("expected started event, got {other:?}"),
    }
    match &events[1] {
        CapturedReferenceEvent::Completed {
            call_id,
            output,
            is_error,
            presentation,
        } => {
            assert_eq!(call_id, "child-capture");
            assert!(
                output.is_empty(),
                "reference bridge body must not reach capture"
            );
            assert!(!is_error);
            let presentation = presentation.as_ref().expect("completed presentation");
            assert_eq!(presentation.mode, ToolPresentationMode::Reference);
            assert!(presentation.content.is_none());
            assert!(
                presentation.references.iter().any(|reference| matches!(
                    reference,
                    ToolReference::Subagent { child_agent_id }
                        if child_agent_id == &AgentId::new("actual-child")
                )),
                "expected trusted child reference, got {:?}",
                presentation.references
            );
        }
        other => panic!("expected completed event, got {other:?}"),
    }
}
