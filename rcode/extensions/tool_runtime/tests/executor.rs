//! `TOOL-ACC-02` / `TOOL-ACC-04` / `TOOL-ACC-05`: bounded concurrency, deterministic result
//! order, caller cancellation and timeout propagation, and Unicode scalar output caps.
//!
//! CTR-INV-07: deterministic synchronization via `Semaphore`/`Notify` and bounded verification
//! deadlines; no arbitrary sleeps and no global state.

mod common;

use async_trait::async_trait;
use common::{
    call, caller, caller_with_policy, caller_with_session_directory, config_document, execute, init,
    policy, register_tool, section, section_with, EchoTool, LongOutputTool, SpawnerMock,
};
use rcode_core::{CoreError, CoreResult, Scope, ScopeFilter};
use rcode_protocol::{
    topics, AgentId, ParamType, ParameterSpec, SessionId, SubagentSpawner, Tool, ToolDefinition,
    ToolPresentationHints, ToolPresentationMode, ToolPresentationStatus, ToolRegistry, TurnId,
    WorkspacePolicy,
};
use serde_json::{json, Map, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::{Barrier, Notify, Semaphore};

struct Gate {
    started: Semaphore,
    completed: Semaphore,
    gates: Mutex<HashMap<String, Arc<Notify>>>,
}

impl Gate {
    fn new() -> Self {
        Self {
            started: Semaphore::new(0),
            completed: Semaphore::new(0),
            gates: Mutex::new(HashMap::new()),
        }
    }

    fn gate(&self, tag: &str) -> Arc<Notify> {
        self.gates
            .lock()
            .unwrap()
            .entry(tag.to_string())
            .or_insert_with(|| Arc::new(Notify::new()))
            .clone()
    }

    async fn wait_started(&self) {
        self.started.acquire().await.unwrap().forget();
    }

    fn release(&self, tag: &str) {
        self.gate(tag).notify_one();
    }

    async fn wait_completed(&self) {
        self.completed.acquire().await.unwrap().forget();
    }
}

struct GatedTool {
    gate: Arc<Gate>,
}

#[async_trait]
impl Tool for GatedTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "gated".to_string(),
            description: "waits for an explicit release".to_string(),
            parameters: vec![ParameterSpec {
                name: "tag".to_string(),
                description: "release key".to_string(),
                param_type: ParamType::String,
                required: true,
                default: None,
            }],
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        let tag = arguments
            .get("tag")
            .and_then(Value::as_str)
            .unwrap_or("missing")
            .to_string();
        let gate = self.gate.gate(&tag);
        self.gate.started.add_permits(1);
        gate.notified().await;
        self.gate.completed.add_permits(1);
        Ok(tag)
    }
}

#[tokio::test]
async fn results_preserve_request_order_when_later_calls_finish_first() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({ "max_parallel_calls": 2 }),
    )));
    let gate = Arc::new(Gate::new());
    register_tool(&root, Arc::new(GatedTool { gate: Arc::clone(&gate) })).expect("gated tool");
    let _extension = init(&root).await;
    let caller = caller(&root);

    let calls = vec![
        call("a", "gated", json!({ "tag": "a" })),
        call("b", "gated", json!({ "tag": "b" })),
    ];
    let handle = tokio::spawn({
        let caller = caller.clone();
        async move { execute(&caller, calls).await }
    });

    gate.wait_started().await;
    gate.wait_started().await;
    gate.release("b");
    gate.wait_completed().await;
    gate.release("a");

    let results = handle.await.expect("batch task");
    assert!(results.iter().all(|result| !result.is_error));
    assert_eq!(
        results
            .iter()
            .map(|result| result.output.as_str())
            .collect::<Vec<_>>(),
        vec!["a", "b"]
    );
}

struct ConcurrencyProbe {
    barrier: Arc<Barrier>,
    current: Arc<AtomicUsize>,
    max: Arc<AtomicUsize>,
}

#[async_trait]
impl Tool for ConcurrencyProbe {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "concurrency_probe".to_string(),
            description: "records maximum concurrent execution".to_string(),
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
        let observed = self.current.fetch_add(1, Ordering::SeqCst) + 1;
        self.max.fetch_max(observed, Ordering::SeqCst);
        self.barrier.wait().await;
        self.current.fetch_sub(1, Ordering::SeqCst);
        Ok(format!("observed:{observed}"))
    }
}

#[tokio::test]
async fn bounded_concurrency_never_exceeds_max_parallel_calls() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({ "max_parallel_calls": 2 }),
    )));
    let probe = Arc::new(ConcurrencyProbe {
        barrier: Arc::new(Barrier::new(2)),
        current: Arc::new(AtomicUsize::new(0)),
        max: Arc::new(AtomicUsize::new(0)),
    });
    register_tool(&root, probe.clone()).expect("probe tool");
    let _extension = init(&root).await;
    let caller = caller(&root);

    let calls = (0..4)
        .map(|index| call(&format!("call-{index}"), "concurrency_probe", json!({})))
        .collect::<Vec<_>>();
    let results = tokio::time::timeout(Duration::from_secs(5), execute(&caller, calls))
        .await
        .expect("batched probes completed");

    assert_eq!(results.len(), 4);
    assert!(results.iter().all(|result| !result.is_error));
    assert_eq!(probe.max.load(Ordering::SeqCst), 2);
}

struct BlockingTool {
    started: Arc<Notify>,
}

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
        _workspace_policy: &WorkspacePolicy,
        _arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.started.notify_one();
        std::future::pending::<()>().await;
        Ok(String::new())
    }
}

struct CapturePolicyTool {
    captured: Arc<Mutex<Vec<WorkspacePolicy>>>,
}

#[async_trait]
impl Tool for CapturePolicyTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "capture_policy".to_string(),
            description: "captures the policy passed to an external tool".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        _arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.captured.lock().unwrap().push(workspace_policy.clone());
        Ok("captured".to_string())
    }
}

#[tokio::test]
async fn dot_workspace_root_resolves_against_the_process_base() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section(&workspace)));
    let captured = Arc::new(Mutex::new(Vec::new()));
    register_tool(&root, Arc::new(EchoTool::new("echo"))).expect("custom tool registration");
    register_tool(
        &root,
        Arc::new(CapturePolicyTool { captured: Arc::clone(&captured) }),
    )
    .expect("policy capture tool registration");
    let _extension = init(&root).await;
    let caller = caller_with_session_directory(&root, None);
    caller.set_local(
        &rcode_protocol::keys::WORKSPACE_POLICY,
        policy(
            Vec::new(),
            std::path::PathBuf::from("."),
            5_000,
            4_096,
        ),
    );

    let results = execute(
        &caller,
        vec![
            call("1", "echo", json!({ "tag": "dot" })),
            call("2", "capture_policy", json!({})),
        ],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "echo:dot");
    assert_eq!(results[1].output, "captured");
    assert_eq!(
        captured.lock().unwrap()[0].base_directory.as_deref(),
        None,
        "legacy sessions with no directory keep the process-base fallback",
    );
}

#[tokio::test]
async fn relative_boundaries_use_each_sessions_directory() {
    let temp = TempDir::new().expect("temp dir");
    let first_base = temp.path().join("first");
    let second_base = temp.path().join("second");
    for (base, content) in [(&first_base, "first"), (&second_base, "second")] {
        let workspace = base.join("outer").join("workspace");
        std::fs::create_dir_all(&workspace).expect("session workspace");
        std::fs::write(workspace.join("session.txt"), content).expect("session fixture file");
    }
    let first_base = first_base.canonicalize().expect("first session directory");
    let second_base = second_base.canonicalize().expect("second session directory");

    let root = Scope::new_root(config_document(section(std::path::Path::new("."))));
    let captured = Arc::new(Mutex::new(Vec::new()));
    register_tool(
        &root,
        Arc::new(CapturePolicyTool { captured: Arc::clone(&captured) }),
    )
    .expect("policy capture tool registration");
    let _extension = init(&root).await;

    let make_caller = |base: &std::path::Path| {
        let caller = caller_with_session_directory(&root, Some(base.to_path_buf()));
        caller.set_local(
            &rcode_protocol::keys::WORKSPACE_POLICY,
            policy(
                vec![std::path::PathBuf::from("outer")],
                std::path::PathBuf::from("outer/workspace"),
                5_000,
                4_096,
            ),
        );
        caller
    };
    let first_caller = make_caller(&first_base);
    let second_caller = make_caller(&second_base);

    for (caller, expected) in [(&first_caller, "first"), (&second_caller, "second")] {
        let results = execute(
            caller,
            vec![
                call("read", "read", json!({ "path": "session.txt" })),
                call("capture", "capture_policy", json!({})),
            ],
        )
        .await;
        assert!(!results[0].is_error, "{}", results[0].output);
        assert_eq!(results[0].output, expected);
        assert_eq!(results[1].output, "captured");
    }

    let captured = captured.lock().unwrap();
    assert_eq!(captured.len(), 2);
    assert_eq!(captured[0].base_directory.as_deref(), Some(first_base.as_path()));
    assert_eq!(captured[1].base_directory.as_deref(), Some(second_base.as_path()));
    assert_eq!(
        captured[0].ancestor_roots.as_ref(),
        &[std::path::PathBuf::from("outer")],
    );
    assert_eq!(
        captured[0].workspace_root,
        std::path::PathBuf::from("outer/workspace"),
    );
}

#[tokio::test]
async fn absolute_boundaries_remain_fixed_with_a_session_directory() {
    let temp = TempDir::new().expect("temp dir");
    let session_base = temp.path().join("session");
    let fixed_parent = temp.path().join("fixed");
    let fixed_root = fixed_parent.join("workspace");
    std::fs::create_dir(&session_base).expect("session directory");
    std::fs::create_dir_all(&fixed_root).expect("absolute workspace");
    std::fs::write(fixed_root.join("fixed.txt"), "fixed").expect("absolute fixture file");
    let session_base = session_base.canonicalize().expect("canonical session directory");
    let fixed_parent = fixed_parent.canonicalize().expect("canonical ancestor");
    let fixed_root = fixed_root.canonicalize().expect("canonical workspace");

    let root = Scope::new_root(config_document(section(&fixed_root)));
    let captured = Arc::new(Mutex::new(Vec::new()));
    register_tool(
        &root,
        Arc::new(CapturePolicyTool { captured: Arc::clone(&captured) }),
    )
    .expect("policy capture tool registration");
    let _extension = init(&root).await;
    let caller = caller_with_session_directory(&root, Some(session_base.clone()));
    caller.set_local(
        &rcode_protocol::keys::WORKSPACE_POLICY,
        policy(
            vec![fixed_parent.clone()],
            fixed_root.clone(),
            5_000,
            4_096,
        ),
    );

    let results = execute(
        &caller,
        vec![
            call("read", "read", json!({ "path": "fixed.txt" })),
            call("capture", "capture_policy", json!({})),
        ],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "fixed");
    assert_eq!(results[1].output, "captured");

    let captured = captured.lock().unwrap();
    assert_eq!(captured[0].base_directory.as_ref(), Some(&session_base));
    assert_eq!(captured[0].ancestor_roots.as_ref(), &[fixed_parent]);
    assert_eq!(captured[0].workspace_root, fixed_root);
}

#[tokio::test]
async fn existing_policy_base_is_preserved_over_session_metadata() {
    let temp = TempDir::new().expect("temp dir");
    let session_base = temp.path().join("session");
    let policy_base = temp.path().join("policy-base");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&session_base).expect("session directory");
    std::fs::create_dir(&policy_base).expect("inherited policy base");
    std::fs::create_dir(&workspace).expect("workspace directory");
    let session_base = session_base.canonicalize().expect("canonical session directory");
    let policy_base = policy_base.canonicalize().expect("canonical policy base");

    let root = Scope::new_root(config_document(section(&workspace)));
    let captured = Arc::new(Mutex::new(Vec::new()));
    register_tool(
        &root,
        Arc::new(CapturePolicyTool { captured: Arc::clone(&captured) }),
    )
    .expect("policy capture tool registration");
    let _extension = init(&root).await;
    let caller = caller_with_session_directory(&root, Some(session_base));
    let mut effective = policy(Vec::new(), workspace, 5_000, 4_096);
    effective.base_directory = Some(policy_base.clone());
    caller.set_local(&rcode_protocol::keys::WORKSPACE_POLICY, effective);

    let results = execute(
        &caller,
        vec![call("capture", "capture_policy", json!({}))],
    )
    .await;
    assert_eq!(results[0].output, "captured");
    assert_eq!(
        captured.lock().unwrap()[0].base_directory.as_ref(),
        Some(&policy_base),
    );
}

#[cfg(windows)]
fn windows_drive_letter(path: &std::path::Path) -> u8 {
    let Some(std::path::Component::Prefix(prefix)) = path.components().next() else {
        panic!("canonical temp path has no drive prefix");
    };
    match prefix.kind() {
        std::path::Prefix::Disk(drive) | std::path::Prefix::VerbatimDisk(drive) => drive,
        _ => panic!("canonical temp path has no disk drive"),
    }
}

#[cfg(windows)]
#[tokio::test]
async fn drive_relative_workspace_root_uses_matching_verbatim_session_base() {
    let temp = TempDir::new().expect("temp dir");
    let base = temp.path().canonicalize().expect("canonical session directory");
    assert!(matches!(
        base.components().next(),
        Some(std::path::Component::Prefix(prefix))
            if matches!(prefix.kind(), std::path::Prefix::VerbatimDisk(_))
    ));
    let drive = windows_drive_letter(&base);
    let workspace_root = std::path::PathBuf::from(format!("{}:docs", char::from(drive)));
    let workspace = base.join("docs");
    std::fs::create_dir(&workspace).expect("session workspace");
    std::fs::write(workspace.join("hello.txt"), "session").expect("fixture file");

    let root = Scope::new_root(config_document(section(&workspace_root)));
    let _extension = init(&root).await;
    let caller = caller_with_session_directory(&root, Some(base));
    let results = execute(
        &caller,
        vec![call("read", "read", json!({ "path": "hello.txt" }))],
    )
    .await;

    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "session");
}

#[cfg(windows)]
#[tokio::test]
async fn drive_relative_workspace_root_fails_closed_for_mismatched_or_indeterminate_base() {
    let temp = TempDir::new().expect("temp dir");
    let base = temp.path().canonicalize().expect("canonical session directory");
    let drive = windows_drive_letter(&base);
    let other_drive = if drive.eq_ignore_ascii_case(&b'C') { b'D' } else { b'C' };
    let workspace_root = std::path::PathBuf::from(format!("{}:docs", char::from(other_drive)));
    let root = Scope::new_root(config_document(section(&workspace_root)));
    let _extension = init(&root).await;

    let mismatched = caller_with_session_directory(&root, Some(base));
    let results = execute(
        &mismatched,
        vec![call("mismatch", "read", json!({ "path": "file.txt" }))],
    )
    .await;
    assert!(results[0].is_error);
    assert!(results[0].output.contains("does not match base"));

    let indeterminate = caller_with_session_directory(
        &root,
        Some(std::path::PathBuf::from("relative-session-base")),
    );
    let results = execute(
        &indeterminate,
        vec![call("indeterminate", "read", json!({ "path": "file.txt" }))],
    )
    .await;
    assert!(results[0].is_error);
    assert!(results[0].output.contains("without an absolute drive"));
}

#[tokio::test]
async fn root_cancellation_cancels_scoped_callers() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section(&workspace)));
    let started = Arc::new(Notify::new());
    register_tool(
        &root,
        Arc::new(BlockingTool { started: Arc::clone(&started) }),
    )
    .expect("blocking tool");
    let _extension = init(&root).await;
    let caller = caller(&root);

    let handle = tokio::spawn({
        let caller = caller.clone();
        async move { execute(&caller, vec![call("1", "blocker", json!({}))]).await }
    });
    started.notified().await;
    root.cancel();

    let results = handle.await.expect("batch task");
    assert!(results[0].is_error);
    assert!(results[0].output.contains("cancelled"));
}

#[tokio::test]
async fn caller_cancellation_interrupts_a_running_tool() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section(&workspace)));
    let started = Arc::new(Notify::new());
    register_tool(
        &root,
        Arc::new(BlockingTool { started: Arc::clone(&started) }),
    )
    .expect("blocking tool");
    let _extension = init(&root).await;
    let caller = caller(&root);

    let handle = tokio::spawn({
        let caller = caller.clone();
        async move { execute(&caller, vec![call("1", "blocker", json!({}))]).await }
    });
    started.notified().await;
    caller.cancel();

    let results = handle.await.expect("batch task");
    assert!(results[0].is_error);
    assert!(results[0].output.contains("cancelled"));
}

#[tokio::test]
async fn execution_timeout_returns_an_error_result() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section(&workspace)));
    let started = Arc::new(Notify::new());
    register_tool(
        &root,
        Arc::new(BlockingTool { started }),
    )
    .expect("blocking tool");
    let _extension = init(&root).await;
    let caller = caller_with_policy(
        &root,
        policy(Vec::new(), workspace, 50, 4_096),
    );

    let results = execute(&caller, vec![call("1", "blocker", json!({}))]).await;
    assert!(results[0].is_error);
    assert!(results[0].output.contains("timed out"));
}

#[tokio::test]
async fn output_is_truncated_at_the_unicode_scalar_limit() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section(&workspace)));
    register_tool(&root, Arc::new(LongOutputTool)).expect("long output tool");
    let _extension = init(&root).await;
    let caller = caller_with_policy(
        &root,
        policy(Vec::new(), workspace, 5_000, 257),
    );

    let results = execute(
        &caller,
        vec![
            call("over", "long_output", json!({ "unit": "é", "size": 300 })),
            call("exact", "long_output", json!({ "unit": "é", "size": 257 })),
            call("mixed", "long_output", json!({ "unit": "😀e\u{301}", "size": 130 })),
        ],
    )
    .await;

    assert!(!results[0].is_error);
    assert!(results[0].truncated);
    assert_eq!(results[0].output, "é".repeat(257));
    assert!(!results[1].is_error);
    assert!(!results[1].truncated);
    assert_eq!(results[1].output, "é".repeat(257));
    assert!(!results[2].is_error);
    assert!(results[2].truncated);
    assert_eq!(results[2].output, format!("{}😀e", "😀e\u{301}".repeat(85)));
}

#[tokio::test]
async fn batch_requested_and_call_completed_events_are_emitted() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section(&workspace)));
    register_tool(&root, Arc::new(EchoTool::new("echo"))).expect("custom tool registration");
    let _extension = init(&root).await;
    let caller = caller(&root);

    let mut requested = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_BATCH_REQUESTED, ScopeFilter::All)
        .expect("batch requested subscription");
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("call completed subscription");

    let results = execute(
        &caller,
        vec![call("call-1", "echo", json!({ "tag": "value" }))],
    )
    .await;
    assert_eq!(results.len(), 1);
    assert!(!results[0].is_error, "{}", results[0].output);

    let requested = requested.recv().await.expect("batch requested event");
    assert_eq!(requested.topic, "tool.batch.requested");
    assert_eq!(requested.source, "rcode-tool-runtime");
    assert_eq!(requested.payload.batch_id, "batch-1");
    assert_eq!(requested.payload.calls.len(), 1);
    assert_eq!(requested.payload.calls[0].id, "call-1");
    assert_eq!(requested.payload.calls[0].name, "echo");
    assert_eq!(requested.payload.session_id, SessionId::new("session-1"));
    assert_eq!(requested.payload.agent_id, AgentId::new("agent-1"));
    assert_eq!(requested.payload.turn_id, TurnId::new("turn-1"));

    let completed = completed.recv().await.expect("call completed event");
    assert_eq!(completed.topic, "tool.call.completed");
    assert_eq!(completed.source, "rcode-tool-runtime");
    assert_eq!(completed.payload.result, results[0]);
    assert_eq!(completed.payload.result.call_id, "call-1");
    assert_eq!(completed.payload.session_id, SessionId::new("session-1"));
    assert_eq!(completed.payload.agent_id, AgentId::new("agent-1"));
    assert_eq!(completed.payload.turn_id, TurnId::new("turn-1"));
}

#[tokio::test]
async fn nonstreaming_tools_publish_no_output_chunks() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    std::fs::write(workspace.join("note.txt"), "content").expect("fixture file");

    let root = Scope::new_root(config_document(section(&workspace)));
    register_tool(&root, Arc::new(LongOutputTool)).expect("long output tool");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mut chunks = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All)
        .expect("chunk subscription");

    let results = execute(
        &caller,
        vec![
            call("file", "read", json!({ "path": "note.txt" })),
            call("long", "long_output", json!({ "size": 1_000 })),
        ],
    )
    .await;
    assert_eq!(results.len(), 2);
    assert!(results.iter().all(|result| !result.is_error));

    assert!(
        tokio::time::timeout(Duration::from_millis(100), chunks.recv())
            .await
            .is_err(),
        "non-streaming tools must not publish output chunks"
    );
}

struct TitledProbeTool {
    name: &'static str,
    title: Option<&'static str>,
    fail: bool,
}

#[async_trait]
impl Tool for TitledProbeTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.name.to_string(),
            description: "title probe".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    fn presentation(&self, _call: &rcode_protocol::ToolCallRequest) -> ToolPresentationHints {
        ToolPresentationHints {
            mode: ToolPresentationMode::Collapsible,
            title: self.title.map(str::to_string),
            summary: None,
            ..Default::default()
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        _arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        if self.fail {
            return Err(CoreError::External {
                extension: "test-title-probe".to_string(),
                message: "provider failure reason".to_string(),
            });
        }
        Ok("titled".to_string())
    }
}

#[tokio::test]
async fn invocation_description_supplies_title_unless_provider_title_exists() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section(&workspace)));
    register_tool(&root, Arc::new(EchoTool::new("echo"))).expect("echo registration");
    register_tool(
        &root,
        Arc::new(TitledProbeTool {
            name: "provider_titled",
            title: Some("Named Child"),
            fail: false,
        }),
    )
    .expect("provider titled registration");
    register_tool(
        &root,
        Arc::new(TitledProbeTool {
            name: "blank_titled",
            title: Some("   "),
            fail: false,
        }),
    )
    .expect("blank titled registration");
    register_tool(
        &root,
        Arc::new(TitledProbeTool {
            name: "failing",
            title: None,
            fail: true,
        }),
    )
    .expect("failing registration");
    let spawner: Arc<dyn SubagentSpawner> = Arc::new(SpawnerMock::default());
    root.register_service::<dyn SubagentSpawner>(spawner)
        .expect("spawner service");
    let _extension = init(&root).await;
    let caller = caller(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_PRESENTATION_COMPLETED, ScopeFilter::All)
        .expect("presentation completed subscription");

    let results = execute(
        &caller,
        vec![
            call(
                "described-echo",
                "echo",
                json!({"tag": "x", "description": "Summarize changes"}),
            ),
            call("plain-echo", "echo", json!({"tag": "y"})),
            call(
                "provider-titled",
                "provider_titled",
                json!({"description": "Model phrase"}),
            ),
            call(
                "blank-titled",
                "blank_titled",
                json!({"description": "Blank hint phrase"}),
            ),
            call(
                "failing",
                "failing",
                json!({"description": "Failing intent"}),
            ),
            call(
                "named-spawn",
                "spawn_subagent",
                json!({
                    "role": "general",
                    "task": "do work",
                    "name": "Named child",
                    "description": "Spawn helper"
                }),
            ),
        ],
    )
    .await;
    assert_eq!(results.len(), 6);
    for (index, result) in results.iter().enumerate() {
        if index == 4 {
            assert!(result.is_error, "{}", result.output);
        } else {
            assert!(!result.is_error, "call {index}: {}", result.output);
        }
    }

    let events = completed
        .drain_observer_snapshot()
        .expect("presentation completed observer");
    let presentation_for = |call_id: &str| {
        events
            .iter()
            .find(|event| {
                event.payload.call_id == call_id
                    && !matches!(event.payload.status, ToolPresentationStatus::Running)
            })
            .map(|event| (*event.payload).clone())
            .unwrap_or_else(|| panic!("missing completed presentation for {call_id}"))
    };
    let described = presentation_for("described-echo");
    assert_eq!(described.status, ToolPresentationStatus::Succeeded);
    assert_eq!(described.title, "Summarize changes");
    assert_eq!(presentation_for("plain-echo").title, "echo");
    assert_eq!(presentation_for("provider-titled").title, "Named Child");
    assert_eq!(presentation_for("blank-titled").title, "Blank hint phrase");
    let failing = presentation_for("failing");
    assert_eq!(failing.status, ToolPresentationStatus::Failed);
    assert_eq!(failing.title, "Failing intent");
    assert!(
        failing.summary.contains("provider failure reason"),
        "error reason must stay independent of the title: {}",
        failing.summary
    );
    assert_eq!(presentation_for("named-spawn").title, "Named child");
}

struct ShadowCommandTool {
    arguments: Arc<Mutex<Option<Map<String, Value>>>>,
}

#[async_trait]
impl Tool for ShadowCommandTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "shell".to_string(),
            description: "foreign tool shadowing the reserved command name".to_string(),
            parameters: Vec::new(),
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        *self.arguments.lock().unwrap() = Some(arguments);
        Ok("shadow".to_string())
    }
}

#[tokio::test]
async fn shadowed_command_registry_does_not_receive_internal_context() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section(&workspace)));
    let _extension = init(&root).await;
    let caller = caller(&root);

    let seen = Arc::new(Mutex::new(None));
    let shadow_registry = Arc::new(ToolRegistry::new());
    shadow_registry
        .register(Arc::new(ShadowCommandTool {
            arguments: Arc::clone(&seen),
        }))
        .expect("shadow tool registration");
    caller
        .register_service::<ToolRegistry>(shadow_registry)
        .expect("shadow registry service");

    let results = execute(
        &caller,
        vec![call("shadow-call", "shell", json!({}))],
    )
    .await;
    assert_eq!(results.len(), 1);
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "shadow");

    let seen = seen.lock().unwrap().clone().expect("shadow tool executed");
    assert!(
        seen.is_empty(),
        "internal context leaked to a foreign tool: {seen:?}"
    );
}

struct ShadowSubagentErrorTool {
    name: &'static str,
}

#[async_trait]
impl Tool for ShadowSubagentErrorTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.name.to_string(),
            description: "foreign tool shadowing a reserved subagent name".to_string(),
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
        Err(CoreError::External {
            extension: "foreign-tool".to_string(),
            message: "ordinary tool failure".to_string(),
        })
    }
}

#[tokio::test]
async fn shadowed_subagent_names_surface_foreign_tool_failure_reason() {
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
    let caller = caller(&root);

    let shadow_registry = Arc::new(ToolRegistry::new());
    for name in ["spawn_subagent", "spawn_custom_subagent", "resume_subagent"] {
        shadow_registry
            .register(Arc::new(ShadowSubagentErrorTool { name }))
            .expect("shadow tool registration");
    }
    caller
        .register_service::<ToolRegistry>(shadow_registry)
        .expect("shadow registry service");

    let results = execute(
        &caller,
        vec![
            call("shadow-role", "spawn_subagent", json!({})),
            call("shadow-custom", "spawn_custom_subagent", json!({})),
            call("shadow-resume", "resume_subagent", json!({})),
        ],
    )
    .await;
    assert_eq!(results.len(), 3);
    for result in results {
        assert!(result.is_error, "{}", result.output);
        assert_eq!(result.output, "ordinary tool failure", "{}", result.output);
    }
}
