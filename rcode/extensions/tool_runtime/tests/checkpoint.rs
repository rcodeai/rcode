//! `TOOL-API-05` / `TOOL-ACC-08`: `Stateless` checkpoint participation, restart authority of the
//! current `"tool_runtime"` configuration, and graceful quiescence that never captures or aborts
//! in-flight tool work.
//!
//! Every composition registers `InMemoryCheckpointBackend` explicitly and declares root
//! `Stateless` participation (`CORE-API-10`, `CTR-INV-07`, `CTR-INV-08`). Ordering uses
//! notifications and committed generations; no test sleeps or relies on process-global state.

mod common;

use async_trait::async_trait;
use common::{
    call, caller, caller_with_policy, config_document, execute, init, initialized, policy,
    register_tool, reload_applied, section, section_with, workspace_policy, TestSourceCoordinator,
    SOURCE_COORDINATOR,
};
use futures_util::FutureExt;
use rcode_core::{
    CheckpointBackend, CheckpointParticipation, CoreResult, Engine, EngineBuilder, EventReceiver,
    Extension, InMemoryCheckpointBackend, QuiescePhase, Scope, ScopeFilter,
};
use rcode_protocol::{topics, Tool, ToolDefinition, ToolRegistry};
use serde_json::{json, Map, Value};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::sync::Notify;

#[cfg(unix)]
use std::io::Write;
#[cfg(unix)]
use std::time::Instant;

/// Tool registered by a sibling extension; it must survive a checkpoint restart as ordinary
/// composition wiring.
struct ProbeTool;

#[async_trait]
impl Tool for ProbeTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "checkpoint_probe".to_string(),
            description: "custom tool registered during startup".to_string(),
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
        Ok("probe".to_string())
    }
}

/// Minimal stateless sibling extension registering an unreserved custom tool during `init`.
struct CustomToolExtension;

#[async_trait]
impl Extension for CustomToolExtension {
    fn name(&self) -> &str {
        "checkpoint_custom_tools"
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    async fn init(&self, scope: &Scope) -> CoreResult<()> {
        let registry =
            scope.get_or_init_service::<ToolRegistry, _>(|| Arc::new(ToolRegistry::new()));
        registry.register(Arc::new(ProbeTool))
    }
}

fn attach_backend(engine: Engine, backend: &Arc<InMemoryCheckpointBackend>) -> Engine {
    let concrete = Arc::clone(backend);
    let service: Arc<dyn CheckpointBackend> = concrete;
    engine
        .root_scope()
        .register_service::<dyn CheckpointBackend>(service)
        .expect("checkpoint backend service registers exactly once");
    engine
}

fn configured_policy(
    workspace_root: &Path,
    default_timeout_ms: u64,
    max_output_bytes: usize,
    allowed_commands: &[&str],
) -> rcode_protocol::WorkspacePolicy {
    policy(
        Vec::new(),
        workspace_root.to_path_buf(),
        default_timeout_ms,
        max_output_bytes,
        allowed_commands
            .iter()
            .map(|command| (*command).to_string())
            .collect(),
    )
}

/// A quiesce phase must never publish a `tool.*` event.
fn assert_no_event<T: Send + Sync + 'static>(receiver: &mut EventReceiver<T>) {
    assert!(
        receiver.recv().now_or_never().is_none(),
        "quiesce emitted a tool event"
    );
}

/// Tool gated inside `execute` after the executor resolved its handle and captured the caller's
/// effective policy; used to prove quiescence leaves in-flight calls untouched.
struct GatedLongTool {
    started: Arc<Notify>,
    release: Arc<Notify>,
    executions: Arc<AtomicUsize>,
}

#[async_trait]
impl Tool for GatedLongTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "gated_long".to_string(),
            description: "waits for release, then emits a long payload".to_string(),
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
        self.started.notify_one();
        self.release.notified().await;
        self.executions.fetch_add(1, Ordering::SeqCst);
        Ok("x".repeat(4_096))
    }
}

#[tokio::test]
async fn committed_generation_is_empty_and_restart_uses_the_current_configuration() {
    let temp = TempDir::new().expect("temp dir");
    let first_workspace = temp.path().join("first");
    let second_workspace = temp.path().join("second");
    std::fs::create_dir_all(&first_workspace).expect("first workspace");
    std::fs::create_dir_all(&second_workspace).expect("second workspace");
    let backend = Arc::new(InMemoryCheckpointBackend::new());

    let tool_runtime = rcode_tool_runtime::create_extension().expect("factory");
    assert!(matches!(
        tool_runtime.checkpoint_participation(),
        CheckpointParticipation::Stateless
    ));
    let first = attach_backend(
        EngineBuilder::new()
            .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
            .with_initial_config(config_document(section_with(
                &first_workspace,
                json!({
                    "default_timeout_ms": 1_100,
                    "max_output_bytes": 2_048,
                    "allowed_commands": ["printf"],
                    "max_parallel_calls": 2
                }),
            )))
            .register_arc(Arc::new(CustomToolExtension))
            .expect("custom tool extension")
            .register_arc(Arc::clone(&tool_runtime))
            .expect("tool runtime extension")
            .build()
            .expect("first engine"),
        &backend,
    );

    first.init().await.expect("first init");
    let first_root = first.root_scope();
    assert_eq!(
        workspace_policy(&first_root),
        configured_policy(&first_workspace, 1_100, 2_048, &["printf"])
    );
    let first_registry = first_root
        .require_service::<ToolRegistry>()
        .expect("tool registry");
    assert_eq!(
        first_registry.list(),
        vec![
            "bgtask_get".to_string(),
            "bgtask_list".to_string(),
            "bgtask_stop".to_string(),
            "bgtask_wait".to_string(),
            "checkpoint_probe".to_string(),
            "execute_command".to_string(),
            "read_file".to_string(),
            "write_file".to_string()
        ]
    );

    first_root.request_shutdown();
    first.run().await.expect("graceful first lifecycle");
    assert_eq!(backend.latest_generation(), Some(1));
    let data = backend
        .load_latest()
        .await
        .expect("load committed generation")
        .expect("committed generation exists");
    assert_eq!(data.generation, 1);
    assert!(
        data.participants.is_empty(),
        "tool_runtime (and the stateless root) must not serialize participant state: {:?}",
        data.participants
    );

    let second_tool_runtime = rcode_tool_runtime::create_extension().expect("factory");
    let second = attach_backend(
        EngineBuilder::new()
            .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
            .with_initial_config(config_document(section_with(
                &second_workspace,
                json!({
                    "default_timeout_ms": 2_200,
                    "max_output_bytes": 512,
                    "allowed_commands": ["sh"],
                    "max_parallel_calls": 3,
                    "enable_builtin_fs": false,
                    "enable_builtin_command": true,
                    "enable_builtin_subagent_tool": false
                }),
            )))
            .register_arc(Arc::new(CustomToolExtension))
            .expect("custom tool extension")
            .register_arc(Arc::clone(&second_tool_runtime))
            .expect("tool runtime extension")
            .build()
            .expect("second engine"),
        &backend,
    );

    second.init().await.expect("restored init");
    let second_root = second.root_scope();
    let restored = workspace_policy(&second_root);
    assert_eq!(
        restored,
        configured_policy(&second_workspace, 2_200, 512, &["sh"]),
        "the current configuration must replace any previous generation"
    );
    assert_ne!(restored.workspace_root, first_workspace);

    let registry = second_root
        .require_service::<ToolRegistry>()
        .expect("tool registry");
    assert_eq!(
        registry.list(),
        vec![
            "bgtask_get".to_string(),
            "bgtask_list".to_string(),
            "bgtask_stop".to_string(),
            "bgtask_wait".to_string(),
            "checkpoint_probe".to_string(),
            "execute_command".to_string()
        ],
        "visibility must follow the current enable flags, not the previous generation"
    );
    assert!(registry.get("read_file").is_none());
    assert!(registry.is_registered("read_file"));
    assert!(registry.is_reserved("read_file"));
    assert!(registry.get("write_file").is_none());
    assert!(registry.get("execute_command").is_some());
    assert!(registry.is_reserved("spawn_subagent"));
    assert!(!registry.is_registered("spawn_subagent"));
    assert!(registry.get("spawn_subagent").is_none());
    assert!(registry.is_reserved("resume_subagent"));
    assert!(!registry.is_registered("resume_subagent"));
    assert!(registry.get("resume_subagent").is_none());
    assert!(registry.get("checkpoint_probe").is_some());

    let results = execute(
        &caller(&second_root),
        vec![call("probe", "checkpoint_probe", json!({}))],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "probe");

    second.shutdown().await.expect("second shutdown");
}

#[tokio::test]
async fn quiesce_is_a_prompt_noop_after_run_exited_and_applies_no_deferred_reload() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let backend = Arc::new(InMemoryCheckpointBackend::new());

    let tool_runtime = rcode_tool_runtime::create_extension().expect("factory");
    let coordinator = TestSourceCoordinator::default();
    let engine = attach_backend(
        EngineBuilder::new()
            .with_root_checkpoint_participation(CheckpointParticipation::Stateless)
            .with_initial_config(config_document(section(&workspace)))
            .register_arc(Arc::clone(&tool_runtime))
            .expect("tool runtime extension")
            .register(coordinator.clone())
            .expect("source coordinator")
            .with_config_source_coordinator(SOURCE_COORDINATOR)
            .build()
            .expect("engine"),
        &backend,
    );
    engine.init().await.expect("init");
    let root = engine.root_scope();
    root.request_shutdown();
    engine.run().await.expect("graceful lifecycle");
    assert_eq!(backend.latest_generation(), Some(1));

    // A committed reload that the (already finished) `run` loop never applies. Quiesce must not
    // act as a deferred config-application path either.
    let authority = coordinator.authority();
    reload_applied(
        &root,
        &authority,
        config_document(section_with(
            &workspace,
            json!({
                "default_timeout_ms": 777,
                "max_output_bytes": 512,
                "allowed_commands": ["printf"],
                "enable_builtin_fs": false
            }),
        )),
    )
    .await;

    let policy_before = workspace_policy(&root);
    let config_version = root.config().version();
    let registry = root.require_service::<ToolRegistry>().expect("tool registry");
    let names_before = registry.list();
    let definitions_before: Vec<String> = registry
        .definitions(None)
        .into_iter()
        .map(|definition| definition.name)
        .collect();

    let mut batch_requested = root
        .event_bus()
        .subscribe_observer(&topics::TOOL_BATCH_REQUESTED, ScopeFilter::All)
        .expect("batch requested subscription");
    let mut call_started = root
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_STARTED, ScopeFilter::All)
        .expect("call started subscription");
    let mut output_chunk = root
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All)
        .expect("output chunk subscription");
    let mut call_completed = root
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("call completed subscription");
    let mut batch_completed = root
        .event_bus()
        .subscribe_observer(&topics::TOOL_BATCH_COMPLETED, ScopeFilter::All)
        .expect("batch completed subscription");

    for phase in [
        QuiescePhase::StopIngress,
        QuiescePhase::DrainProducers,
        QuiescePhase::DrainObservers,
    ] {
        tokio::time::timeout(Duration::from_secs(1), tool_runtime.quiesce(&root, phase))
            .await
            .expect("quiesce must return promptly")
            .expect("quiesce must succeed after run exited");
        assert_no_event(&mut batch_requested);
        assert_no_event(&mut call_started);
        assert_no_event(&mut output_chunk);
        assert_no_event(&mut call_completed);
        assert_no_event(&mut batch_completed);
    }

    assert_eq!(
        workspace_policy(&root),
        policy_before,
        "quiesce must not replace the root policy"
    );
    assert_eq!(
        root.config().version(),
        config_version,
        "quiesce must not commit configuration"
    );
    assert_eq!(
        registry.list(),
        names_before,
        "quiesce must not toggle built-in visibility"
    );
    let definitions_after: Vec<String> = registry
        .definitions(None)
        .into_iter()
        .map(|definition| definition.name)
        .collect();
    assert_eq!(definitions_after, definitions_before);
    assert!(registry.is_reserved("spawn_subagent"));
    assert!(!registry.is_registered("spawn_subagent"));
}

#[tokio::test]
async fn quiesce_preserves_an_in_flight_call_and_its_captured_limits() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(config_document(section_with(
        &workspace,
        json!({ "max_output_bytes": 256 }),
    )));
    let extension = init(&root).await;
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let executions = Arc::new(AtomicUsize::new(0));
    register_tool(
        &root,
        Arc::new(GatedLongTool {
            started: Arc::clone(&started),
            release: Arc::clone(&release),
            executions: Arc::clone(&executions),
        }),
    )
    .expect("gated tool registration");

    // The caller captured a wider output cap than the current root policy; it must remain in
    // force for the already-started call.
    let caller = caller_with_policy(
        &root,
        policy(Vec::new(), workspace.clone(), 5_000, 1_024, Vec::new()),
    );
    let handle = tokio::spawn({
        let caller = caller.clone();
        async move {
            execute(&caller, vec![call("gated-call", "gated_long", json!({}))]).await
        }
    });

    started.notified().await;
    let registry = root.require_service::<ToolRegistry>().expect("tool registry");
    let names_before = registry.list();
    let policy_before = workspace_policy(&root);
    let mut output_chunk = root
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All)
        .expect("output chunk subscription");
    let mut call_completed = root
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("call completed subscription");

    for phase in [
        QuiescePhase::StopIngress,
        QuiescePhase::DrainProducers,
        QuiescePhase::DrainObservers,
    ] {
        tokio::time::timeout(Duration::from_secs(1), extension.quiesce(&root, phase))
            .await
            .expect("quiesce must return promptly")
            .expect("quiesce must succeed");
        assert_no_event(&mut output_chunk);
        assert_no_event(&mut call_completed);
        assert!(
            !handle.is_finished(),
            "quiesce must not cancel or drain the in-flight call"
        );
    }

    assert_eq!(workspace_policy(&root), policy_before);
    assert_eq!(registry.list(), names_before);

    release.notify_one();
    let results = handle.await.expect("batch task");
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(
        results[0].output.len(),
        1_024,
        "the captured caller cap must survive quiesce"
    );
    assert!(results[0].truncated);
    assert_eq!(executions.load(Ordering::SeqCst), 1);
}

#[cfg(unix)]
#[tokio::test]
async fn quiesce_leaves_a_spawned_command_streaming_until_caller_cancellation() {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");
    let first = workspace.join("first.txt");
    let second = workspace.join("second.txt");
    std::fs::write(&first, "first").expect("first fixture");
    std::fs::write(&second, "second").expect("second fixture");
    let fifo = temp.path().join("gate.fifo");
    let status = std::process::Command::new("mkfifo")
        .arg(&fifo)
        .status()
        .expect("run mkfifo");
    assert!(status.success(), "mkfifo failed");

    let (root, extension) = initialized(section_with(
        &workspace,
        json!({
            "allowed_commands": ["sh"],
            "max_output_bytes": 4_096,
            "default_timeout_ms": 30_000
        }),
    ))
    .await;
    let caller = caller(&root);
    let mut chunks = root
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All)
        .expect("chunk subscription");

    let script = "cat \"$1\"; IFS= read -r line < \"$2\"; cat \"$3\"";
    let handle = tokio::spawn({
        let caller = caller.clone();
        let first = first.to_string_lossy().into_owned();
        let fifo_arg = fifo.to_string_lossy().into_owned();
        let second = second.to_string_lossy().into_owned();
        async move {
            execute(
                &caller,
                vec![call(
                    "stream-call",
                    "execute_command",
                    json!({
                        "program": "sh",
                        "args": ["-c", script, "sh", first, fifo_arg, second],
                    }),
                )],
            )
            .await
        }
    });

    let mut stdout_text = String::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while stdout_text.len() < "first".len() {
        assert!(Instant::now() < deadline, "first chunk never arrived");
        let event = tokio::time::timeout(Duration::from_secs(5), chunks.recv())
            .await
            .expect("first chunk event")
            .expect("chunk event");
        assert_eq!(event.payload.call_id, "stream-call");
        assert_eq!(event.payload.stream, "stdout");
        stdout_text.push_str(&event.payload.chunk);
    }
    assert_eq!(stdout_text, "first");
    assert!(
        !handle.is_finished(),
        "command exited before the gate was released"
    );

    let policy_before = workspace_policy(&root);
    for phase in [
        QuiescePhase::StopIngress,
        QuiescePhase::DrainProducers,
        QuiescePhase::DrainObservers,
    ] {
        tokio::time::timeout(Duration::from_secs(1), extension.quiesce(&root, phase))
            .await
            .expect("quiesce must return promptly")
            .expect("quiesce must succeed");
        assert_no_event(&mut chunks);
        assert!(
            !handle.is_finished(),
            "quiesce must not kill the already-spawned command"
        );
    }
    assert_eq!(workspace_policy(&root), policy_before);

    let fifo_writer = fifo.clone();
    tokio::task::spawn_blocking(move || -> std::io::Result<()> {
        let mut gate = std::fs::OpenOptions::new().write(true).open(&fifo_writer)?;
        gate.write_all(b"go\n")
    })
    .await
    .expect("gate task")
    .expect("open and write fifo");

    let results = handle.await.expect("execution task");
    assert_eq!(results.len(), 1);
    assert!(!results[0].is_error, "{}", results[0].output);
    assert_eq!(results[0].output, "firstsecond");

    let deadline = Instant::now() + Duration::from_secs(5);
    while stdout_text.len() < "firstsecond".len() {
        assert!(Instant::now() < deadline, "second chunk never arrived");
        let event = tokio::time::timeout(Duration::from_secs(5), chunks.recv())
            .await
            .expect("second chunk event")
            .expect("chunk event");
        assert_eq!(event.payload.call_id, "stream-call");
        assert_eq!(event.payload.stream, "stdout");
        stdout_text.push_str(&event.payload.chunk);
    }
    assert_eq!(stdout_text, "firstsecond");

    // A second spawned command stays alive through quiesce and is aborted only by the caller's
    // later cancellation.
    let cancel_fifo = temp.path().join("cancel.fifo");
    let status = std::process::Command::new("mkfifo")
        .arg(&cancel_fifo)
        .status()
        .expect("run mkfifo");
    assert!(status.success(), "mkfifo failed");
    let mut cancel_chunks = root
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All)
        .expect("cancel chunk subscription");
    let cancel_handle = tokio::spawn({
        let caller = caller.clone();
        let script = "printf ready; IFS= read -r line < \"$1\"";
        let fifo_arg = cancel_fifo.to_string_lossy().into_owned();
        async move {
            execute(
                &caller,
                vec![call(
                    "cancel-call",
                    "execute_command",
                    json!({
                        "program": "sh",
                        "args": ["-c", script, "sh", fifo_arg],
                    }),
                )],
            )
            .await
        }
    });

    let mut ready = String::new();
    let deadline = Instant::now() + Duration::from_secs(5);
    while ready.len() < "ready".len() {
        assert!(Instant::now() < deadline, "ready chunk never arrived");
        let event = tokio::time::timeout(Duration::from_secs(5), cancel_chunks.recv())
            .await
            .expect("ready chunk event")
            .expect("chunk event");
        assert_eq!(event.payload.call_id, "cancel-call");
        assert_eq!(event.payload.stream, "stdout");
        ready.push_str(&event.payload.chunk);
    }
    assert_eq!(ready, "ready");
    assert!(!cancel_handle.is_finished());

    for phase in [
        QuiescePhase::StopIngress,
        QuiescePhase::DrainProducers,
        QuiescePhase::DrainObservers,
    ] {
        tokio::time::timeout(Duration::from_secs(1), extension.quiesce(&root, phase))
            .await
            .expect("quiesce must return promptly")
            .expect("quiesce must succeed");
        assert_no_event(&mut cancel_chunks);
        assert!(
            !cancel_handle.is_finished(),
            "quiesce must not cancel the blocked command"
        );
    }

    caller.cancel();
    let cancelled = cancel_handle.await.expect("cancelled execution task");
    assert!(cancelled[0].is_error);
    assert!(
        cancelled[0].output.contains("cancelled"),
        "{}",
        cancelled[0].output
    );
}
