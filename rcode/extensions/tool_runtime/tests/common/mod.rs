//! Shared isolated fixtures for the tool-runtime integration tests.
//!
//! CTR-INV-07: every test owns its private `Scope` tree, custom tools, and temporary directories;
//! no process-global environment, CWD, or port state is touched.

#![allow(dead_code)]

use async_trait::async_trait;
use futures_util::FutureExt;
use rcode_core::{
    BoxFuture, CheckpointParticipation, ConfigDiagnostic, ConfigDocument, ConfigReloadOutcome,
    ConfigReloadStatus, ConfigSourceAuthority, ConfigValidationPayload, CoreError, CoreResult,
    Extension, HookOutcome, Scope, ScopeId, HOOK_CONFIG_VALIDATE,
};
use rcode_protocol::{
    keys, AgentContextState, AgentId, ContextMode, ParamType, ParameterSpec, SessionId, SessionMeta,
    SubagentResult, SubagentResume, AgentRoleInfo, SubagentSpec, SubagentSpawner, TokenUsage,
    Tool, ToolCallRequest, ToolCallResult, ToolDefinition, ToolExecutor, ToolRegistry,
    TurnCompletionStatus, TurnId, TurnState, WorkspacePolicy,
};
use serde_json::{json, Map, Value};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

pub fn section(workspace_root: &Path) -> Value {
    json!({
        "workspace_root": workspace_root.to_string_lossy().into_owned(),
        "default_timeout_ms": 5_000,
        "bgtask_auto_after_ms": 120_000,
        "bgtask_wake_delay_ms": 5_000,
        "max_output_bytes": 4_096,
        "max_parallel_calls": 2,
        "enable_builtin_fs": true,
        "edit_mode": "sloppy",
        "file_policy": [],
        "enable_builtin_subagent_tool": true,
        "enable_custom_subagent": false,
    })
}

pub fn section_with(workspace_root: &Path, overrides: Value) -> Value {
    let mut base = section(workspace_root);
    if let (Some(base), Some(overrides)) = (base.as_object_mut(), overrides.as_object()) {
        for (key, value) in overrides {
            base.insert(key.clone(), value.clone());
        }
    }
    base
}

pub fn config_document(mut section: Value) -> ConfigDocument {
    let mut document = ConfigDocument::new();
    if let Some(shell) = section.as_object_mut().and_then(|object| object.remove("shell")) {
        document.insert("shell".to_string(), shell);
    }
    document.insert("tool_runtime".to_string(), section);
    document
}

pub fn run_shell_scenario(name: &str) {
    run_shell_scenario_with_home(name, None);
}

pub fn run_shell_scenario_with_home(name: &str, home: Option<&Path>) {
    let helper = option_env!("CARGO_BIN_EXE_rcode-shell-worker-helper")
        .expect("Cargo shell worker helper path");
    let mut command = std::process::Command::new(helper);
    command.arg(name);
    if let Some(home) = home {
        command.env("HOME", home);
    }
    let output = command.output().expect("run shell worker helper");
    assert!(
        output.status.success(),
        "shell scenario {name} failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
}

pub fn registry(scope: &Scope) -> Arc<ToolRegistry> {
    scope.get_or_init_service::<ToolRegistry, _>(|| Arc::new(ToolRegistry::new()))
}

pub fn register_tool(scope: &Scope, tool: Arc<dyn Tool>) -> CoreResult<()> {
    registry(scope).register(tool)
}

pub async fn init_only(scope: &Scope) -> Arc<dyn Extension> {
    let extension = rcode_tool_runtime::create_extension().expect("tool runtime factory");
    extension.init(scope).await.expect("tool runtime init");
    validate_startup(scope)
        .await
        .expect("tool runtime startup configuration validation");
    extension
}

pub async fn init(scope: &Scope) -> Arc<dyn Extension> {
    let extension = init_only(scope).await;
    extension
        .post_init(scope)
        .await
        .expect("tool runtime post_init");
    extension
}

pub async fn validate_startup(scope: &Scope) -> CoreResult<()> {
    let snapshot = scope.config();
    let mut payload = ConfigValidationPayload {
        current: Arc::clone(&snapshot),
        candidate: snapshot,
        changed_sections: Vec::new(),
        rejection_reason: None,
    };
    match scope
        .hooks()
        .trigger(&HOOK_CONFIG_VALIDATE, scope, &mut payload)
        .await?
    {
        HookOutcome::Continue => Ok(()),
        HookOutcome::ShortCircuit => Err(CoreError::ConfigReloadRejected {
            reason: payload.rejection_reason.unwrap_or_else(|| {
                ConfigDiagnostic::new(
                    "tool_runtime_test",
                    "",
                    "missing_diagnostic",
                    "validator returned ShortCircuit without a diagnostic",
                )
            }),
        }),
    }
}

pub async fn post_init(extension: &Arc<dyn Extension>, scope: &Scope) {
    extension
        .post_init(scope)
        .await
        .expect("tool runtime post_init");
}

/// Proposes a reload that must apply with no restart-required paths pending.
///
/// Spec: TOOL-API-02, TOOL-ACC-06
pub async fn reload_applied(
    scope: &Scope,
    authority: &ConfigSourceAuthority,
    document: ConfigDocument,
) -> ConfigReloadOutcome {
    let outcome = authority
        .propose_reload(scope, document)
        .await
        .expect("config reload");
    assert_eq!(
        outcome.status,
        ConfigReloadStatus::Applied,
        "expected an applied reload, got {:?}",
        outcome.status
    );
    assert!(
        outcome.pending_paths.is_empty(),
        "unexpected pending restart paths: {:?}",
        outcome.pending_paths
    );
    outcome
}

pub const SOURCE_COORDINATOR: &str = "tool_runtime_test_source_coordinator";

/// Minimal coordinator fixture that stores the Engine-bound source authority (`CORE-API-07`).
#[derive(Clone, Default)]
pub struct TestSourceCoordinator {
    authority: Arc<Mutex<Option<ConfigSourceAuthority>>>,
}

impl TestSourceCoordinator {
    pub fn authority(&self) -> ConfigSourceAuthority {
        self.authority
            .lock()
            .expect("source authority lock")
            .clone()
            .expect("source authority bound")
    }
}

#[async_trait]
impl Extension for TestSourceCoordinator {
    fn name(&self) -> &str {
        SOURCE_COORDINATOR
    }

    fn checkpoint_participation(&self) -> CheckpointParticipation {
        CheckpointParticipation::Stateless
    }

    fn bind_config_source(&self, authority: ConfigSourceAuthority) -> CoreResult<()> {
        let mut slot = self.authority.lock().expect("source authority lock");
        if slot.is_some() {
            return Err(CoreError::Config(
                "source authority was already bound".to_string(),
            ));
        }
        *slot = Some(authority);
        Ok(())
    }
}

/// A standalone run future kept pinned in the test task.
///
/// The first poll installs the live `config.reloaded` subscription and performs startup
/// reconciliation; later polls deterministically process queued reload events. This avoids
/// spawned tasks, yield-count guesses, and polling-based quiescence while still exercising the
/// live subscription path.
pub struct PinnedRun {
    root: Scope,
    authority: ConfigSourceAuthority,
    task: BoxFuture<'static, CoreResult<()>>,
}

impl PinnedRun {
    pub fn start(
        extension: &Arc<dyn Extension>,
        root: &Scope,
        authority: &ConfigSourceAuthority,
    ) -> Self {
        let extension = Arc::clone(extension);
        let scope = root.clone();
        let mut task: BoxFuture<'static, CoreResult<()>> =
            Box::pin(async move { extension.run(scope).await });
        assert!(
            task.as_mut().now_or_never().is_none(),
            "extension run must install its subscription and park"
        );
        Self {
            root: root.clone(),
            authority: authority.clone(),
            task,
        }
    }

    /// Processes one or more already-published `config.reloaded` events and parks again.
    pub fn drive(&mut self) {
        assert!(
            self.task.as_mut().now_or_never().is_none(),
            "extension run must apply queued reload events and park"
        );
    }

    pub async fn reload(&mut self, document: ConfigDocument) -> ConfigReloadOutcome {
        let outcome = reload_applied(&self.root, &self.authority, document).await;
        self.drive();
        outcome
    }

    pub async fn stop(self) {
        // Standalone tests have no Engine to translate graceful shutdown into work cancellation.
        self.root.request_forced_shutdown();
        self.task.await.expect("run result");
    }
}

pub async fn initialized(section: Value) -> (Scope, Arc<dyn Extension>) {
    let root = Scope::new_root(config_document(section));
    let extension = init(&root).await;
    (root, extension)
}

pub fn caller(root: &Scope) -> Scope {
    caller_with_allowed(root, None)
}

pub fn caller_with_allowed(root: &Scope, allowed_tools: Option<Vec<String>>) -> Scope {
    let caller = root.fork();
    caller.set_local(
        &keys::AGENT_CONTEXT,
        AgentContextState {
            session_id: SessionId::new("session-1"),
            agent_id: AgentId::new("agent-1"),
            parent_agent_id: None,
            depth: 0,
            context_mode: ContextMode::Isolated,
            allowed_tools,
            role: None,
        },
    );
    caller.set_local(
        &keys::TURN_STATE,
        TurnState {
            session_id: SessionId::new("session-1"),
            agent_id: AgentId::new("agent-1"),
            turn_id: TurnId::new("turn-1"),
            iteration: 1,
            provider: "mock".to_string(),
            model: "mock".to_string(),
            started_at_ms: 1,
        },
    );
    caller
}

pub fn caller_with_policy(root: &Scope, policy: WorkspacePolicy) -> Scope {
    let caller = caller(root);
    caller.set_local(&keys::WORKSPACE_POLICY, policy);
    caller
}

pub fn caller_with_session_directory(
    root: &Scope,
    directory: Option<PathBuf>,
) -> Scope {
    let caller = caller(root);
    caller.set_local(
        &keys::SESSION_META,
        SessionMeta {
            session_id: SessionId::new("session-1"),
            title: None,
            directory,
            created_at_ms: 1,
            tags: Vec::new(),
            metadata: Default::default(),
            extra: Map::new(),
        },
    );
    caller
}

pub fn policy(
    ancestor_roots: Vec<PathBuf>,
    workspace_root: PathBuf,
    default_timeout_ms: u64,
    max_output_bytes: usize,
) -> WorkspacePolicy {
    WorkspacePolicy {
        ancestor_roots: ancestor_roots.into(),
        base_directory: None,
        workspace_root,
        default_timeout_ms,
        max_output_bytes,
        shell: rcode_protocol::ShellPolicy::default(),
        files: rcode_protocol::FilePolicy::default(),
        virtual_files: rcode_protocol::VirtualFilePolicy::default(),
    }
}

pub fn workspace_policy(scope: &Scope) -> WorkspacePolicy {
    scope
        .get_inherited(&keys::WORKSPACE_POLICY)
        .expect("workspace policy state type")
        .expect("workspace policy initialized")
}

pub fn call(id: &str, name: &str, arguments: Value) -> ToolCallRequest {
    ToolCallRequest {
        id: id.to_string(),
        name: name.to_string(),
        arguments: arguments.as_object().cloned().unwrap_or_default(),
    }
}

pub async fn execute(scope: &Scope, calls: Vec<ToolCallRequest>) -> Vec<ToolCallResult> {
    execute_named(scope, "batch-1", calls).await
}

pub async fn execute_named(
    scope: &Scope,
    batch_id: &str,
    calls: Vec<ToolCallRequest>,
) -> Vec<ToolCallResult> {
    let executor = scope
        .require_service::<dyn ToolExecutor>()
        .expect("tool executor service");
    executor
        .execute_batch(scope, batch_id.to_string(), calls)
        .await
        .expect("tool batch result")
}

/// Tool that echoes its optional `tag` and records execution count.
pub struct EchoTool {
    name: &'static str,
    pub executions: Arc<AtomicUsize>,
}

impl EchoTool {
    pub fn new(name: &'static str) -> Self {
        Self { name, executions: Arc::new(AtomicUsize::new(0)) }
    }
}

#[async_trait]
impl Tool for EchoTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.name.to_string(),
            description: "test echo tool".to_string(),
            parameters: vec![
                ParameterSpec {
                    name: "tag".to_string(),
                    description: "text to echo".to_string(),
                    param_type: ParamType::String,
                    required: false,
                    default: Some(Value::String("default".to_string())),
                },
                ParameterSpec {
                    name: "blob".to_string(),
                    description: "optional array payload".to_string(),
                    param_type: ParamType::Array,
                    required: false,
                    default: None,
                },
            ],
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.executions.fetch_add(1, Ordering::SeqCst);
        let tag = arguments
            .get("tag")
            .and_then(Value::as_str)
            .unwrap_or("missing");
        Ok(format!("echo:{tag}"))
    }
}

/// Tool that repeats a unit string to exercise output caps and UTF-8 boundaries.
pub struct LongOutputTool;

#[async_trait]
impl Tool for LongOutputTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "long_output".to_string(),
            description: "emit a repeated string".to_string(),
            parameters: vec![
                ParameterSpec {
                    name: "unit".to_string(),
                    description: "repeated unit".to_string(),
                    param_type: ParamType::String,
                    required: false,
                    default: Some(Value::String("x".to_string())),
                },
                ParameterSpec {
                    name: "size".to_string(),
                    description: "repeat count".to_string(),
                    param_type: ParamType::Integer,
                    required: false,
                    default: Some(Value::from(1_000_i64)),
                },
            ],
            raw_json_schema: None,
        }
    }

    async fn execute(
        &self,
        _scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        let unit = arguments
            .get("unit")
            .and_then(Value::as_str)
            .unwrap_or("x");
        let size = arguments
            .get("size")
            .and_then(Value::as_i64)
            .and_then(|size| usize::try_from(size).ok())
            .unwrap_or(0);
        Ok(unit.repeat(size))
    }
}

/// Mock `SubagentSpawner` that records the parent scope, captured policy, and requested spec.
///
/// Optional `started`/`release` notifications let concurrency tests hold a spawn call in flight
/// without polling or sleeping.
#[derive(Default)]
pub struct SpawnerMock {
    pub parent_scope: Mutex<Option<ScopeId>>,
    pub captured_policy: Mutex<Option<Option<WorkspacePolicy>>>,
    pub last_spec: Mutex<Option<SubagentSpec>>,
    pub last_resume: Mutex<Option<SubagentResume>>,
    pub last_launch_kind: Mutex<Option<&'static str>>,
    pub roles: Mutex<Vec<AgentRoleInfo>>,
    pub result: Mutex<Option<SubagentResult>>,
    pub failure: Mutex<Option<String>>,
    pub started: Option<Arc<tokio::sync::Notify>>,
    pub release: Option<Arc<tokio::sync::Notify>>,
}

impl SpawnerMock {
    async fn finish_run(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
    ) -> CoreResult<SubagentResult> {
        *self.parent_scope.lock().unwrap() = Some(parent_scope.id());
        *self.captured_policy.lock().unwrap() = Some(captured_policy.cloned());
        if let Some(started) = &self.started {
            started.notify_one();
        }
        if let Some(release) = &self.release {
            release.notified().await;
        }
        if let Some(message) = self.failure.lock().unwrap().take() {
            return Err(CoreError::External {
                extension: "test-subagent".to_string(),
                message,
            });
        }
        let preset = self.result.lock().unwrap().clone();
        Ok(preset.unwrap_or_else(|| SubagentResult {
            child_agent_id: AgentId::new("child-1"),
            status: TurnCompletionStatus::Completed,
            output: "subagent output".to_string(),
            total_usage: TokenUsage::default(),
        }))
    }
}

#[async_trait]
impl SubagentSpawner for SpawnerMock {
    async fn run_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
    ) -> CoreResult<SubagentResult> {
        *self.last_launch_kind.lock().unwrap() = Some("direct");
        *self.last_spec.lock().unwrap() = Some(spec);
        self.finish_run(parent_scope, captured_policy).await
    }

    async fn run_subagent_presented(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
        _presentation: rcode_protocol::ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        self.run_subagent(parent_scope, captured_policy, spec).await
    }

    async fn run_builtin_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
    ) -> CoreResult<SubagentResult> {
        *self.last_launch_kind.lock().unwrap() = Some("builtin");
        *self.last_spec.lock().unwrap() = Some(spec);
        self.finish_run(parent_scope, captured_policy).await
    }

    async fn run_builtin_subagent_presented(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
        _presentation: rcode_protocol::ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        self.run_builtin_subagent(parent_scope, captured_policy, spec).await
    }

    async fn run_custom_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
    ) -> CoreResult<SubagentResult> {
        *self.last_launch_kind.lock().unwrap() = Some("custom");
        *self.last_spec.lock().unwrap() = Some(spec);
        self.finish_run(parent_scope, captured_policy).await
    }

    async fn run_custom_subagent_presented(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
        _presentation: rcode_protocol::ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        self.run_custom_subagent(parent_scope, captured_policy, spec).await
    }

    async fn resume_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        resume: SubagentResume,
    ) -> CoreResult<SubagentResult> {
        *self.last_launch_kind.lock().unwrap() = Some("resume");
        *self.last_resume.lock().unwrap() = Some(resume);
        self.finish_run(parent_scope, captured_policy).await
    }

    async fn resume_subagent_presented(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        resume: SubagentResume,
        _presentation: rcode_protocol::ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        self.resume_subagent(parent_scope, captured_policy, resume).await
    }

    async fn run_subagents_parallel(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        specs: Vec<SubagentSpec>,
    ) -> CoreResult<Vec<SubagentResult>> {
        let mut results = Vec::with_capacity(specs.len());
        for spec in specs {
            results.push(self.run_subagent(parent_scope, captured_policy, spec).await?);
        }
        Ok(results)
    }

    fn available_roles(&self) -> Vec<AgentRoleInfo> {
        self.roles.lock().unwrap().clone()
    }
}
