//! `TOOL-ACC-04`: subagent completion-status mapping, bounded output, and error-hook behavior.
//!
//! CTR-INV-07: isolated scopes, mock spawner, unique temp dirs, and no global state.

mod common;

use common::{
    call, caller, caller_with_policy, config_document, execute, init, policy, section_with,
    PinnedRun, SpawnerMock,
};
use rcode_core::{
    BoxFuture, ConfigDocument, ConfigSourceAuthority, CoreResult, Extension, HookOutcome, Scope,
    ScopeFilter, StateKey,
};
use rcode_protocol::{
    hooks, keys, topics, AgentId, BgTaskAck, BgTaskAdmission, BgTaskDelay, BgTaskId,
    BgTaskInvocation, BgTaskOwner, BgTaskSnapshot, BgTaskStatus, BgTaskStopOutcome, BgTaskSummary,
    BgTaskWaitOutcome, BgTaskWaitRequest, BgTaskWork, ContextMode, ParamType, SubagentResult,
    SubagentResume, AgentRoleInfo, SubagentSpawner, SubagentSpec, ThinkingLevel, TokenUsage,
    ToolCallResult, ToolErrorHookPayload, ToolFeedback, TurnCompletionStatus,
    WorkspacePolicy, BGTASK_RECORD_VERSION,
};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;

const SUBAGENT_ERRORS: StateKey<usize> = StateKey::new("test.subagent.errors");
const SUBAGENT_ERROR_OUTPUT: StateKey<Option<String>> =
    StateKey::new("test.subagent.error_output");

fn count_subagent_error<'a>(
    scope: &'a Scope,
    payload: &'a mut ToolErrorHookPayload,
) -> BoxFuture<'a, CoreResult<HookOutcome>> {
    let error = payload.error.clone();
    Box::pin(async move {
        let _ = scope.update_local(&SUBAGENT_ERRORS, |count| *count += 1);
        let _ = scope.update_local(&SUBAGENT_ERROR_OUTPUT, |output| *output = Some(error));
        Ok(HookOutcome::Continue)
    })
}

fn preset(spawner: &SpawnerMock, status: TurnCompletionStatus, output: impl Into<String>) {
    *spawner.result.lock().expect("spawner result lock") = Some(SubagentResult {
        child_agent_id: AgentId::new("child-1"),
        status,
        output: output.into(),
        total_usage: TokenUsage::default(),
    });
}

fn full_child_id_from_output(output: &str) -> &str {
    output
        .strip_prefix("child agent id: ")
        .and_then(|rest| rest.split_once('\n').map(|(id, _)| id))
        .unwrap_or_else(|| panic!("missing full child agent id header: {output}"))
}

/// Minimal scoped `BgTaskOwner` that spawns transferred work and exposes the job handles.
struct BackgroundTaskOwner {
    session_scope: Scope,
    jobs: Mutex<Vec<(String, tokio::task::JoinHandle<ToolCallResult>)>>,
}

impl BackgroundTaskOwner {
    fn new(session_scope: Scope) -> Self {
        Self {
            session_scope,
            jobs: Mutex::new(Vec::new()),
        }
    }

    fn take_job(&self, task_id: &str) -> Option<tokio::task::JoinHandle<ToolCallResult>> {
        let mut jobs = self.jobs.lock().unwrap();
        let index = jobs.iter().position(|(id, _)| id == task_id)?;
        Some(jobs.remove(index).1)
    }
}

#[async_trait::async_trait]
impl BgTaskOwner for BackgroundTaskOwner {
    fn delay(&self, duration: Duration) -> BgTaskDelay {
        Box::pin(tokio::time::sleep(duration))
    }

    fn admit(
        &self,
        caller_scope: &Scope,
        invocation: &BgTaskInvocation,
    ) -> CoreResult<BgTaskAdmission> {
        let origin = invocation.origin()?;
        let task_id = BgTaskId::new(
            invocation
                .options
                .id
                .clone()
                .expect("test requests an explicit background task id"),
        );
        task_id.validate()?;
        let scope = caller_scope.fork_supervised(&self.session_scope)?;
        scope.set_local(&keys::BGTASK_CURRENT_TASK, task_id.clone());
        Ok(BgTaskAdmission::new(task_id, origin, scope))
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
        let handle = tokio::spawn(async move {
            let result = future.await;
            match delivery {
                Some(delivery) => delivery(delivery_scope, result, None).await,
                None => result,
            }
        });
        self.jobs
            .lock()
            .unwrap()
            .push((admission.task_id.as_str().to_string(), handle));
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

async fn setup(
    max_output_chars: usize,
) -> (TempDir, Scope, Arc<SpawnerMock>, Arc<dyn Extension>) {
    let (temp, root, spawner, extension) =
        setup_with_custom(max_output_chars, false).await;
    (temp, root, spawner, extension)
}

async fn setup_with_custom(
    max_output_chars: usize,
    enable_custom_subagent: bool,
) -> (TempDir, Scope, Arc<SpawnerMock>, Arc<dyn Extension>) {
    let (temp, root, _authority, spawner, extension) = setup_with_spawner(
        max_output_chars,
        enable_custom_subagent,
        Arc::new(SpawnerMock::default()),
    )
    .await;
    (temp, root, spawner, extension)
}

async fn setup_with_spawner<S: SubagentSpawner + 'static>(
    max_output_chars: usize,
    enable_custom_subagent: bool,
    spawner: Arc<S>,
) -> (
    TempDir,
    Scope,
    ConfigSourceAuthority,
    Arc<S>,
    Arc<dyn Extension>,
) {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let (root, authority) = Scope::new_root_with_config_source(common::config_document(
        section_with(
            &workspace,
            json!({
                "max_output_chars": max_output_chars,
                "enable_custom_subagent": enable_custom_subagent,
            }),
        ),
    ));
    let service: Arc<dyn SubagentSpawner> = spawner.clone();
    root.register_service::<dyn SubagentSpawner>(service)
        .expect("spawner service");
    root.hooks()
        .register(&hooks::TOOL_ON_ERROR, 0, count_subagent_error)
        .expect("on_error hook registration");
    let extension = init(&root).await;
    common::post_init(&extension, &root).await;
    (temp, root, authority, spawner, extension)
}

struct DelegatedSpawner {
    inner: Arc<SpawnerMock>,
}

#[async_trait::async_trait]
impl SubagentSpawner for DelegatedSpawner {
    fn failure_feedback(&self) -> ToolFeedback {
        ToolFeedback::Delegated
    }

    async fn run_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
    ) -> CoreResult<SubagentResult> {
        self.inner
            .run_subagent(parent_scope, captured_policy, spec)
            .await
    }

    async fn run_subagent_presented(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
        presentation: rcode_protocol::ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        self.inner
            .run_subagent_presented(parent_scope, captured_policy, spec, presentation)
            .await
    }

    async fn run_builtin_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
    ) -> CoreResult<SubagentResult> {
        self.inner
            .run_builtin_subagent(parent_scope, captured_policy, spec)
            .await
    }

    async fn run_builtin_subagent_presented(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
        presentation: rcode_protocol::ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        self.inner
            .run_builtin_subagent_presented(parent_scope, captured_policy, spec, presentation)
            .await
    }

    async fn run_custom_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
    ) -> CoreResult<SubagentResult> {
        self.inner
            .run_custom_subagent(parent_scope, captured_policy, spec)
            .await
    }

    async fn run_custom_subagent_presented(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        spec: SubagentSpec,
        presentation: rcode_protocol::ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        self.inner
            .run_custom_subagent_presented(parent_scope, captured_policy, spec, presentation)
            .await
    }

    async fn run_subagents_parallel(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        specs: Vec<SubagentSpec>,
    ) -> CoreResult<Vec<SubagentResult>> {
        self.inner
            .run_subagents_parallel(parent_scope, captured_policy, specs)
            .await
    }

    async fn resume_subagent(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        resume: SubagentResume,
    ) -> CoreResult<SubagentResult> {
        self.inner
            .resume_subagent(parent_scope, captured_policy, resume)
            .await
    }

    async fn resume_subagent_presented(
        &self,
        parent_scope: &Scope,
        captured_policy: Option<&WorkspacePolicy>,
        resume: SubagentResume,
        presentation: rcode_protocol::ToolPresentationHandle,
    ) -> CoreResult<SubagentResult> {
        self.inner
            .resume_subagent_presented(parent_scope, captured_policy, resume, presentation)
            .await
    }

    fn available_roles(&self) -> Vec<AgentRoleInfo> {
        self.inner.available_roles()
    }
}

/// Spec: TOOL-API-04
#[tokio::test]
async fn spawn_subagent_defines_roles_and_rejects_missing_or_custom_arguments() {
    let (_temp, root, spawner, _extension) = setup(4_096).await;
    let registry = common::registry(&root);
    let no_role_definition = registry
        .get("spawn_subagent")
        .expect("visible spawn_subagent")
        .definition();
    let no_role_schema = no_role_definition
        .raw_json_schema
        .expect("role JSON Schema");
    assert_eq!(no_role_schema["properties"]["role"]["type"], "string");
    assert!(no_role_schema["properties"]["role"].get("enum").is_none());

    *spawner.roles.lock().expect("spawner roles lock") = vec![
        AgentRoleInfo {
            name: "researcher".to_string(),
            description: "Investigates questions and gathers evidence".to_string(),
        },
        AgentRoleInfo {
            name: "writer".to_string(),
            description: "Writes concise summaries".to_string(),
        },
    ];

    let definition = registry
        .get("spawn_subagent")
        .expect("visible spawn_subagent")
        .definition();
    let role = definition
        .parameters
        .iter()
        .find(|parameter| parameter.name == "role")
        .expect("role parameter");
    assert!(role.required);
    assert!(role.description.contains(
        "researcher: Investigates questions and gathers evidence"
    ));
    assert!(role.description.contains("writer: Writes concise summaries"));
    assert!(definition
        .parameters
        .iter()
        .all(|parameter| parameter.name != "resume_agent_id"));
    let context_mode = definition
        .parameters
        .iter()
        .find(|parameter| parameter.name == "context_mode")
        .expect("context_mode parameter");
    assert!(!context_mode.required);
    assert_eq!(context_mode.default, Some(json!("isolated")));

    let schema = definition.raw_json_schema.expect("role JSON Schema");
    assert_eq!(
        schema["properties"]["role"]["enum"],
        json!(["researcher", "writer"])
    );
    assert_eq!(schema["required"], json!(["role", "task", "name"]));
    assert_eq!(schema["additionalProperties"], false);
    assert!(schema["properties"].get("resume_agent_id").is_none());
    for parameter in ["task", "context_mode", "allowed_tools", "name"] {
        assert!(schema["properties"].get(parameter).is_some(), "{parameter}");
    }
    assert_eq!(schema["properties"]["name"]["pattern"], json!(r"\S"));
    assert_eq!(schema["properties"]["context_mode"]["default"], json!("isolated"));

    let caller = caller(&root);
    let missing_role = execute(
        &caller,
        vec![call(
            "missing-role",
            "spawn_subagent",
            json!({ "task": "delegate", "name": "missing role child" }),
        )],
    )
    .await;
    assert!(missing_role[0].is_error);
    assert!(missing_role[0].output.contains("invalid tool arguments"));

    let unknown_argument = execute(
        &caller,
        vec![call(
            "unknown-argument",
            "spawn_subagent",
            json!({
                "role": "researcher",
                "task": "delegate",
                "name": "unknown argument child",
                "unexpected": true
            }),
        )],
    )
    .await;
    assert!(unknown_argument[0].is_error);
    assert!(unknown_argument[0]
        .output
        .contains("invalid tool arguments"));

    let rejected_resume_id = execute(
        &caller,
        vec![call(
            "rejected-resume-id",
            "spawn_subagent",
            json!({
                "role": "researcher",
                "task": "delegate",
                "name": "rejected resume id child",
                "resume_agent_id": "resume/agent:verbatim"
            }),
        )],
    )
    .await;
    assert!(rejected_resume_id[0].is_error);
    assert!(rejected_resume_id[0]
        .output
        .contains("invalid tool arguments"));
    let model_override = execute(
        &caller,
        vec![call(
            "model-override",
            "spawn_subagent",
            json!({
                "role": "researcher",
                "task": "delegate",
                "name": "model override child",
                "model": "openai/gpt-4.1"
            }),
        )],
    )
    .await;
    assert!(model_override[0].is_error);
    assert!(model_override[0]
        .output
        .contains("invalid tool arguments"));

    let result = execute(
        &caller,
        vec![call(
            "role-call",
            "spawn_subagent",
            json!({
                "role": "researcher",
                "task": "delegate",
                "context_mode": "forked_snapshot",
                "allowed_tools": ["read"],
                "name": "research child"
            }),
        )],
    )
    .await;
    assert!(!result[0].is_error, "{}", result[0].output);
    assert!(result[0]
        .output
        .starts_with("child agent id: child-1\n"));
    assert_eq!(
        *spawner.last_launch_kind.lock().expect("launch kind lock"),
        Some("builtin")
    );
    let spec = spawner
        .last_spec
        .lock()
        .expect("last spec lock")
        .clone()
        .expect("spawner invoked");
    assert_eq!(spec.role.as_deref(), Some("researcher"));
    assert_eq!(spec.context_mode, ContextMode::ForkedSnapshot);
    assert_eq!(spec.allowed_tools, Some(vec!["read".to_string()]));
    assert_eq!(spec.name, "research child");
    assert!(spec.provider_override.is_none());
    assert!(spec.model_override.is_none());
    assert!(spec.thinking_level.is_none());

    let omitted = execute(
        &caller,
        vec![call(
            "role-call-omitted-tools",
            "spawn_subagent",
            json!({
                "role": "researcher",
                "task": "delegate with inherited tools",
                "name": "inherited tools child"
            }),
        )],
    )
    .await;
    assert!(!omitted[0].is_error, "{}", omitted[0].output);
    let omitted_spec = spawner
        .last_spec
        .lock()
        .expect("last spec lock")
        .clone()
        .expect("spawner invoked");
    assert_eq!(omitted_spec.allowed_tools, None);

    let empty = execute(
        &caller,
        vec![call(
            "role-call-empty-tools",
            "spawn_subagent",
            json!({
                "role": "researcher",
                "task": "delegate with no tools",
                "name": "empty tools child",
                "allowed_tools": []
            }),
        )],
    )
    .await;
    assert!(!empty[0].is_error, "{}", empty[0].output);
    let empty_spec = spawner
        .last_spec
        .lock()
        .expect("last spec lock")
        .clone()
        .expect("spawner invoked");
    assert_eq!(empty_spec.allowed_tools, Some(Vec::new()));
}

/// Spec: TOOL-API-04, TOOL-ACC-04, PROTO-API-06
#[tokio::test]
async fn spawn_tools_require_nonblank_name_in_schema_and_direct_execution() {
    let (_temp, root, spawner, _extension) = setup_with_custom(4_096, true).await;
    let caller = caller(&root);
    let registry = common::registry(&root);
    let policy = common::workspace_policy(&root);
    for (tool_name, base) in [
        (
            "spawn_subagent",
            json!({
                "role": "general",
                "task": "delegate",
                "context_mode": "isolated"
            }),
        ),
        (
            "spawn_custom_subagent",
            json!({
                "task": "delegate",
                "context_mode": "isolated"
            }),
        ),
    ] {
        let mut blank = base.as_object().expect("base arguments object").clone();
        blank.insert("name".to_string(), json!(" \t\n"));
        for (call_id, arguments) in [
            (format!("{tool_name}-missing-name"), base.clone()),
            (
                format!("{tool_name}-blank-name"),
                Value::Object(blank.clone()),
            ),
        ] {
            let results = execute(&caller, vec![call(&call_id, tool_name, arguments)]).await;
            assert!(results[0].is_error, "{call_id}: {}", results[0].output);
            assert!(
                results[0].output.contains("invalid tool arguments"),
                "{call_id}: {}",
                results[0].output
            );
        }
        assert!(
            spawner.last_spec.lock().expect("last spec lock").is_none(),
            "{tool_name} must not invoke the spawner without a valid name"
        );
        assert!(spawner.last_resume.lock().expect("last resume lock").is_none());

        let tool = registry.get(tool_name).expect("visible spawn tool");
        for (label, arguments) in [
            ("missing", base.as_object().expect("base arguments object").clone()),
            ("blank", blank),
        ] {
            let error = tool
                .execute(&caller, &policy, arguments)
                .await
                .expect_err("direct execution must reject a missing or blank name");
            assert!(
                error.to_string().contains("name"),
                "{tool_name} direct {label}: {error}"
            );
        }
    }
}

/// Spec: TOOL-API-04
#[tokio::test]
async fn spawn_custom_subagent_parses_model_and_forwards_overrides() {
    let (_temp, root, spawner, _extension) = setup_with_custom(4_096, true).await;
    let caller = caller(&root);
    caller.set_local(&SUBAGENT_ERRORS, 0usize);

    let definition = common::registry(&root)
        .get("spawn_custom_subagent")
        .expect("visible spawn_custom_subagent")
        .definition();
    assert!(definition
        .parameters
        .iter()
        .all(|parameter| parameter.name != "resume_agent_id"));
    let context_mode = definition
        .parameters
        .iter()
        .find(|parameter| parameter.name == "context_mode")
        .expect("context_mode parameter");
    assert!(!context_mode.required);
    assert_eq!(context_mode.default, Some(json!("isolated")));
    let schema = definition
        .raw_json_schema
        .as_ref()
        .expect("custom subagent JSON Schema");
    assert!(schema["properties"].get("resume_agent_id").is_none());
    assert_eq!(schema["required"], json!(["task", "name"]));
    assert_eq!(schema["properties"]["name"]["pattern"], json!(r"\S"));
    let name_parameter = definition
        .parameters
        .iter()
        .find(|parameter| parameter.name == "name")
        .expect("name parameter");
    assert!(name_parameter.required);
    assert_eq!(name_parameter.param_type, ParamType::String);
    assert_eq!(
        schema["properties"]["allowed_tools"]["items"]["type"],
        "string"
    );
    assert_eq!(schema["properties"]["context_mode"]["default"], json!("isolated"));
    let model_parameter = definition
        .parameters
        .iter()
        .find(|parameter| parameter.name == "model")
        .expect("model parameter");
    assert!(model_parameter
        .description
        .contains("provider/model:thinking_level"));
    assert!(model_parameter.description.contains("suffix required"));
    assert!(model_parameter.description.contains("openai/gpt-4.1:high"));
    assert!(model_parameter
        .description
        .contains("openai/gpt-4.1:vendor-deliberate-v2"));
    assert_eq!(
        schema["properties"]["model"]["pattern"],
        json!(r"^\s*(@[^\s/,:]+|[^/\s]+/[^\s]+:[^\s:,\x00-\x1f\x7f-\x9f]+)\s*$")
    );
    assert_eq!(
        schema["properties"]["model"]["examples"],
        json!([
            "openai/gpt-4.1:high",
            "openai/gpt-4.1:default",
            "openai/gpt-4.1:auto",
            "openai/gpt-4.1:vendor-deliberate-v2"
        ])
    );
    let result = execute(
        &caller,
        vec![call(
            "custom-subagent",
            "spawn_custom_subagent",
            json!({
                "task": "delegate with a custom model",
                "context_mode": "shared_workspace",
                "allowed_tools": ["read", "write"],
                "name": "custom child",
                "model": "openai/gpt-4.1:vendor-deliberate-v2",
                "system_prompt": "Follow the custom prompt.",
                "max_iterations": 3
            }),
        )],
    )
    .await;
    assert!(!result[0].is_error, "{}", result[0].output);
    assert_eq!(
        *spawner.last_launch_kind.lock().expect("launch kind lock"),
        Some("custom")
    );

    let spec = spawner
        .last_spec
        .lock()
        .expect("last spec lock")
        .clone()
        .expect("spawner invoked");
    assert_eq!(spec.name, "custom child");
    assert_eq!(spec.task, "delegate with a custom model");
    assert_eq!(spec.context_mode, ContextMode::SharedWorkspace);
    assert_eq!(spec.role, None);
    assert_eq!(
        spec.system_prompt_override.as_deref(),
        Some("Follow the custom prompt.")
    );
    assert_eq!(spec.provider_override.as_deref(), Some("openai"));
    assert_eq!(spec.model_override.as_deref(), Some("gpt-4.1"));
    assert_eq!(
        spec.thinking_level,
        Some(ThinkingLevel::Custom("vendor-deliberate-v2".to_string()))
    );
    assert_eq!(
        spec.allowed_tools,
        Some(vec!["read".to_string(), "write".to_string()])
    );
    assert_eq!(spec.max_iterations, Some(3));
    let alias_result = execute(
        &caller,
        vec![call("custom-alias", "spawn_custom_subagent", json!({
            "task": "delegate using a preset",
            "name": "preset child",
            "model": "@fast"
        }))],
    ).await;
    assert!(!alias_result[0].is_error, "{}", alias_result[0].output);
    let alias_spec = spawner.last_spec.lock().expect("last spec lock")
        .clone().expect("spawner invoked");
    assert_eq!(alias_spec.provider_override, None);
    assert_eq!(alias_spec.model_override.as_deref(), Some("@fast"));
    assert_eq!(alias_spec.thinking_level, None);
    let defaulted = execute(
        &caller,
        vec![call(
            "custom-subagent-default-context",
            "spawn_custom_subagent",
            json!({
                "task": "delegate with the default context mode",
                "name": "default context child"
            }),
        )],
    )
    .await;
    assert!(!defaulted[0].is_error, "{}", defaulted[0].output);
    let defaulted_spec = spawner
        .last_spec
        .lock()
        .expect("last spec lock")
        .clone()
        .expect("spawner invoked");
    assert_eq!(defaulted_spec.context_mode, ContextMode::Isolated);
    assert!(defaulted_spec.provider_override.is_none());
    assert!(defaulted_spec.model_override.is_none());
    assert!(defaulted_spec.thinking_level.is_none());
    assert_eq!(defaulted_spec.allowed_tools, None);

    let empty_tools = execute(
        &caller,
        vec![call(
            "custom-subagent-empty-tools",
            "spawn_custom_subagent",
            json!({
                "task": "delegate with no tools",
                "name": "custom empty tools child",
                "allowed_tools": []
            }),
        )],
    )
    .await;
    assert!(!empty_tools[0].is_error, "{}", empty_tools[0].output);
    let empty_tools_spec = spawner
        .last_spec
        .lock()
        .expect("last spec lock")
        .clone()
        .expect("spawner invoked");
    assert_eq!(empty_tools_spec.allowed_tools, Some(Vec::new()));

    let invalid_model = execute(
        &caller,
        vec![call(
            "invalid-model",
            "spawn_custom_subagent",
            json!({
                "task": "invalid model",
                "name": "invalid model child",
                "model": "not-a-model"
            }),
        )],
    )
    .await;
    assert!(invalid_model[0].is_error);
    assert!(invalid_model[0]
        .output
        .contains("invalid tool arguments"));

    let invalid_max_iterations = execute(
        &caller,
        vec![call(
            "invalid-max-iterations",
            "spawn_custom_subagent",
            json!({
                "task": "invalid iterations",
                "name": "invalid iterations child",
                "max_iterations": 0
            }),
        )],
    )
    .await;
    assert!(invalid_max_iterations[0].is_error);
    assert!(invalid_max_iterations[0]
        .output
        .contains("greater than or equal to 1"));
    let rejected_resume_id = execute(
        &caller,
        vec![call(
            "rejected-custom-resume-id",
            "spawn_custom_subagent",
            json!({
                "task": "resume ID is not a spawn argument",
                "name": "rejected custom resume id child",
                "resume_agent_id": "child-1"
            }),
        )],
    )
    .await;
    assert!(rejected_resume_id[0].is_error);
    assert!(rejected_resume_id[0]
        .output
        .contains("invalid tool arguments"));
}

/// Spec: TOOL-ACC-12
#[tokio::test]
async fn custom_subagent_default_thinking_aliases_clear_inheritance_and_preserve_raw_ids() {
    let (_temp, root, spawner, _extension) = setup_with_custom(4_096, true).await;
    let caller = caller(&root);

    let suffixless = execute(
        &caller,
        vec![call(
            "suffixless-model",
            "spawn_custom_subagent",
            json!({
                "task": "invalid model",
                "name": "suffixless model child",
                "model": "openai/gpt-4.1"
            }),
        )],
    )
    .await;
    assert!(suffixless[0].is_error);
    assert!(suffixless[0]
        .output
        .contains("invalid tool arguments"));
    assert!(spawner.last_spec.lock().expect("last spec lock").is_none());

    let raw_model_id = "gpt-4.1:preview/legacy";
    for suffix in ["default", "auto", "none"] {
        let model = format!("openai/{raw_model_id}:{suffix}");
        let result = execute(
            &caller,
            vec![call(
                suffix,
                "spawn_custom_subagent",
                json!({
                    "task": "delegate with an explicit model",
                    "name": format!("{suffix} model child"),
                    "model": model
                }),
            )],
        )
        .await;
        assert!(!result[0].is_error, "{}", result[0].output);

        let spec = spawner
            .last_spec
            .lock()
            .expect("last spec lock")
            .clone()
            .expect("spawner invoked");
        assert_eq!(spec.provider_override.as_deref(), Some("openai"));
        assert_eq!(spec.model_override.as_deref(), Some(raw_model_id));
        assert_eq!(
            spec.thinking_level,
            if suffix == "none" {
                Some(ThinkingLevel::None)
            } else {
                None
            }
        );
    }
}

#[tokio::test]
async fn spawn_subagent_forwards_the_captured_policy_snapshot() {
    let (_temp, root, spawner, _extension) = setup(4_096).await;
    let caller = caller(&root);
    caller.set_local(&SUBAGENT_ERRORS, 0usize);

    let results = execute(
        &caller,
        vec![call(
            "1",
            "spawn_subagent",
            json!({ "role": "task", "task": "delegate", "name": "captured policy child" }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);

    let captured = spawner
        .captured_policy
        .lock()
        .expect("captured policy lock")
        .clone()
        .expect("spawner invoked");
    let captured = captured.expect("Some captured policy forwarded");
    assert_eq!(captured, common::workspace_policy(&root));
    let spec = spawner
        .last_spec
        .lock()
        .expect("last spec lock")
        .clone()
        .expect("spawner invoked");
    assert_eq!(spec.context_mode, ContextMode::Isolated);
}

#[tokio::test]
async fn default_dot_root_config_forwards_the_captured_policy_snapshot() {
    // `ConfigDocument::new()` leaves `tool_runtime` at `ToolRuntimeConfig::default()`:
    // `workspace_root = "."`. `canonicalize(".")` resolves the process CWD without mutating it
    // (CTR-INV-07), so this path is CWD-independent and touches no global state.
    let root = Scope::new_root(ConfigDocument::new());
    let spawner = Arc::new(SpawnerMock::default());
    let service: Arc<dyn SubagentSpawner> = spawner.clone();
    root.register_service::<dyn SubagentSpawner>(service)
        .expect("spawner service");
    root.hooks()
        .register(&hooks::TOOL_ON_ERROR, 0, count_subagent_error)
        .expect("on_error hook registration");
    let extension = init(&root).await;
    common::post_init(&extension, &root).await;

    let caller = caller(&root);
    caller.set_local(&SUBAGENT_ERRORS, 0usize);

    let results = execute(
        &caller,
        vec![call(
            "1",
            "spawn_subagent",
            json!({
                "role": "task",
                "task": "delegate default dot root",
                "name": "dot root child"
            }),
        )],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);

    let captured = spawner
        .captured_policy
        .lock()
        .expect("captured policy lock")
        .clone()
        .expect("spawner invoked");
    let captured = captured.expect("Some captured policy forwarded");
    assert_eq!(captured.workspace_root, PathBuf::from("."));
    assert_eq!(captured, common::workspace_policy(&root));
}

#[tokio::test]
async fn subagent_statuses_map_to_success_or_error_and_preserve_the_status() {
    let (_temp, root, spawner, _extension) = setup(4_096).await;
    let caller = caller(&root);
    caller.set_local(&SUBAGENT_ERRORS, 0usize);
    caller.set_local(&SUBAGENT_ERROR_OUTPUT, None);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("call completed subscription");

    let cases = [
        (
            TurnCompletionStatus::Completed,
            false,
            "completed",
            ToolFeedback::Standard,
        ),
        (
            TurnCompletionStatus::ShortCircuited,
            false,
            "short_circuited",
            ToolFeedback::Standard,
        ),
        (
            TurnCompletionStatus::Cancelled,
            true,
            "cancelled",
            ToolFeedback::Standard,
        ),
        (
            TurnCompletionStatus::Failed,
            true,
            "failed",
            ToolFeedback::Standard,
        ),
        (
            TurnCompletionStatus::MaxIterationsReached,
            true,
            "max_iterations_reached",
            ToolFeedback::Standard,
        ),
    ];

    let mut expected_errors = 0_usize;
    for (index, (status, expects_error, label, expected_feedback)) in cases.into_iter().enumerate() {
        preset(&spawner, status, format!("child output {index}"));
        let call_id = format!("call-{index}");
        let results = execute(
            &caller,
            vec![call(
                &call_id,
                "spawn_subagent",
                json!({
                    "role": "general",
                    "task": "inspect the workspace",
                    "name": format!("status child {index}")
                }),
            )],
        )
        .await;

        let result = &results[0];
        assert_eq!(result.is_error, expects_error, "{}", result.output);
        let message = result.output.as_str();
        assert!(
            message.starts_with("child agent id: child-1\n"),
            "{message}"
        );
        assert!(!result.truncated, "{}", result.output);
        assert!(
            result.output.contains(&format!("subagent status: {label}")),
            "{}",
            result.output
        );
        assert!(
            result.output.contains(&format!("child output {index}")),
            "{}",
            result.output
        );

        let event = completed.recv().await.expect("tool completion event");
        assert_eq!(event.payload.result, *result);
        assert_eq!(event.payload.feedback, expected_feedback);

        if expects_error {
            expected_errors += 1;
        }
        assert_eq!(
            caller
                .get_local(&SUBAGENT_ERRORS)
                .expect("error state type")
                .expect("error state recorded"),
            expected_errors,
            "unexpected tool.on_error count after status {status:?}"
        );
    }

    assert_eq!(expected_errors, 3);
}

#[tokio::test]
async fn delegated_spawner_owns_actual_child_failure_feedback() {
    let delegated = Arc::new(DelegatedSpawner {
        inner: Arc::new(SpawnerMock::default()),
    });
    let (_temp, root, _authority, spawner, _extension) =
        setup_with_spawner(4_096, false, delegated).await;
    let caller = caller(&root);
    caller.set_local(&SUBAGENT_ERRORS, 0usize);
    caller.set_local(&SUBAGENT_ERROR_OUTPUT, None);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("call completed subscription");
    preset(
        &spawner.inner,
        TurnCompletionStatus::Failed,
        "child failure details",
    );

    let results = execute(
        &caller,
        vec![call(
            "delegated-child-failure",
            "spawn_subagent",
            json!({
                "role": "general",
                "task": "inspect the workspace",
                "name": "delegated failure child"
            }),
        )],
    )
    .await;
    let result = &results[0];
    assert!(result.is_error, "{}", result.output);
    assert_eq!(
        caller
            .get_local(&SUBAGENT_ERROR_OUTPUT)
            .expect("error output state type")
            .expect("error output recorded"),
        Some(result.output.clone())
    );

    let event = completed.recv().await.expect("tool completion event");
    assert_eq!(event.payload.result, *result);
    assert_eq!(event.payload.feedback, ToolFeedback::Delegated);
}

#[tokio::test]
async fn pre_child_spawn_failure_uses_standard_tool_feedback() {
    let delegated = Arc::new(DelegatedSpawner {
        inner: Arc::new(SpawnerMock::default()),
    });
    let (_temp, root, _authority, spawner, _extension) =
        setup_with_spawner(4_096, false, delegated).await;
    let caller = caller(&root);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("call completed subscription");
    *spawner.inner.failure.lock().expect("spawner failure lock") =
        Some("spawn was rejected".to_string());

    let results = execute(
        &caller,
        vec![call(
            "failed-spawn",
            "spawn_subagent",
            json!({
                "role": "general",
                "task": "inspect the workspace",
                "name": "pre child failure child"
            }),
        )],
    )
    .await;
    assert!(results[0].is_error, "{}", results[0].output);

    let event = completed.recv().await.expect("tool completion event");
    assert_eq!(event.payload.result, results[0]);
    assert_eq!(event.payload.feedback, ToolFeedback::Standard);
}

#[tokio::test]
async fn oversized_subagent_output_is_truncated_for_success_and_error() {
    // 256 is the minimum permitted cap; the mandatory status text must still survive.
    let (_temp, root, spawner, _extension) = setup(256).await;
    let caller = caller(&root);
    caller.set_local(&SUBAGENT_ERRORS, 0usize);

    preset(&spawner, TurnCompletionStatus::Completed, "y".repeat(1_000));
    let results = execute(
        &caller,
        vec![call(
            "1",
            "spawn_subagent",
            json!({
                "role": "general",
                "task": "large success",
                "name": "large success child"
            }),
        )],
    )
    .await;
    let result = &results[0];
    assert!(!result.is_error, "{}", result.output);
    assert!(result.truncated, "{}", result.output);
    assert_eq!(result.output.len(), 256);
    assert!(
        result
            .output
            .starts_with("child agent id: child-1\nsubagent status: completed\n"),
        "{}",
        result.output
    );
    assert!(
        result.output.contains("subagent status: completed"),
        "{}",
        result.output
    );
    assert_eq!(
        caller
            .get_local(&SUBAGENT_ERRORS)
            .expect("error state type")
            .expect("error state recorded"),
        0
    );

    preset(&spawner, TurnCompletionStatus::Failed, "z".repeat(1_000));
    let results = execute(
        &caller,
        vec![call(
            "2",
            "spawn_subagent",
            json!({
                "role": "general",
                "task": "large failure",
                "name": "large failure child"
            }),
        )],
    )
    .await;
    let result = &results[0];
    assert!(result.is_error, "{}", result.output);
    assert!(result.truncated, "{}", result.output);
    assert_eq!(result.output.len(), 256);
    assert!(
        result
            .output
            .starts_with("child agent id: child-1\nsubagent status: failed\n"),
        "{}",
        result.output
    );
    assert!(
        result.output.contains("subagent status: failed"),
        "{}",
        result.output
    );
    assert_eq!(
        caller
            .get_local(&SUBAGENT_ERRORS)
            .expect("error state type")
            .expect("error state recorded"),
        1
    );
}

#[tokio::test]
async fn failed_child_results_preserve_actual_id_with_minimum_budget_for_both_bridges() {
    let (_temp, root, spawner, _extension) = setup_with_custom(256, true).await;
    let caller = caller(&root);
    caller.set_local(&SUBAGENT_ERRORS, 0usize);
    caller.set_local(&SUBAGENT_ERROR_OUTPUT, None);
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("call completed subscription");

    let actual_id = format!("actual-{}", "x".repeat(203));
    assert_eq!(actual_id.len(), 210);
    let actual_id_line = format!("child agent id: {actual_id}\n");
    let cases = [
        (
            "role-call",
            "spawn_subagent",
            json!({
                "role": "general",
                "task": "role bridge failure",
                "name": "role failure child",
            }),
            Some("role failure child"),
            TurnCompletionStatus::Failed,
            "failed",
        ),
        (
            "custom-call",
            "spawn_custom_subagent",
            json!({
                "task": "custom bridge failure",
                "name": "custom failure child",
            }),
            Some("custom failure child"),
            TurnCompletionStatus::Cancelled,
            "cancelled",
        ),
        (
            "resume-call",
            "resume_subagent",
            json!({
                "agent_id": "requested-target",
            }),
            None,
            TurnCompletionStatus::Failed,
            "failed",
        ),
    ];

    for (
        index,
        (call_id, name, arguments, expected_spec_name, status, status_label),
    ) in cases.into_iter().enumerate()
    {
        *spawner.result.lock().expect("spawner result lock") = Some(SubagentResult {
            child_agent_id: AgentId::new(actual_id.clone()),
            status,
            output: "child failure details".to_string(),
            total_usage: TokenUsage::default(),
        });

        let results = execute(&caller, vec![call(call_id, name, arguments)]).await;
        let result = &results[0];
        assert!(result.is_error, "{}", result.output);
        assert!(result.truncated, "{}", result.output);
        assert_eq!(result.output.len(), 256);
        assert!(
            result.output.starts_with(&actual_id_line),
            "{}",
            result.output
        );
        assert!(
            result.output.contains(&format!("subagent status: {status_label}")),
            "{}",
            result.output
        );
        assert_eq!(
            caller
                .get_local(&SUBAGENT_ERROR_OUTPUT)
                .expect("error output state type")
                .expect("error output recorded"),
            Some(result.output.clone())
        );
        assert_ne!(actual_id, "requested-target");
        if name == "resume_subagent" {
            let resume = spawner
                .last_resume
                .lock()
                .expect("last resume lock")
                .clone()
                .expect("resume invocation");
            assert_eq!(resume.agent_id, AgentId::new("requested-target"));
            assert!(resume.task.is_none());
        } else {
            let spec = spawner
                .last_spec
                .lock()
                .expect("last spec lock")
                .clone()
                .expect("spawn invocation");
            assert_eq!(spec.name, expected_spec_name.expect("spawn case name"));
        }
        assert_eq!(
            caller
                .get_local(&SUBAGENT_ERRORS)
                .expect("error state type")
                .expect("error state recorded"),
            index + 1
        );

        let event = completed.recv().await.expect("call completed event");
        assert_eq!(event.payload.result, *result);
        assert!(event.payload.result.is_error);
        assert_eq!(event.payload.result.call_id, call_id);
    }
}

/// Spec: TOOL-API-04, AGT-API-05, PROTO-API-01
#[tokio::test]
async fn spawn_output_full_child_id_roundtrips_into_resume_at_minimum_budget() {
    // 256 is the minimum permitted cap. The canonical readable child ID must survive intact and
    // be accepted verbatim by resume, rather than any shortened display form.
    let (_temp, root, spawner, _extension) = setup_with_custom(256, true).await;
    let caller = caller(&root);
    caller.set_local(&SUBAGENT_ERRORS, 0usize);
    let expected_id = "agent-amber-river-otter";

    for (index, (spawn_call_id, spawn_tool, spawn_arguments)) in [
        (
            "spawn-builtin",
            "spawn_subagent",
            json!({
                "role": "general",
                "task": "delegate",
                "name": "roundtrip builtin child"
            }),
        ),
        (
            "spawn-custom",
            "spawn_custom_subagent",
            json!({
                "task": "custom delegate",
                "name": "roundtrip custom child"
            }),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        *spawner.result.lock().expect("spawner result lock") = Some(SubagentResult {
            child_agent_id: AgentId::new(expected_id),
            status: TurnCompletionStatus::Completed,
            output: "y".repeat(1_000),
            total_usage: TokenUsage::default(),
        });
        let spawned = execute(
            &caller,
            vec![call(spawn_call_id, spawn_tool, spawn_arguments)],
        )
        .await;
        let result = &spawned[0];
        assert!(!result.is_error, "{}", result.output);
        assert!(result.truncated, "{}", result.output);
        assert_eq!(result.output.len(), 256);
        assert!(
            result.output.starts_with(&format!(
                "child agent id: {expected_id}\nsubagent status: completed\n"
            )),
            "{}",
            result.output
        );
        let spawned_id = full_child_id_from_output(&result.output).to_string();
        assert_eq!(spawned_id, expected_id);

        *spawner.result.lock().expect("spawner result lock") = Some(SubagentResult {
            child_agent_id: AgentId::new(spawned_id.as_str()),
            status: TurnCompletionStatus::Completed,
            output: "z".repeat(1_000),
            total_usage: TokenUsage::default(),
        });
        let resume_call_id = format!("resume-{index}");
        let resumed = execute(
            &caller,
            vec![call(
                &resume_call_id,
                "resume_subagent",
                json!({ "agent_id": spawned_id.clone(), "task": "continue the work" }),
            )],
        )
        .await;
        let result = &resumed[0];
        assert!(!result.is_error, "{}", result.output);
        assert!(result.truncated, "{}", result.output);
        assert_eq!(result.output.len(), 256);
        assert!(
            result.output.starts_with(&format!(
                "child agent id: {spawned_id}\nsubagent status: completed\n"
            )),
            "{}",
            result.output
        );
        let resume = spawner
            .last_resume
            .lock()
            .expect("last resume lock")
            .clone()
            .expect("resume invocation");
        assert_eq!(resume.agent_id, AgentId::new(spawned_id));
        assert_eq!(resume.task.as_deref(), Some("continue the work"));
    }

    assert_eq!(
        caller
            .get_local(&SUBAGENT_ERRORS)
            .expect("error state type")
            .expect("error state recorded"),
        0
    );
}

/// Spec: TOOL-API-04, PROTO-API-01, PROTO-API-04
#[tokio::test]
async fn background_spawn_and_resume_results_keep_full_child_id_at_minimum_budget() {
    // The background acknowledgement carries only the task ID; the transferred real result still
    // carries the full pre-status child ID prefix under the minimum 256-character output bound.
    let (_temp, root, spawner, _extension) = setup(256).await;
    let caller = caller(&root);
    caller.set_local(&SUBAGENT_ERRORS, 0usize);
    let owner = Arc::new(BackgroundTaskOwner::new(root.clone()));
    let service: Arc<dyn BgTaskOwner> = owner.clone();
    caller
        .register_service::<dyn BgTaskOwner>(service)
        .expect("background owner service");
    let expected_id = "agent-amber-river-otter";

    *spawner.result.lock().expect("spawner result lock") = Some(SubagentResult {
        child_agent_id: AgentId::new(expected_id),
        status: TurnCompletionStatus::Completed,
        output: "y".repeat(1_000),
        total_usage: TokenUsage::default(),
    });
    let spawned_ack = execute(
        &caller,
        vec![call(
            "background-spawn",
            "spawn_subagent",
            json!({
                "role": "general",
                "task": "background delegate",
                "name": "background child",
                "description": "background child",
                "bgtask": {
                    "id": "spawn-child-task",
                    "mode": "background"
                }
            }),
        )],
    )
    .await;
    let ack = &spawned_ack[0];
    assert!(!ack.is_error, "{}", ack.output);
    assert!(ack.output.contains("spawn-child-task"), "{}", ack.output);
    assert!(
        !ack.output.contains(expected_id),
        "acknowledgement must not substitute the child result: {}",
        ack.output
    );
    let spawned = owner
        .take_job("spawn-child-task")
        .expect("background spawn job")
        .await
        .expect("background spawn task");
    assert!(!spawned.is_error, "{}", spawned.output);
    assert!(spawned.truncated, "{}", spawned.output);
    assert_eq!(spawned.output.len(), 256);
    assert!(
        spawned.output.starts_with(&format!(
            "child agent id: {expected_id}\nsubagent status: completed\n"
        )),
        "{}",
        spawned.output
    );
    let spawned_id = full_child_id_from_output(&spawned.output).to_string();
    assert_eq!(spawned_id, expected_id);

    *spawner.result.lock().expect("spawner result lock") = Some(SubagentResult {
        child_agent_id: AgentId::new(spawned_id.as_str()),
        status: TurnCompletionStatus::Failed,
        output: "z".repeat(1_000),
        total_usage: TokenUsage::default(),
    });
    let resumed_ack = execute(
        &caller,
        vec![call(
            "background-resume",
            "resume_subagent",
            json!({
                "agent_id": spawned_id.clone(),
                "task": "background continue",
                "description": "background resume",
                "bgtask": {
                    "id": "resume-child-task",
                    "mode": "background"
                }
            }),
        )],
    )
    .await;
    let ack = &resumed_ack[0];
    assert!(!ack.is_error, "{}", ack.output);
    assert!(ack.output.contains("resume-child-task"), "{}", ack.output);
    assert!(
        !ack.output.contains(&spawned_id),
        "acknowledgement must not substitute the child result: {}",
        ack.output
    );
    let resumed = owner
        .take_job("resume-child-task")
        .expect("background resume job")
        .await
        .expect("background resume task");
    assert!(resumed.is_error, "{}", resumed.output);
    assert!(resumed.truncated, "{}", resumed.output);
    assert_eq!(resumed.output.len(), 256);
    assert!(
        resumed.output.starts_with(&format!(
            "child agent id: {spawned_id}\nsubagent status: failed\n"
        )),
        "{}",
        resumed.output
    );
    let resume = spawner
        .last_resume
        .lock()
        .expect("last resume lock")
        .clone()
        .expect("resume invocation");
    assert_eq!(resume.agent_id, AgentId::new(spawned_id));
    assert_eq!(resume.task.as_deref(), Some("background continue"));
}

/// Spec: TOOL-API-04, TOOL-ACC-04, AGT-API-05
#[tokio::test]
async fn resume_subagent_schema_is_strict_and_validates_nonblank_arguments() {
    let (_temp, root, spawner, _extension) = setup(4_096).await;
    let definition = common::registry(&root)
        .get("resume_subagent")
        .expect("visible resume_subagent")
        .definition();
    assert_eq!(definition.name, "resume_subagent");
    assert!(definition
        .description
        .contains("Resume an existing child subagent and return its output"));
    assert!(definition.description.contains("agent_id"));
    assert!(definition.description.contains("spawn_subagent output"));
    assert!(definition.description.contains("continue the conversation"));
    assert!(definition.description.contains("interrupted request"));
    assert!(definition.description.contains("without adding input"));
    assert!(definition.description.contains("completed requests require a new task"));
    let parameter_names: Vec<&str> = definition
        .parameters
        .iter()
        .map(|parameter| parameter.name.as_str())
        .collect();
    assert_eq!(parameter_names, vec!["agent_id", "task"]);
    let agent_id = definition
        .parameters
        .iter()
        .find(|parameter| parameter.name == "agent_id")
        .expect("agent_id parameter");
    assert!(agent_id.required);
    assert_eq!(agent_id.param_type, ParamType::String);
    assert!(agent_id.description.contains("spawn_subagent"));
    let task = definition
        .parameters
        .iter()
        .find(|parameter| parameter.name == "task")
        .expect("task parameter");
    assert!(!task.required);
    assert_eq!(task.param_type, ParamType::String);
    assert!(task.default.is_none());
    assert!(task.description.contains("continue the conversation"));
    assert!(task.description.contains("interrupted request"));
    assert!(task.description.contains("without adding input"));

    let schema = definition.raw_json_schema.expect("resume JSON Schema");
    assert_eq!(schema["required"], json!(["agent_id"]));
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(schema["properties"].as_object().unwrap().len(), 2);
    assert!(schema["properties"].get("resume_agent_id").is_none());
    assert_eq!(schema["properties"]["agent_id"]["type"], "string");
    assert_eq!(schema["properties"]["task"]["type"], "string");
    assert_eq!(schema["properties"]["agent_id"]["pattern"], json!(r"\S"));
    assert_eq!(schema["properties"]["task"]["pattern"], json!(r"\S"));

    let caller = caller(&root);
    for (call_id, arguments) in [
        ("missing-agent", json!({})),
        ("unknown-name", json!({ "agent_id": "child-1", "name": "rename" })),
        ("unknown-role", json!({ "agent_id": "child-1", "role": "task" })),
        ("unknown-resume", json!({ "agent_id": "child-1", "resume_agent_id": "child-2" })),
        ("blank-agent", json!({ "agent_id": " \t\n" })),
        ("blank-task", json!({ "agent_id": "child-1", "task": "   " })),
    ] {
        let results = execute(
            &caller,
            vec![call(call_id, "resume_subagent", arguments)],
        )
        .await;
        assert!(results[0].is_error, "{call_id}: {}", results[0].output);
        assert!(
            results[0].output.contains("invalid tool arguments"),
            "{call_id}: {}",
            results[0].output
        );
        assert!(
            !results[0].output.contains("child-1")
                && !results[0].output.contains("child-2")
                && !results[0].output.contains("resume/agent:verbatim")
                && !results[0].output.contains("rename"),
            "{call_id}: schema rejection must be value-free: {}",
            results[0].output
        );
    }
    assert!(spawner.last_resume.lock().unwrap().is_none());

    let continued = execute(
        &caller,
        vec![call(
            "continue",
            "resume_subagent",
            json!({ "agent_id": "agent/x:resume", "task": " continue the work " }),
        )],
    )
    .await;
    assert!(!continued[0].is_error, "{}", continued[0].output);
    assert!(continued[0].output.starts_with("child agent id: child-1\n"));
    let resume = spawner
        .last_resume
        .lock()
        .unwrap()
        .clone()
        .expect("resume invocation");
    assert_eq!(resume.agent_id, AgentId::new("agent/x:resume"));
    assert_eq!(resume.task.as_deref(), Some(" continue the work "));
    assert!(resume.allow_builtin);
    assert!(!resume.allow_custom);
    assert_eq!(
        *spawner.last_launch_kind.lock().expect("launch kind lock"),
        Some("resume")
    );

    let retried = execute(
        &caller,
        vec![call(
            "retry",
            "resume_subagent",
            json!({ "agent_id": "agent/x:resume" }),
        )],
    )
    .await;
    assert!(!retried[0].is_error, "{}", retried[0].output);
    let resume = spawner
        .last_resume
        .lock()
        .unwrap()
        .clone()
        .expect("resume invocation");
    assert_eq!(resume.agent_id, AgentId::new("agent/x:resume"));
    assert!(resume.task.is_none());
}

/// Spec: TOOL-API-04, TOOL-ACC-06
#[tokio::test]
async fn resume_subagent_visibility_and_limits_follow_current_toggles() {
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
    common::post_init(&extension, &root).await;
    let registry = common::registry(&root);
    let mut run = PinnedRun::start(&extension, &root, &authority);
    let caller = caller(&root);

    let results = execute(
        &caller,
        vec![call("builtin", "resume_subagent", json!({ "agent_id": "child-1" }))],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    let resume = spawner.last_resume.lock().unwrap().clone().expect("resume");
    assert!(resume.allow_builtin && !resume.allow_custom);
    assert_eq!(
        spawner
            .captured_policy
            .lock()
            .unwrap()
            .clone()
            .expect("captured policy"),
        Some(common::workspace_policy(&root))
    );

    *spawner.last_resume.lock().unwrap() = None;
    run.reload(config_document(section_with(
        &workspace,
        json!({
            "enable_builtin_subagent_tool": false,
            "enable_custom_subagent": true,
        }),
    )))
    .await;
    assert!(registry.get("spawn_subagent").is_none());
    assert!(registry.get("spawn_custom_subagent").is_some());
    assert!(registry.get("resume_subagent").is_some());
    let results = execute(
        &caller,
        vec![call("custom", "resume_subagent", json!({ "agent_id": "child-1" }))],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    let resume = spawner.last_resume.lock().unwrap().clone().expect("resume");
    assert!(!resume.allow_builtin && resume.allow_custom);

    run.reload(config_document(section_with(
        &workspace,
        json!({
            "enable_builtin_subagent_tool": false,
            "enable_custom_subagent": false,
        }),
    )))
    .await;
    assert!(registry.get("spawn_subagent").is_none());
    assert!(registry.get("spawn_custom_subagent").is_none());
    assert!(registry.get("resume_subagent").is_none());
    let results = execute(
        &caller,
        vec![call("hidden", "resume_subagent", json!({ "agent_id": "child-1" }))],
    )
    .await;
    assert!(results[0].is_error);
    assert!(results[0].output.contains("unknown tool 'resume_subagent'"));

    run.reload(config_document(section_with(
        &workspace,
        json!({
            "enable_builtin_subagent_tool": true,
            "enable_custom_subagent": true,
        }),
    )))
    .await;
    assert!(registry.get("resume_subagent").is_some());
    let results = execute(
        &caller,
        vec![call("both", "resume_subagent", json!({ "agent_id": "child-1" }))],
    )
    .await;
    assert!(!results[0].is_error, "{}", results[0].output);
    let resume = spawner.last_resume.lock().unwrap().clone().expect("resume");
    assert!(resume.allow_builtin && resume.allow_custom);

    run.stop().await;
}

/// Spec: TOOL-API-04, TOOL-ACC-04
#[tokio::test]
async fn resume_subagent_shares_status_mapping_and_bounded_output() {
    let (_temp, root, spawner, _extension) = setup(256).await;
    let caller = caller(&root);
    caller.set_local(&SUBAGENT_ERRORS, 0usize);

    for (status, expects_error, label) in [
        (TurnCompletionStatus::Completed, false, "completed"),
        (TurnCompletionStatus::ShortCircuited, false, "short_circuited"),
        (
            TurnCompletionStatus::MaxIterationsReached,
            true,
            "max_iterations_reached",
        ),
    ] {
        preset(&spawner, status, "w".repeat(1_000));
        let results = execute(
            &caller,
            vec![call(
                "resume-status",
                "resume_subagent",
                json!({ "agent_id": "child-1", "task": "continue" }),
            )],
        )
        .await;
        let result = &results[0];
        assert_eq!(result.is_error, expects_error, "{}", result.output);
        assert!(result.truncated, "{}", result.output);
        assert_eq!(result.output.len(), 256);
        assert!(
            result
                .output
                .starts_with("child agent id: child-1\nsubagent status: "),
            "{}",
            result.output
        );
        assert!(
            result.output.contains(&format!("subagent status: {label}")),
            "{}",
            result.output
        );
    }
}

/// Spec: TOOL-API-04, TOOL-ACC-06
#[tokio::test]
async fn in_flight_resume_keeps_sampled_limits_and_survives_disable_reload() {
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let spawner = Arc::new(SpawnerMock {
        started: Some(Arc::clone(&started)),
        release: Some(Arc::clone(&release)),
        ..SpawnerMock::default()
    });
    *spawner.result.lock().unwrap() = Some(SubagentResult {
        child_agent_id: AgentId::new("child-1"),
        status: TurnCompletionStatus::Completed,
        output: "z".repeat(1_000),
        total_usage: TokenUsage::default(),
    });
    let (temp, root, authority, spawner, extension) =
        setup_with_spawner(4_096, false, spawner).await;
    let workspace = temp.path().join("workspace");
    root.config_store()
        .freeze_startup()
        .expect("freeze startup configuration");
    let registry = common::registry(&root);
    let mut run = PinnedRun::start(&extension, &root, &authority);
    let caller = caller(&root);
    let task_caller = caller.clone();
    let batch = tokio::spawn(async move {
        execute(
            &task_caller,
            vec![call(
                "inflight-resume",
                "resume_subagent",
                json!({ "agent_id": "child-1" }),
            )],
        )
        .await
    });

    started.notified().await;
    run.reload(config_document(section_with(
        &workspace,
        json!({
            "max_output_chars": 256,
            "enable_builtin_subagent_tool": false,
            "enable_custom_subagent": false,
        }),
    )))
    .await;
    assert!(registry.get("resume_subagent").is_none());

    release.notify_one();
    let results = batch.await.expect("in-flight batch");
    assert!(!results[0].is_error, "{}", results[0].output);
    assert!(!results[0].truncated, "{}", results[0].output);
    assert!(results[0].output.len() > 1_000);
    assert!(results[0].output.contains(&"z".repeat(1_000)));
    let resume = spawner
        .last_resume
        .lock()
        .unwrap()
        .clone()
        .expect("resume invocation");
    assert!(resume.allow_builtin && !resume.allow_custom);

    let results = execute(
        &caller,
        vec![call(
            "after-resume",
            "resume_subagent",
            json!({ "agent_id": "child-1" }),
        )],
    )
    .await;
    assert!(results[0].is_error);
    assert!(results[0].output.contains("unknown tool 'resume_subagent'"));

    run.stop().await;
}

/// Spec: TOOL-API-04, TOOL-ACC-04, AGT-API-05
#[tokio::test]
async fn resume_subagent_timeout_returns_ordinary_uncertain_error_result() {
    let started = Arc::new(tokio::sync::Notify::new());
    let spawner = Arc::new(SpawnerMock {
        started: Some(Arc::clone(&started)),
        release: Some(Arc::new(tokio::sync::Notify::new())),
        ..SpawnerMock::default()
    });
    let (temp, root, _authority, spawner, _extension) =
        setup_with_spawner(4_096, false, spawner).await;
    let workspace = temp.path().join("workspace");
    let caller = caller_with_policy(
        &root,
        policy(Vec::new(), workspace, 50, 4_096),
    );
    let mut completed = caller
        .event_bus()
        .subscribe_observer(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)
        .expect("call completed subscription");

    let results = execute(
        &caller,
        vec![call(
            "resume-timeout",
            "resume_subagent",
            json!({ "agent_id": "child-1" }),
        )],
    )
    .await;
    let result = &results[0];
    assert!(result.is_error, "{}", result.output);
    assert!(
        result.output.contains("timed out"),
        "timeout must stay an ordinary error result: {}",
        result.output
    );
    assert!(spawner.last_resume.lock().unwrap().is_some());
    let event = completed.recv().await.expect("completion event");
    assert_eq!(event.payload.result, *result);
    assert!(event.payload.result.is_error);
    assert_eq!(event.payload.feedback, ToolFeedback::Standard);
}
