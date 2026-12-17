//! `TOOL-ACC-04`: subagent completion-status mapping, bounded output, and error-hook behavior.
//!
//! CTR-INV-07: isolated scopes, mock spawner, unique temp dirs, and no global state.

mod common;

use common::{call, caller, execute, init, section_with, SpawnerMock};
use rcode_core::{
    BoxFuture, ConfigDocument, CoreResult, Extension, HookOutcome, Scope, ScopeFilter, StateKey,
};
use rcode_protocol::{
    hooks, topics, AgentId, ContextMode, ParamType, SubagentResult, SubagentRoleInfo,
    SubagentSpawner, SubagentSpec, ThinkingLevel, TokenUsage, ToolErrorHookPayload, ToolFeedback,
    TurnCompletionStatus, WorkspacePolicy,
};
use serde_json::json;
use std::path::PathBuf;
use std::sync::Arc;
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

async fn setup(
    max_output_bytes: usize,
) -> (TempDir, Scope, Arc<SpawnerMock>, Arc<dyn Extension>) {
    setup_with_custom(max_output_bytes, false).await
}

async fn setup_with_custom(
    max_output_bytes: usize,
    enable_custom_subagent: bool,
) -> (TempDir, Scope, Arc<SpawnerMock>, Arc<dyn Extension>) {
    setup_with_spawner(
        max_output_bytes,
        enable_custom_subagent,
        Arc::new(SpawnerMock::default()),
    )
    .await
}

async fn setup_with_spawner<S: SubagentSpawner + 'static>(
    max_output_bytes: usize,
    enable_custom_subagent: bool,
    spawner: Arc<S>,
) -> (TempDir, Scope, Arc<S>, Arc<dyn Extension>) {
    let temp = TempDir::new().expect("temp dir");
    let workspace = temp.path().join("workspace");
    std::fs::create_dir(&workspace).expect("workspace dir");

    let root = Scope::new_root(common::config_document(section_with(
        &workspace,
        json!({
            "max_output_bytes": max_output_bytes,
            "enable_custom_subagent": enable_custom_subagent,
        }),
    )));
    let service: Arc<dyn SubagentSpawner> = spawner.clone();
    root.register_service::<dyn SubagentSpawner>(service)
        .expect("spawner service");
    root.hooks()
        .register(&hooks::TOOL_ON_ERROR, 0, count_subagent_error)
        .expect("on_error hook registration");
    let extension = init(&root).await;
    common::post_init(&extension, &root).await;
    (temp, root, spawner, extension)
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

    fn available_roles(&self) -> Vec<SubagentRoleInfo> {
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
        SubagentRoleInfo {
            name: "researcher".to_string(),
            description: "Investigates questions and gathers evidence".to_string(),
        },
        SubagentRoleInfo {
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
    let resume_parameter = definition
        .parameters
        .iter()
        .find(|parameter| parameter.name == "resume_agent_id")
        .expect("resume_agent_id parameter");
    assert!(!resume_parameter.required);
    assert_eq!(resume_parameter.param_type, ParamType::String);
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
    assert_eq!(schema["required"], json!(["role", "task"]));
    assert_eq!(schema["additionalProperties"], false);
    assert_eq!(
        schema["properties"]["resume_agent_id"]["type"],
        "string"
    );
    for parameter in [
        "task",
        "context_mode",
        "allowed_tools",
        "name",
        "resume_agent_id",
    ] {
        assert!(schema["properties"].get(parameter).is_some(), "{parameter}");
    }
    assert_eq!(schema["properties"]["context_mode"]["default"], json!("isolated"));

    let caller = caller(&root);
    let missing_role = execute(
        &caller,
        vec![call("missing-role", "spawn_subagent", json!({ "task": "delegate" }))],
    )
    .await;
    assert!(missing_role[0].is_error);
    assert!(missing_role[0].output.contains("invalid tool arguments"));

    let unknown_argument = execute(
        &caller,
        vec![call(
            "unknown-argument",
            "spawn_subagent",
            json!({ "role": "researcher", "task": "delegate", "unexpected": true }),
        )],
    )
    .await;
    assert!(unknown_argument[0].is_error);
    assert!(unknown_argument[0]
        .output
        .contains("invalid tool arguments"));

    let invalid_resume_id = execute(
        &caller,
        vec![call(
            "invalid-resume-id",
            "spawn_subagent",
            json!({
                "role": "researcher",
                "task": "delegate",
                "resume_agent_id": 7
            }),
        )],
    )
    .await;
    assert!(invalid_resume_id[0].is_error);
    assert!(invalid_resume_id[0].output.contains("invalid tool arguments"));
    let model_override = execute(
        &caller,
        vec![call(
            "model-override",
            "spawn_subagent",
            json!({ "role": "researcher", "task": "delegate", "model": "openai/gpt-4.1" }),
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
                "allowed_tools": ["read_file"],
                "resume_agent_id": "resume/agent:verbatim",
                "name": "research child"
            }),
        )],
    )
    .await;
    assert!(!result[0].is_error, "{}", result[0].output);
    assert!(result[0]
        .output
        .starts_with("child agent id: child-1\n"));
    let spec = spawner
        .last_spec
        .lock()
        .expect("last spec lock")
        .clone()
        .expect("spawner invoked");
    assert_eq!(spec.role.as_deref(), Some("researcher"));
    assert_eq!(
        spec.resume_agent_id.as_ref().map(|id| id.0.as_str()),
        Some("resume/agent:verbatim")
    );
    assert_eq!(spec.context_mode, ContextMode::ForkedSnapshot);
    assert_eq!(spec.allowed_tools, Some(vec!["read_file".to_string()]));
    assert_eq!(spec.name.as_deref(), Some("research child"));
    assert!(spec.provider_override.is_none());
    assert!(spec.model_override.is_none());
    assert!(spec.thinking_level.is_none());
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
    let resume_parameter = definition
        .parameters
        .iter()
        .find(|parameter| parameter.name == "resume_agent_id")
        .expect("resume_agent_id parameter");
    assert!(!resume_parameter.required);
    assert_eq!(resume_parameter.param_type, ParamType::String);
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
        json!(r"^\s*[^/\s]+/[^\s]+:[^\s:,\x00-\x1f\x7f-\x9f]+\s*$")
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
                "allowed_tools": ["read_file", "write_file"],
                "resume_agent_id": "custom/resume:id",
                "name": "custom child",
                "model": "openai/gpt-4.1:vendor-deliberate-v2",
                "system_prompt": "Follow the custom prompt.",
                "max_iterations": 3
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
    assert_eq!(spec.name.as_deref(), Some("custom child"));
    assert_eq!(spec.task, "delegate with a custom model");
    assert_eq!(
        spec.resume_agent_id.as_ref().map(|id| id.0.as_str()),
        Some("custom/resume:id")
    );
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
        Some(vec!["read_file".to_string(), "write_file".to_string()])
    );
    assert_eq!(spec.max_iterations, Some(3));
    let defaulted = execute(
        &caller,
        vec![call(
            "custom-subagent-default-context",
            "spawn_custom_subagent",
            json!({ "task": "delegate with the default context mode" }),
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

    let invalid_model = execute(
        &caller,
        vec![call(
            "invalid-model",
            "spawn_custom_subagent",
            json!({ "task": "invalid model", "model": "not-a-model" }),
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
            json!({ "task": "invalid iterations", "max_iterations": 0 }),
        )],
    )
    .await;
    assert!(invalid_max_iterations[0].is_error);
    assert!(invalid_max_iterations[0]
        .output
        .contains("greater than or equal to 1"));
    let invalid_resume_id = execute(
        &caller,
        vec![call(
            "invalid-custom-resume-id",
            "spawn_custom_subagent",
            json!({ "task": "invalid resume ID", "resume_agent_id": false }),
        )],
    )
    .await;
    assert!(invalid_resume_id[0].is_error);
    assert!(invalid_resume_id[0].output.contains("invalid tool arguments"));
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
            json!({ "task": "invalid model", "model": "openai/gpt-4.1" }),
        )],
    )
    .await;
    assert!(suffixless[0].is_error);
    assert!(suffixless[0]
        .output
        .contains("invalid tool arguments"));
    assert!(spawner.last_spec.lock().expect("last spec lock").is_none());

    let raw_model_id = "gpt-4.1:preview/legacy";
    let raw_resume_id = "resume/raw:child";
    for suffix in ["default", "auto", "none"] {
        let model = format!("openai/{raw_model_id}:{suffix}");
        let result = execute(
            &caller,
            vec![call(
                suffix,
                "spawn_custom_subagent",
                json!({
                    "task": "delegate with an explicit model",
                    "model": model,
                    "resume_agent_id": raw_resume_id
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
        assert_eq!(
            spec.resume_agent_id.as_ref().map(|id| id.0.as_str()),
            Some(raw_resume_id)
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
            json!({ "role": "task", "task": "delegate" }),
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
                "task": "delegate default dot root"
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
                json!({ "role": "general", "task": "inspect the workspace" }),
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
    let (_temp, root, spawner, _extension) =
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
            json!({ "role": "general", "task": "inspect the workspace" }),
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
    let (_temp, root, spawner, _extension) =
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
            json!({ "role": "general", "task": "inspect the workspace" }),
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
            json!({ "role": "general", "task": "large success" }),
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
            json!({ "role": "general", "task": "large failure" }),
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
                "resume_agent_id": "requested-target",
            }),
            TurnCompletionStatus::Failed,
            "failed",
        ),
        (
            "custom-call",
            "spawn_custom_subagent",
            json!({
                "task": "custom bridge failure",
                "resume_agent_id": "requested-target",
            }),
            TurnCompletionStatus::Cancelled,
            "cancelled",
        ),
    ];

    for (index, (call_id, name, arguments, status, status_label)) in cases.into_iter().enumerate() {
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
        assert_eq!(
            spawner
                .last_spec
                .lock()
                .expect("last spec lock")
                .as_ref()
                .expect("spawner invocation")
                .resume_agent_id,
            Some(AgentId::new("requested-target"))
        );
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
