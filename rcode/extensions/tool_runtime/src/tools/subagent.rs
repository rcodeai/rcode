//! `spawn_subagent`, `spawn_custom_subagent`, and `resume_subagent` bridges over the
//! `dyn SubagentSpawner` service, including child-status preservation and mapping to successful
//! or error tool results.
//!
//! Spec: TOOL-API-04, TOOL-ACC-04, TOOL-DEC-03, TOOL-EXC-04

use crate::executor::SubagentToolOutcome;
use crate::policy;
use crate::tools::{
    optional_string_argument, optional_string_array_argument, parameter,
    raw_schema_from_parameters, string_argument,
};
use async_trait::async_trait;
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{
    AgentId, ContextMode, ModelSpec, ParamType, ParameterSpec, SubagentResume, SubagentSpawner,
    SubagentSpec, Tool, ToolCallRequest, ToolDefinition, ToolPresentationHandle,
    ToolPresentationHints, ToolPresentationMode, TurnCompletionStatus, WorkspacePolicy,
};
use serde_json::{json, Map, Value};
use std::sync::{Arc, PoisonError, RwLock};

const SPAWN_SUBAGENT_TOOL_NAME: &str = "spawn_subagent";
const SPAWN_CUSTOM_SUBAGENT_TOOL_NAME: &str = "spawn_custom_subagent";
const RESUME_SUBAGENT_TOOL_NAME: &str = "resume_subagent";
const ROLE_ARGUMENT: &str = "role";
const AGENT_ID_ARGUMENT: &str = "agent_id";
const TASK_ARGUMENT: &str = "task";
const CONTEXT_MODE_ARGUMENT: &str = "context_mode";
const ALLOWED_TOOLS_ARGUMENT: &str = "allowed_tools";
const NAME_ARGUMENT: &str = "name";
const MODEL_ARGUMENT: &str = "model";
const SYSTEM_PROMPT_ARGUMENT: &str = "system_prompt";
const MAX_ITERATIONS_ARGUMENT: &str = "max_iterations";
const NONBLANK_PATTERN: &str = r"\S";
const MODEL_TARGET_PATTERN: &str =
    r"^\s*[^/\s]+/[^\s]+:[^\s:,\x00-\x1f\x7f-\x9f]+\s*$";
const MODEL_TARGET_EXAMPLES: [&str; 4] = [
    "openai/gpt-4.1:high",
    "openai/gpt-4.1:default",
    "openai/gpt-4.1:auto",
    "openai/gpt-4.1:vendor-deliberate-v2",
];
const DEFAULT_CONTEXT_MODE: &str = "isolated";
const CONTEXT_MODE_DESCRIPTION: &str =
    "isolated | forked_snapshot | shared_workspace (defaults to isolated)";

/// Current launch-kind switches sampled together at resume admission.
///
/// Spec: TOOL-API-04, PROTO-API-06
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct SubagentLimits {
    pub(crate) allow_builtin: bool,
    pub(crate) allow_custom: bool,
}

fn task_parameter() -> ParameterSpec {
    parameter(
        TASK_ARGUMENT,
        "Task prompt for the child subagent",
        ParamType::String,
        true,
        None,
    )
}

fn resume_task_parameter() -> ParameterSpec {
    parameter(
        TASK_ARGUMENT,
        "Optional nonblank new task prompt to continue the conversation; omit only to retry the child's interrupted request without adding input",
        ParamType::String,
        false,
        None,
    )
}

fn agent_id_parameter() -> ParameterSpec {
    parameter(
        AGENT_ID_ARGUMENT,
        "Required exact nonblank agent ID returned by spawn_subagent for the child to resume",
        ParamType::String,
        true,
        None,
    )
}

fn context_mode_parameter() -> ParameterSpec {
    parameter(
        CONTEXT_MODE_ARGUMENT,
        CONTEXT_MODE_DESCRIPTION,
        ParamType::String,
        false,
        Some(json!(DEFAULT_CONTEXT_MODE)),
    )
}

fn allowed_tools_parameter() -> ParameterSpec {
    parameter(
        ALLOWED_TOOLS_ARGUMENT,
        "Optional child tool-name allowlist: omit to inherit the effective parent and role permissions, pass [] to disable all tools, or specify a subset to restrict tools further",
        ParamType::Array,
        false,
        None,
    )
}

fn name_parameter() -> ParameterSpec {
    parameter(
        NAME_ARGUMENT,
        "Required nonblank display name for the child subagent",
        ParamType::String,
        true,
        None,
    )
}

/// Delegates a task to `dyn SubagentSpawner`, always passing the caller's scope.
///
/// Spec: TOOL-API-04, TOOL-DEC-03, TOOL-EXC-04
pub(crate) struct SpawnSubagentTool {
    spawner: Arc<dyn SubagentSpawner>,
}

impl SpawnSubagentTool {
    pub(crate) fn new(spawner: Arc<dyn SubagentSpawner>) -> Self {
        Self { spawner }
    }
}

impl SpawnSubagentTool {
    pub(crate) async fn execute_for_runtime(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<SubagentToolOutcome> {
        self.execute_for_runtime_with(scope, workspace_policy, arguments, None)
            .await
    }

    pub(crate) async fn execute_for_runtime_presented(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<SubagentToolOutcome> {
        self.execute_for_runtime_with(
            scope,
            workspace_policy,
            arguments,
            Some(presentation),
        )
        .await
    }

    async fn execute_for_runtime_with(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
        presentation: Option<ToolPresentationHandle>,
    ) -> CoreResult<SubagentToolOutcome> {
        let task = string_argument(&arguments, TASK_ARGUMENT)?;
        let role = string_argument(&arguments, ROLE_ARGUMENT)?.to_string();
        let context_mode = context_mode_argument(&arguments)?;
        let allowed_tools = optional_string_array_argument(&arguments, ALLOWED_TOOLS_ARGUMENT)?;
        let name = nonblank_string_argument(&arguments, NAME_ARGUMENT)?.to_string();

        let spec = SubagentSpec {
            name,
            task: task.to_string(),
            context_mode,
            role: Some(role),
            system_prompt_override: None,
            provider_override: None,
            model_override: None,
            thinking_level: None,
            allowed_tools,
            max_iterations: None,
            timeout_ms: None,
            extra: Map::new(),
        };
        run_subagent(
            scope,
            workspace_policy,
            self.spawner.as_ref(),
            SubagentLaunchKind::Builtin,
            spec,
            presentation,
        )
        .await
    }
}

#[async_trait]
impl Tool for SpawnSubagentTool {
    fn definition(&self) -> ToolDefinition {
        let roles = self.spawner.available_roles();
        let role_description = if roles.is_empty() {
            "Role to assign to the child subagent".to_string()
        } else {
            let mut description =
                String::from("Role to assign to the child subagent. Available roles: ");
            for (index, role) in roles.iter().enumerate() {
                if index > 0 {
                    description.push_str("; ");
                }
                description.push_str(&role.name);
                description.push_str(": ");
                description.push_str(&role.description);
            }
            description
        };
        let parameters = vec![
            parameter(
                ROLE_ARGUMENT,
                &role_description,
                ParamType::String,
                true,
                None,
            ),
            task_parameter(),
            context_mode_parameter(),
            allowed_tools_parameter(),
            name_parameter(),
        ];
        let mut raw_json_schema = raw_schema_from_parameters(&parameters);
        raw_json_schema["properties"][NAME_ARGUMENT]["pattern"] =
            Value::String(NONBLANK_PATTERN.to_string());
        if !roles.is_empty() {
            raw_json_schema["properties"][ROLE_ARGUMENT]["enum"] = Value::Array(
                roles
                    .iter()
                    .map(|role| Value::String(role.name.clone()))
                    .collect(),
            );
        }
        ToolDefinition {
            name: SPAWN_SUBAGENT_TOOL_NAME.to_string(),
            description: "Spawn a child subagent under the caller's scope and return its output"
                .to_string(),
            parameters,
            raw_json_schema: Some(raw_json_schema),
        }
    }

    fn presentation(&self, call: &ToolCallRequest) -> ToolPresentationHints {
        ToolPresentationHints {
            mode: ToolPresentationMode::Reference,
            title: launch_presentation_title(call),
            summary: None,
        }
    }

    async fn execute(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.execute_for_runtime(scope, workspace_policy, arguments)
            .await?
            .into_tool_result()
    }

    async fn execute_presented(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<String> {
        self.execute_for_runtime_presented(scope, workspace_policy, arguments, presentation)
            .await?
            .into_tool_result()
    }
}

/// Optional custom-model variant of `spawn_subagent`.
///
/// Spec: TOOL-API-04
pub(crate) struct SpawnCustomSubagentTool;

impl SpawnCustomSubagentTool {
    pub(crate) async fn execute_for_runtime(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<SubagentToolOutcome> {
        self.execute_for_runtime_with(scope, workspace_policy, arguments, None)
            .await
    }

    pub(crate) async fn execute_for_runtime_presented(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<SubagentToolOutcome> {
        self.execute_for_runtime_with(
            scope,
            workspace_policy,
            arguments,
            Some(presentation),
        )
        .await
    }

    async fn execute_for_runtime_with(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
        presentation: Option<ToolPresentationHandle>,
    ) -> CoreResult<SubagentToolOutcome> {
        let task = string_argument(&arguments, TASK_ARGUMENT)?;
        let context_mode = context_mode_argument(&arguments)?;
        let allowed_tools = optional_string_array_argument(&arguments, ALLOWED_TOOLS_ARGUMENT)?;
        let name = nonblank_string_argument(&arguments, NAME_ARGUMENT)?.to_string();
        let system_prompt_override =
            optional_string_argument(&arguments, SYSTEM_PROMPT_ARGUMENT)?.map(str::to_owned);
        let model = optional_string_argument(&arguments, MODEL_ARGUMENT)?
            .map(ModelSpec::parse)
            .transpose()
            .map_err(|error| policy::tool_error(error.to_string()))?;
        let (provider_override, model_override, thinking_level) = match model {
            // Some provider/model plus no level is an explicit :default/:auto override. Keep
            // that distinct from an omitted model so Agent can clear inherited thinking.
            Some(model) => (Some(model.provider), Some(model.model), model.thinking_level),
            None => (None, None, None),
        };
        let max_iterations = max_iterations_argument(&arguments)?;
        let spawner = scope
            .require_service::<dyn SubagentSpawner>()
            .map_err(|error| {
                policy::tool_error(format!("subagent spawner is unavailable: {error}"))
            })?;

        let spec = SubagentSpec {
            name,
            task: task.to_string(),
            context_mode,
            role: None,
            system_prompt_override,
            provider_override,
            model_override,
            thinking_level,
            allowed_tools,
            max_iterations,
            timeout_ms: None,
            extra: Map::new(),
        };
        run_subagent(
            scope,
            workspace_policy,
            spawner.as_ref(),
            SubagentLaunchKind::Custom,
            spec,
            presentation,
        )
        .await
    }
}

#[async_trait]
impl Tool for SpawnCustomSubagentTool {
    fn definition(&self) -> ToolDefinition {
        let parameters = vec![
            task_parameter(),
            context_mode_parameter(),
            allowed_tools_parameter(),
            name_parameter(),
            parameter(
                MODEL_ARGUMENT,
                "Optional model override in provider/model:thinking_level format (suffix required), e.g. openai/gpt-4.1:high, openai/gpt-4.1:default, openai/gpt-4.1:auto, or a provider-native level such as openai/gpt-4.1:vendor-deliberate-v2",
                ParamType::String,
                false,
                None,
            ),
            parameter(
                SYSTEM_PROMPT_ARGUMENT,
                "Optional system prompt override for the child",
                ParamType::String,
                false,
                None,
            ),
            parameter(
                MAX_ITERATIONS_ARGUMENT,
                "Optional maximum number of child iterations (at least 1)",
                ParamType::Integer,
                false,
                None,
            ),
        ];
        let mut raw_json_schema = raw_schema_from_parameters(&parameters);
        raw_json_schema["properties"][NAME_ARGUMENT]["pattern"] =
            Value::String(NONBLANK_PATTERN.to_string());
        raw_json_schema["properties"][MODEL_ARGUMENT]["pattern"] =
            Value::String(MODEL_TARGET_PATTERN.to_string());
        raw_json_schema["properties"][MODEL_ARGUMENT]["examples"] =
            json!(MODEL_TARGET_EXAMPLES);
        ToolDefinition {
            name: SPAWN_CUSTOM_SUBAGENT_TOOL_NAME.to_string(),
            description: "Spawn a child subagent with optional custom model and prompt overrides"
                .to_string(),
            raw_json_schema: Some(raw_json_schema),
            parameters,
        }
    }

    fn presentation(&self, call: &ToolCallRequest) -> ToolPresentationHints {
        ToolPresentationHints {
            mode: ToolPresentationMode::Reference,
            title: launch_presentation_title(call),
            summary: None,
        }
    }

    async fn execute(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.execute_for_runtime(scope, workspace_policy, arguments)
            .await?
            .into_tool_result()
    }

    async fn execute_presented(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<String> {
        self.execute_for_runtime_presented(scope, workspace_policy, arguments, presentation)
            .await?
            .into_tool_result()
    }
}

/// Explicit continuation of an existing directly owned child conversation.
///
/// Accepts only `agent_id` and optional `task`; the spawner owns ownership, launch-kind,
/// current authorization, and retry eligibility.
///
/// Spec: TOOL-API-04, TOOL-ACC-04, PROTO-API-06
pub(crate) struct ResumeSubagentTool {
    spawner: Arc<dyn SubagentSpawner>,
    limits: Arc<RwLock<SubagentLimits>>,
}

impl ResumeSubagentTool {
    pub(crate) fn new(
        spawner: Arc<dyn SubagentSpawner>,
        limits: Arc<RwLock<SubagentLimits>>,
    ) -> Self {
        Self { spawner, limits }
    }

    pub(crate) async fn execute_for_runtime(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<SubagentToolOutcome> {
        self.execute_for_runtime_with(scope, workspace_policy, arguments, None)
            .await
    }

    pub(crate) async fn execute_for_runtime_presented(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<SubagentToolOutcome> {
        let limits = *self
            .limits
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        self.execute_for_runtime_with_limits(
            scope,
            workspace_policy,
            arguments,
            Some(presentation),
            limits,
        )
        .await
    }

    /// Executes a presented resume with the launch-kind switches pinned at invocation admission.
    ///
    /// A later reload cannot change authorization for work already admitted.
    ///
    /// Spec: TOOL-API-04, PROTO-API-06
    pub(crate) async fn execute_for_runtime_presented_with_limits(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
        presentation: ToolPresentationHandle,
        limits: SubagentLimits,
    ) -> CoreResult<SubagentToolOutcome> {
        self.execute_for_runtime_with_limits(
            scope,
            workspace_policy,
            arguments,
            Some(presentation),
            limits,
        )
        .await
    }

    async fn execute_for_runtime_with(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
        presentation: Option<ToolPresentationHandle>,
    ) -> CoreResult<SubagentToolOutcome> {
        let limits = *self
            .limits
            .read()
            .unwrap_or_else(PoisonError::into_inner);
        self.execute_for_runtime_with_limits(
            scope,
            workspace_policy,
            arguments,
            presentation,
            limits,
        )
        .await
    }

    async fn execute_for_runtime_with_limits(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
        presentation: Option<ToolPresentationHandle>,
        limits: SubagentLimits,
    ) -> CoreResult<SubagentToolOutcome> {
        let agent_id = nonblank_string_argument(&arguments, AGENT_ID_ARGUMENT)?;
        let task = match arguments.get(TASK_ARGUMENT) {
            Some(Value::String(value)) if !value.trim().is_empty() => Some(value.clone()),
            Some(Value::String(_)) => {
                return Err(policy::tool_error(format!(
                    "parameter '{TASK_ARGUMENT}' must not be blank"
                )));
            }
            Some(Value::Null) | None => None,
            Some(_) => {
                return Err(policy::tool_error(format!(
                    "parameter '{TASK_ARGUMENT}' must be a string"
                )));
            }
        };
        let resume = SubagentResume {
            agent_id: AgentId::new(agent_id.to_string()),
            task,
            allow_builtin: limits.allow_builtin,
            allow_custom: limits.allow_custom,
        };
        run_resumed_subagent(
            scope,
            workspace_policy,
            self.spawner.as_ref(),
            resume,
            presentation,
        )
        .await
    }
}

#[async_trait]
impl Tool for ResumeSubagentTool {
    fn definition(&self) -> ToolDefinition {
        let parameters = vec![agent_id_parameter(), resume_task_parameter()];
        let mut raw_json_schema = raw_schema_from_parameters(&parameters);
        raw_json_schema["properties"][AGENT_ID_ARGUMENT]["pattern"] =
            Value::String(NONBLANK_PATTERN.to_string());
        raw_json_schema["properties"][TASK_ARGUMENT]["pattern"] =
            Value::String(NONBLANK_PATTERN.to_string());
        ToolDefinition {
            name: RESUME_SUBAGENT_TOOL_NAME.to_string(),
            description: "Resume an existing child subagent and return its output. Provide the exact full child ID (agent_id) copied from spawn_subagent output; supply a new nonempty task to continue the conversation, or omit task only to retry that child's interrupted request without adding input; completed requests require a new task.".to_string(),
            parameters,
            raw_json_schema: Some(raw_json_schema),
        }
    }

    fn presentation(&self, _call: &ToolCallRequest) -> ToolPresentationHints {
        ToolPresentationHints {
            mode: ToolPresentationMode::Reference,
            title: None,
            summary: None,
        }
    }

    async fn execute(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        self.execute_for_runtime(scope, workspace_policy, arguments)
            .await?
            .into_tool_result()
    }

    async fn execute_presented(
        &self,
        scope: &Scope,
        workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<String> {
        self.execute_for_runtime_presented(scope, workspace_policy, arguments, presentation)
            .await?
            .into_tool_result()
    }
}

/// Chooses the initial reference title for one new child-launch invocation.
///
/// Spec: TOOL-API-03, TOOL-API-04, PROTO-API-13, AGT-API-05
fn launch_presentation_title(call: &ToolCallRequest) -> Option<String> {
    call.arguments
        .get(NAME_ARGUMENT)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_string)
}

fn nonblank_string_argument<'a>(
    arguments: &'a Map<String, Value>,
    name: &str,
) -> CoreResult<&'a str> {
    let value = string_argument(arguments, name)?;
    if value.trim().is_empty() {
        return Err(policy::tool_error(format!(
            "parameter '{name}' must not be blank"
        )));
    }
    Ok(value)
}

fn context_mode_argument(arguments: &Map<String, Value>) -> CoreResult<ContextMode> {
    match string_argument(arguments, CONTEXT_MODE_ARGUMENT)? {
        "isolated" => Ok(ContextMode::Isolated),
        "forked_snapshot" => Ok(ContextMode::ForkedSnapshot),
        "shared_workspace" => Ok(ContextMode::SharedWorkspace),
        other => Err(policy::tool_error(format!(
            "unknown subagent context_mode '{other}'"
        ))),
    }
}

fn max_iterations_argument(arguments: &Map<String, Value>) -> CoreResult<Option<u32>> {
    let Some(value) = arguments.get(MAX_ITERATIONS_ARGUMENT) else {
        return Ok(None);
    };
    let max_iterations = value
        .as_u64()
        .and_then(|value| u32::try_from(value).ok())
        .filter(|value| *value >= 1)
        .ok_or_else(|| {
            policy::tool_error(format!(
                "parameter '{MAX_ITERATIONS_ARGUMENT}' must be an integer greater than or equal to 1"
            ))
        })?;
    Ok(Some(max_iterations))
}

enum SubagentLaunchKind {
    Builtin,
    Custom,
}

async fn run_subagent(
    scope: &Scope,
    workspace_policy: &WorkspacePolicy,
    spawner: &dyn SubagentSpawner,
    kind: SubagentLaunchKind,
    spec: SubagentSpec,
    presentation: Option<ToolPresentationHandle>,
) -> CoreResult<SubagentToolOutcome> {
    // Every built-in operation enforces the effective policy's canonical ancestry chain.
    policy::resolve_boundaries(workspace_policy).await?;
    let result = match (kind, presentation.clone()) {
        (SubagentLaunchKind::Builtin, Some(presentation)) => {
            spawner
                .run_builtin_subagent_presented(
                    scope,
                    Some(workspace_policy),
                    spec,
                    presentation,
                )
                .await?
        }
        (SubagentLaunchKind::Builtin, None) => {
            spawner
                .run_builtin_subagent(scope, Some(workspace_policy), spec)
                .await?
        }
        (SubagentLaunchKind::Custom, Some(presentation)) => {
            spawner
                .run_custom_subagent_presented(
                    scope,
                    Some(workspace_policy),
                    spec,
                    presentation,
                )
                .await?
        }
        (SubagentLaunchKind::Custom, None) => {
            spawner
                .run_custom_subagent(scope, Some(workspace_policy), spec)
                .await?
        }
    };
    finish_subagent(spawner, result, presentation)
}

async fn run_resumed_subagent(
    scope: &Scope,
    workspace_policy: &WorkspacePolicy,
    spawner: &dyn SubagentSpawner,
    resume: SubagentResume,
    presentation: Option<ToolPresentationHandle>,
) -> CoreResult<SubagentToolOutcome> {
    // Every built-in operation enforces the effective policy's canonical ancestry chain.
    policy::resolve_boundaries(workspace_policy).await?;
    let result = match presentation.clone() {
        Some(presentation) => {
            spawner
                .resume_subagent_presented(scope, Some(workspace_policy), resume, presentation)
                .await?
        }
        None => {
            spawner
                .resume_subagent(scope, Some(workspace_policy), resume)
                .await?
        }
    };
    finish_subagent(spawner, result, presentation)
}

fn finish_subagent(
    spawner: &dyn SubagentSpawner,
    result: rcode_protocol::SubagentResult,
    presentation: Option<ToolPresentationHandle>,
) -> CoreResult<SubagentToolOutcome> {
    if let Some(presentation) = presentation {
        presentation.add_child(result.child_agent_id.clone());
    }
    // TOOL-API-04 / TOOL-ACC-04: preserve the child status alongside its output. Completed
    // and ShortCircuited are successful tool calls; the remaining terminal states are tool
    // errors so the caller and normal error hooks can observe the failure.
    let body = format!(
        "child agent id: {}\nsubagent status: {}\n{}",
        result.child_agent_id.0,
        status_label(result.status),
        result.output
    );
    match result.status {
        TurnCompletionStatus::Completed | TurnCompletionStatus::ShortCircuited => {
            Ok(SubagentToolOutcome::Output(body))
        }
        TurnCompletionStatus::Cancelled
        | TurnCompletionStatus::Failed
        | TurnCompletionStatus::MaxIterationsReached => {
            let diagnostic = policy::tool_error(body.clone());
            Ok(SubagentToolOutcome::ChildFailure {
                body,
                diagnostic,
                feedback: spawner.failure_feedback(),
            })
        }
    }
}

/// Stable, provider-neutral label for the child completion status.
///
/// Spec: TOOL-API-04, TOOL-ACC-04
fn status_label(status: TurnCompletionStatus) -> &'static str {
    match status {
        TurnCompletionStatus::Completed => "completed",
        TurnCompletionStatus::ShortCircuited => "short_circuited",
        TurnCompletionStatus::Cancelled => "cancelled",
        TurnCompletionStatus::Failed => "failed",
        TurnCompletionStatus::MaxIterationsReached => "max_iterations_reached",
    }
}
