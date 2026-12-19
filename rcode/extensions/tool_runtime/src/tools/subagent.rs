//! `spawn_subagent` bridge over the `dyn SubagentSpawner` service, including child-status
//! preservation and mapping to successful or error tool results.
//!
//! Spec: TOOL-API-04, TOOL-ACC-04, TOOL-DEC-03, TOOL-EXC-04

use crate::policy;
use crate::executor::SubagentToolOutcome;
use crate::tools::{
    optional_string_argument, optional_string_array_argument, parameter,
    raw_schema_from_parameters, string_argument,
};
use async_trait::async_trait;
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{
    AgentId, ContextMode, ModelSpec, ParamType, ParameterSpec, SubagentSpawner, SubagentSpec,
    Tool, ToolCallRequest, ToolDefinition, ToolPresentationHandle, ToolPresentationHints,
    ToolPresentationMode, TurnCompletionStatus, WorkspacePolicy,
};
use serde_json::{json, Map, Value};
use std::sync::Arc;

const SPAWN_SUBAGENT_TOOL_NAME: &str = "spawn_subagent";
const SPAWN_CUSTOM_SUBAGENT_TOOL_NAME: &str = "spawn_custom_subagent";
const ROLE_ARGUMENT: &str = "role";
const TASK_ARGUMENT: &str = "task";
const CONTEXT_MODE_ARGUMENT: &str = "context_mode";
const ALLOWED_TOOLS_ARGUMENT: &str = "allowed_tools";
const NAME_ARGUMENT: &str = "name";
const RESUME_AGENT_ID_ARGUMENT: &str = "resume_agent_id";
const MODEL_ARGUMENT: &str = "model";
const SYSTEM_PROMPT_ARGUMENT: &str = "system_prompt";
const MAX_ITERATIONS_ARGUMENT: &str = "max_iterations";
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

fn task_parameter() -> ParameterSpec {
    parameter(
        TASK_ARGUMENT,
        "Task prompt for the child subagent",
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
        "Optional narrowed tool-name allowlist for the child",
        ParamType::Array,
        false,
        None,
    )
}

fn name_parameter() -> ParameterSpec {
    parameter(
        NAME_ARGUMENT,
        "Optional display name for the child subagent",
        ParamType::String,
        false,
        None,
    )
}

fn resume_agent_id_parameter() -> ParameterSpec {
    parameter(
        RESUME_AGENT_ID_ARGUMENT,
        "Optional existing child agent ID to resume",
        ParamType::String,
        false,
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
        let name = optional_string_argument(&arguments, NAME_ARGUMENT)?.map(str::to_owned);
        let resume_agent_id = optional_string_argument(&arguments, RESUME_AGENT_ID_ARGUMENT)?
            .map(|id| AgentId::new(id.to_owned()));

        run_subagent(
            scope,
            workspace_policy,
            self.spawner.as_ref(),
            SubagentSpec {
                name,
                task: task.to_string(),
                context_mode,
                role: Some(role),
                resume_agent_id,
                system_prompt_override: None,
                provider_override: None,
                model_override: None,
                thinking_level: None,
                allowed_tools,
                max_iterations: None,
                timeout_ms: None,
                extra: Map::new(),
            },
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
            resume_agent_id_parameter(),
        ];
        let mut raw_json_schema = raw_schema_from_parameters(&parameters);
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

    fn presentation(&self, _call: &ToolCallRequest) -> ToolPresentationHints {
        ToolPresentationHints {
            mode: ToolPresentationMode::Reference,
            title: Some("Spawn subagent".to_string()),
            summary: Some("Child subagent execution".to_string()),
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
        let resume_agent_id = optional_string_argument(&arguments, RESUME_AGENT_ID_ARGUMENT)?
            .map(|id| AgentId::new(id.to_owned()));
        let allowed_tools = optional_string_array_argument(&arguments, ALLOWED_TOOLS_ARGUMENT)?;
        let name = optional_string_argument(&arguments, NAME_ARGUMENT)?.map(str::to_owned);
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

        run_subagent(
            scope,
            workspace_policy,
            spawner.as_ref(),
            SubagentSpec {
                name,
                task: task.to_string(),
                context_mode,
                role: None,
                resume_agent_id,
                system_prompt_override,
                provider_override,
                model_override,
                thinking_level,
                allowed_tools,
                max_iterations,
                timeout_ms: None,
                extra: Map::new(),
            },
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
            resume_agent_id_parameter(),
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

    fn presentation(&self, _call: &ToolCallRequest) -> ToolPresentationHints {
        ToolPresentationHints {
            mode: ToolPresentationMode::Reference,
            title: Some("Spawn custom subagent".to_string()),
            summary: Some("Child subagent execution".to_string()),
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

async fn run_subagent(
    scope: &Scope,
    workspace_policy: &WorkspacePolicy,
    spawner: &dyn SubagentSpawner,
    spec: SubagentSpec,
    presentation: Option<ToolPresentationHandle>,
) -> CoreResult<SubagentToolOutcome> {
    // Every built-in operation enforces the effective policy's canonical ancestry chain.
    policy::resolve_boundaries(workspace_policy).await?;
    let result = match presentation.clone() {
        Some(presentation) => {
            spawner
                .run_subagent_presented(scope, Some(workspace_policy), spec, presentation)
                .await?
        }
        None => {
            spawner
                .run_subagent(scope, Some(workspace_policy), spec)
                .await?
        }
    };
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
