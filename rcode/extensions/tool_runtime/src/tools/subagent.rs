//! `spawn_subagent` bridge over the `dyn SubagentSpawner` service, including child-status
//! preservation and mapping to successful or error tool results.
//!
//! Spec: TOOL-API-04, TOOL-ACC-04, TOOL-DEC-03, TOOL-EXC-04

use crate::policy;
use crate::executor::SubagentToolOutcome;
use crate::tools::{optional_string_argument, optional_string_array_argument, string_argument};
use async_trait::async_trait;
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{
    AgentId, ContextMode, ModelSpec, ParamType, ParameterSpec, SubagentSpawner, SubagentSpec, Tool,
    ToolDefinition, TurnCompletionStatus, WorkspacePolicy,
};
use serde_json::{json, Map, Value};
use std::sync::Arc;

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
        let task = string_argument(&arguments, "task")?;
        let role = string_argument(&arguments, "role")?.to_string();
        let context_mode = context_mode_argument(&arguments)?;
        let allowed_tools = optional_string_array_argument(&arguments, "allowed_tools")?;
        let name = optional_string_argument(&arguments, "name")?.map(str::to_owned);
        let resume_agent_id = optional_string_argument(&arguments, "resume_agent_id")?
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
        let mut role_schema = json!({
            "type": "string",
            "description": role_description,
        });
        if !roles.is_empty() {
            role_schema["enum"] = Value::Array(
                roles
                    .iter()
                    .map(|role| Value::String(role.name.clone()))
                    .collect(),
            );
        }
        let raw_json_schema = json!({
            "type": "object",
            "properties": {
                "role": role_schema,
                "task": {
                    "type": "string",
                    "description": "Task prompt for the child subagent",
                },
                "context_mode": {
                    "type": "string",
                    "description": "isolated | forked_snapshot | shared_workspace (defaults to isolated)",
                    "default": "isolated",
                },
                "allowed_tools": {
                    "type": "array",
                    "items": { "type": "string" },
                    "description": "Optional narrowed tool-name allowlist for the child",
                },
                "name": {
                    "type": "string",
                    "description": "Optional display name for the child subagent",
                },
                "resume_agent_id": {
                    "type": "string",
                    "description": "Optional existing child agent ID to resume",
                },
            },
            "required": ["role", "task"],
            "additionalProperties": false,
        });
        ToolDefinition {
            name: "spawn_subagent".to_string(),
            description: "Spawn a child subagent under the caller's scope and return its output"
                .to_string(),
            parameters: vec![
                ParameterSpec {
                    name: "role".to_string(),
                    description: role_description,
                    param_type: ParamType::String,
                    required: true,
                    default: None,
                },
                ParameterSpec {
                    name: "task".to_string(),
                    description: "Task prompt for the child subagent".to_string(),
                    param_type: ParamType::String,
                    required: true,
                    default: None,
                },
                ParameterSpec {
                    name: "context_mode".to_string(),
                    description:
                        "isolated | forked_snapshot | shared_workspace (defaults to isolated)"
                            .to_string(),
                    param_type: ParamType::String,
                    required: false,
                    default: Some(Value::String("isolated".to_string())),
                },
                ParameterSpec {
                    name: "allowed_tools".to_string(),
                    description: "Optional narrowed tool-name allowlist for the child".to_string(),
                    param_type: ParamType::Array,
                    required: false,
                    default: None,
                },
                ParameterSpec {
                    name: "name".to_string(),
                    description: "Optional display name for the child subagent".to_string(),
                    param_type: ParamType::String,
                    required: false,
                    default: None,
                },
                ParameterSpec {
                    name: "resume_agent_id".to_string(),
                    description: "Optional existing child agent ID to resume".to_string(),
                    param_type: ParamType::String,
                    required: false,
                    default: None,
                },
            ],
            raw_json_schema: Some(raw_json_schema),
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
        let task = string_argument(&arguments, "task")?;
        let context_mode = context_mode_argument(&arguments)?;
        let resume_agent_id = optional_string_argument(&arguments, "resume_agent_id")?
            .map(|id| AgentId::new(id.to_owned()));
        let allowed_tools = optional_string_array_argument(&arguments, "allowed_tools")?;
        let name = optional_string_argument(&arguments, "name")?.map(str::to_owned);
        let system_prompt_override =
            optional_string_argument(&arguments, "system_prompt")?.map(str::to_owned);
        let model = optional_string_argument(&arguments, "model")?
            .map(ModelSpec::parse)
            .transpose()
            .map_err(|error| policy::tool_error(error.to_string()))?;
        let (provider_override, model_override, thinking_level) = match model {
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
        )
        .await
    }
}

#[async_trait]
impl Tool for SpawnCustomSubagentTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "spawn_custom_subagent".to_string(),
            description: "Spawn a child subagent with optional custom model and prompt overrides"
                .to_string(),
            parameters: vec![
                ParameterSpec {
                    name: "task".to_string(),
                    description: "Task prompt for the child subagent".to_string(),
                    param_type: ParamType::String,
                    required: true,
                    default: None,
                },
                ParameterSpec {
                    name: "resume_agent_id".to_string(),
                    description: "Optional existing child agent ID to resume".to_string(),
                    param_type: ParamType::String,
                    required: false,
                    default: None,
                },
                ParameterSpec {
                    name: "context_mode".to_string(),
                    description:
                        "isolated | forked_snapshot | shared_workspace (defaults to isolated)"
                            .to_string(),
                    param_type: ParamType::String,
                    required: false,
                    default: Some(Value::String("isolated".to_string())),
                },
                ParameterSpec {
                    name: "allowed_tools".to_string(),
                    description: "Optional narrowed tool-name allowlist for the child".to_string(),
                    param_type: ParamType::Array,
                    required: false,
                    default: None,
                },
                ParameterSpec {
                    name: "name".to_string(),
                    description: "Optional display name for the child subagent".to_string(),
                    param_type: ParamType::String,
                    required: false,
                    default: None,
                },
                ParameterSpec {
                    name: "model".to_string(),
                    description:
                        "Optional model override in <provider>/<model>[:<thinking_level>] format"
                            .to_string(),
                    param_type: ParamType::String,
                    required: false,
                    default: None,
                },
                ParameterSpec {
                    name: "system_prompt".to_string(),
                    description: "Optional system prompt override for the child".to_string(),
                    param_type: ParamType::String,
                    required: false,
                    default: None,
                },
                ParameterSpec {
                    name: "max_iterations".to_string(),
                    description: "Optional maximum number of child iterations (at least 1)"
                        .to_string(),
                    param_type: ParamType::Integer,
                    required: false,
                    default: None,
                },
            ],
            raw_json_schema: None,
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
}

fn context_mode_argument(arguments: &Map<String, Value>) -> CoreResult<ContextMode> {
    match optional_string_argument(arguments, "context_mode")? {
        None | Some("isolated") => Ok(ContextMode::Isolated),
        Some("forked_snapshot") => Ok(ContextMode::ForkedSnapshot),
        Some("shared_workspace") => Ok(ContextMode::SharedWorkspace),
        Some(other) => Err(policy::tool_error(format!(
            "unknown subagent context_mode '{other}'"
        ))),
    }
}

fn max_iterations_argument(arguments: &Map<String, Value>) -> CoreResult<Option<u32>> {
    let Some(value) = arguments.get("max_iterations") else {
        return Ok(None);
    };
    let max_iterations = value
        .as_u64()
        .and_then(|value| u32::try_from(value).ok())
        .filter(|value| *value >= 1)
        .ok_or_else(|| {
            policy::tool_error(
                "parameter 'max_iterations' must be an integer greater than or equal to 1",
            )
        })?;
    Ok(Some(max_iterations))
}

async fn run_subagent(
    scope: &Scope,
    workspace_policy: &WorkspacePolicy,
    spawner: &dyn SubagentSpawner,
    spec: SubagentSpec,
) -> CoreResult<SubagentToolOutcome> {
    // Every built-in operation enforces the effective policy's canonical ancestry chain.
    policy::resolve_boundaries(workspace_policy).await?;
    let result = spawner
        .run_subagent(scope, Some(workspace_policy), spec)
        .await?;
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
            Ok(SubagentToolOutcome::ChildFailure { body, diagnostic })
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
