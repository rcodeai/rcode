//! `spawn_subagent` bridge over the `dyn SubagentSpawner` service, including child-status
//! preservation and mapping to successful or error tool results.
//!
//! Spec: TOOL-API-04, TOOL-ACC-04, TOOL-DEC-03, TOOL-EXC-04

use crate::policy;
use crate::tools::{optional_string_argument, optional_string_array_argument, string_argument};
use async_trait::async_trait;
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{
    ContextMode, ParamType, ParameterSpec, SubagentSpawner, SubagentSpec, Tool, ToolDefinition,
    TurnCompletionStatus, WorkspacePolicy,
};
use serde_json::{Map, Value};

/// Delegates a task to `dyn SubagentSpawner`, always passing the caller's scope.
///
/// Spec: TOOL-API-04, TOOL-DEC-03, TOOL-EXC-04
pub(crate) struct SpawnSubagentTool;

#[async_trait]
impl Tool for SpawnSubagentTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "spawn_subagent".to_string(),
            description: "Spawn a child subagent under the caller's scope and return its output"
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
        let task = string_argument(&arguments, "task")?;
        let context_mode = match optional_string_argument(&arguments, "context_mode")? {
            None | Some("isolated") => ContextMode::Isolated,
            Some("forked_snapshot") => ContextMode::ForkedSnapshot,
            Some("shared_workspace") => ContextMode::SharedWorkspace,
            Some(other) => {
                return Err(policy::tool_error(format!(
                    "unknown subagent context_mode '{other}'"
                )));
            }
        };
        let allowed_tools = optional_string_array_argument(&arguments, "allowed_tools")?;
        let name = optional_string_argument(&arguments, "name")?.map(str::to_owned);

        // Every built-in operation enforces the effective policy's canonical ancestry chain.
        policy::resolve_boundaries(workspace_policy).await?;

        let spawner = scope
            .require_service::<dyn SubagentSpawner>()
            .map_err(|error| {
                policy::tool_error(format!("subagent spawner is unavailable: {error}"))
            })?;
        let result = spawner
            .run_subagent(
                scope,
                Some(workspace_policy),
                SubagentSpec {
                    name,
                    task: task.to_string(),
                    context_mode,
                    system_prompt_override: None,
                    provider_override: None,
                    model_override: None,
                    allowed_tools,
                    max_iterations: None,
                    timeout_ms: None,
                    extra: Map::new(),
                },
            )
            .await?;
        // TOOL-API-04 / TOOL-ACC-04: preserve the child status alongside its output. Completed
        // and ShortCircuited are successful tool calls; the remaining terminal states are tool
        // errors so the caller and normal error hooks can observe the failure.
        let output = format!(
            "subagent status: {}\n{}",
            status_label(result.status),
            result.output
        );
        match result.status {
            TurnCompletionStatus::Completed | TurnCompletionStatus::ShortCircuited => Ok(output),
            TurnCompletionStatus::Cancelled
            | TurnCompletionStatus::Failed
            | TurnCompletionStatus::MaxIterationsReached => Err(policy::tool_error(output)),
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
