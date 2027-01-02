//! `bgtask_list`, `bgtask_get`, `bgtask_stop`, and `bgtask_wait` management tools over the
//! scoped `dyn BgTaskOwner` service.
//!
//! Spec: TOOL-API-01, TOOL-API-04, PROTO-API-04, PROTO-API-06

use crate::policy;
use crate::tools::{
    fenced_literal_markdown, optional_string_argument, optional_string_array_argument, parameter,
    raw_schema_from_parameters, string_argument,
};
use async_trait::async_trait;
use rcode_core::{CoreResult, Scope};
use rcode_protocol::{
    keys, AgentContextState, AgentId, BgTaskId, BgTaskOwner, BgTaskPolicy, BgTaskSnapshot,
    BgTaskStatus, BgTaskStopOutcome, BgTaskSummary, BgTaskWaitMode, BgTaskWaitOutcome,
    BgTaskWaitReceipt, BgTaskWaitRequest, ContextManager, ImageAttachment, ImageInput, ParamType,
    Tool, ToolCallRequest, ToolCallResult, ToolDefinition, ToolImageOutput, ToolPresentationHandle,
    ToolResultDisplay, ToolResultSegment, WorkspacePolicy, register_bgtask_wait_receipt,
    take_bgtask_wait_receipt,
};
use serde_json::{Map, Value};
use std::sync::Arc;

pub(crate) const BGTASK_LIST_TOOL_NAME: &str = "bgtask_list";
pub(crate) const BGTASK_GET_TOOL_NAME: &str = "bgtask_get";
pub(crate) const BGTASK_STOP_TOOL_NAME: &str = "bgtask_stop";
pub(crate) const BGTASK_WAIT_TOOL_NAME: &str = "bgtask_wait";
const BGTASK_LIST_DISPLAY_ID: &str = "rcode.bgtask_list";
const BGTASK_GET_DISPLAY_ID: &str = "rcode.bgtask_get";

const ID_ARGUMENT: &str = "id";
const AGENT_ID_ARGUMENT: &str = "agent_id";
const IDS_ARGUMENT: &str = "ids";
const GROUPS_ARGUMENT: &str = "groups";
const MODE_ARGUMENT: &str = "mode";
const TIMEOUT_MS_ARGUMENT: &str = "timeout_ms";
const NONBLANK_PATTERN: &str = r"\S";
const MODE_ANY: &str = "any";
const MODE_ALL: &str = "all";

/// Resolves the session task service exposed on the caller-visible scope.
fn task_owner(scope: &Scope) -> CoreResult<Arc<dyn BgTaskOwner>> {
    scope.service::<dyn BgTaskOwner>().ok_or_else(|| {
        policy::tool_error(
            "background task service is unavailable in this scope; background task management requires a session task service",
        )
    })
}

fn id_parameter(description: &str) -> rcode_protocol::ParameterSpec {
    parameter(ID_ARGUMENT, description, ParamType::String, true, None)
}

fn agent_id_parameter(description: &str) -> rcode_protocol::ParameterSpec {
    parameter(AGENT_ID_ARGUMENT, description, ParamType::String, false, None)
}

fn optional_agent_id(arguments: &Map<String, Value>) -> CoreResult<Option<AgentId>> {
    match optional_string_argument(arguments, AGENT_ID_ARGUMENT)? {
        None => Ok(None),
        Some(raw) if raw.trim().is_empty() => Err(policy::tool_error(format!(
            "parameter '{AGENT_ID_ARGUMENT}' must be a nonblank agent ID"
        ))),
        Some(raw) => Ok(Some(AgentId::new(raw.to_string()))),
    }
}

fn rejects_stop_agent_selector(arguments: &Map<String, Value>) -> CoreResult<()> {
    if arguments.contains_key(AGENT_ID_ARGUMENT) {
        return Err(policy::tool_error(format!(
            "parameter '{AGENT_ID_ARGUMENT}' is not supported by bgtask_stop; only caller-owned tasks can be stopped"
        )));
    }
    Ok(())
}

fn targets_own_agent(scope: &Scope, agent_id: Option<&AgentId>) -> bool {
    match agent_id {
        None => true,
        Some(target) => scope
            .get_inherited::<AgentContextState>(&keys::AGENT_CONTEXT)
            .ok()
            .flatten()
            .is_some_and(|context| &context.agent_id == target),
    }
}

fn nonblank_task_id(arguments: &Map<String, Value>, name: &str) -> CoreResult<BgTaskId> {
    let raw = string_argument(arguments, name)?;
    let task_id = BgTaskId::new(raw.to_string());
    task_id
        .validate()
        .map_err(|error| policy::tool_error(error.to_string()))?;
    Ok(task_id)
}

fn status_label(status: BgTaskStatus) -> &'static str {
    match status {
        BgTaskStatus::Running => "running",
        BgTaskStatus::Succeeded => "succeeded",
        BgTaskStatus::Failed => "failed",
        BgTaskStatus::Cancelled => "cancelled",
        BgTaskStatus::OutcomeUnknown => "outcome unknown",
    }
}

fn policy_label(policy: BgTaskPolicy) -> &'static str {
    match policy {
        BgTaskPolicy::Always => "always",
        BgTaskPolicy::OnFailure => "on failure",
        BgTaskPolicy::Never => "never",
    }
}

fn format_summary_line(summary: &BgTaskSummary) -> String {
    let mut line = format!(
        "- {}: {} - {} (policy: {}, started_at_ms: {}",
        summary.task_id.as_str(),
        status_label(summary.status),
        summary.description,
        policy_label(summary.policy),
        summary.started_at_ms
    );
    if let Some(finished_at_ms) = summary.finished_at_ms {
        line.push_str(&format!(", finished_at_ms: {finished_at_ms}"));
    }
    line.push(')');
    line
}

fn format_result(result: &rcode_protocol::ToolCallResult) -> String {
    if result.images.is_empty() {
        format!(
            "result_is_error: {}\nresult_truncated: {}\nresult:\n{}",
            result.is_error, result.truncated, result.output
        )
    } else {
        format!(
            "result_is_error: {}\nresult_truncated: {}\nresult_images: {}\nresult:\n{}",
            result.is_error,
            result.truncated,
            result.images.len(),
            result.output
        )
    }
}

/// Forwards confirmed task result images into the invocation's public [`ToolImageOutput`] channel
/// (`TOOL-API-04`, `PROTO-API-04`). When `ContextManager` is present, re-normalizes across all
/// collected snapshots to enforce aggregate message limits.
fn forward_snapshot_images<'a>(
    scope: &Scope,
    snapshots: impl IntoIterator<Item = &'a BgTaskSnapshot>,
) {
    let Ok(Some(channel)) = scope.get_inherited::<ToolImageOutput>(&keys::TOOL_IMAGE_OUTPUT) else {
        return;
    };
    if channel.is_sealed() {
        return;
    }
    let collected: Vec<ImageAttachment> = snapshots
        .into_iter()
        .filter_map(|snapshot| snapshot.result.as_ref())
        .flat_map(|result| result.images.iter().cloned())
        .collect();
    if collected.is_empty() {
        return;
    }
    if scope.service::<dyn ContextManager>().is_some() {
        let inputs: Vec<ImageInput> = collected.iter().cloned().map(ImageInput::Inline).collect();
        if rcode_protocol::attach_tool_images(scope, &inputs).is_ok() {
            return;
        }
        // Fallback: retain as many valid leading images as fit within aggregate bounds.
        let mut accepted = Vec::new();
        for input in inputs {
            let mut candidate = accepted.clone();
            candidate.push(input);
            if rcode_protocol::attach_tool_images(scope, &candidate).is_ok() {
                accepted = candidate;
            }
        }
    } else if collected.len() <= 32 {
        let _ = channel.set_images(collected);
    }
}

fn format_snapshot(snapshot: &BgTaskSnapshot) -> String {
    let mut out = format!(
        "task: {}\nstatus: {}\ndescription: {}\npolicy: {}\nstarted_at_ms: {}",
        snapshot.task_id.as_str(),
        status_label(snapshot.status),
        snapshot.description,
        policy_label(snapshot.policy),
        snapshot.started_at_ms
    );
    if let Some(finished_at_ms) = snapshot.finished_at_ms {
        out.push_str(&format!("\nfinished_at_ms: {finished_at_ms}"));
    }
    match &snapshot.result {
        Some(result) => {
            out.push('\n');
            out.push_str(&format_result(result));
        }
        None => out.push_str("\nresult: unavailable"),
    }
    out
}

fn format_stop_outcome(outcome: &BgTaskStopOutcome) -> String {
    format!(
        "cancellation_requested: {}\n{}",
        outcome.cancellation_requested,
        format_snapshot(&outcome.snapshot)
    )
}

fn format_wait_outcome(outcome: &BgTaskWaitOutcome) -> String {
    let mut out = format!(
        "matched: {}\ntimed_out: {}\ntasks: {}",
        outcome.matched,
        outcome.timed_out,
        outcome.tasks.len()
    );
    for snapshot in &outcome.tasks {
        out.push_str("\n\n");
        out.push_str(&format_snapshot(snapshot));
    }
    out
}

/// Lists the selected agent's background tasks without result bodies.
///
/// Spec: TOOL-API-04, TOOL-ACC-01
pub(crate) struct BgtaskListTool;

#[async_trait]
impl Tool for BgtaskListTool {
    fn definition(&self) -> ToolDefinition {
        let parameters = vec![agent_id_parameter(
            "Optional nonblank agent ID in the same session to observe; omit to select this caller. Peer results are observational only and issue no acknowledgement or receipt",
        )];
        let mut raw_json_schema = raw_schema_from_parameters(&parameters);
        raw_json_schema["properties"][AGENT_ID_ARGUMENT]["pattern"] =
            Value::String(NONBLANK_PATTERN.to_string());
        ToolDefinition {
            name: BGTASK_LIST_TOOL_NAME.to_string(),
            description: "List the selected agent's background tasks with their task ID, description, policy, status, and timestamps. Omit agent_id to select this caller; an explicit peer agent_id in the same session is observational only and issues no acknowledgement or receipt. Results are not included; use bgtask_get or bgtask_wait to obtain a task's result.".to_string(),
            parameters,
            raw_json_schema: Some(raw_json_schema),
        }
    }

    async fn execute(
        &self,
        scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        let agent_id = optional_agent_id(&arguments)?;
        let owner = task_owner(scope)?;
        let summaries = owner.list_for(scope, agent_id.as_ref()).await?;
        if summaries.is_empty() {
            return Ok("No background tasks.".to_string());
        }
        let mut out = format!("Background tasks: {}", summaries.len());
        for summary in &summaries {
            out.push('\n');
            out.push_str(&format_summary_line(summary));
        }
        Ok(out)
    }

    fn display_id(&self) -> Option<&str> {
        Some(BGTASK_LIST_DISPLAY_ID)
    }

    /// Presents the canonical task-list output as literal fenced text.
    ///
    /// Spec: TOOL-API-04, PROTO-API-13
    fn render_result(
        &self,
        _call: &ToolCallRequest,
        result: &ToolCallResult,
        _extra: Option<&Map<String, Value>>,
        _hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        fenced_literal_markdown(&result.output).map(|markdown| ToolResultDisplay {
            segments: vec![ToolResultSegment {
                text: markdown,
                format: rcode_protocol::TextFormat::Markdown,
                max_lines: None,
            }],
            header_suffix: None,
            failure_reason: None,
        })
    }
}

/// Returns one selected agent's background task status and available true result.
///
/// Spec: TOOL-API-04, TOOL-ACC-01
pub(crate) struct BgtaskGetTool;

#[async_trait]
impl Tool for BgtaskGetTool {
    fn definition(&self) -> ToolDefinition {
        let parameters = vec![
            id_parameter("Exact background task ID shown by bgtask_list"),
            agent_id_parameter(
                "Optional nonblank agent ID in the same session to observe; omit to select this caller. Peer results are observational only and issue no acknowledgement or receipt",
            ),
        ];
        let mut raw_json_schema = raw_schema_from_parameters(&parameters);
        raw_json_schema["properties"][ID_ARGUMENT]["pattern"] =
            Value::String(NONBLANK_PATTERN.to_string());
        raw_json_schema["properties"][AGENT_ID_ARGUMENT]["pattern"] =
            Value::String(NONBLANK_PATTERN.to_string());
        ToolDefinition {
            name: BGTASK_GET_TOOL_NAME.to_string(),
            description: "Show the current status and, when available, the result of one background task by exact task ID for the selected agent. Omit agent_id to select this caller; an explicit peer agent_id in the same session is observational only and issues no acknowledgement or receipt. Use bgtask_wait to wait for a running task instead of polling.".to_string(),
            parameters,
            raw_json_schema: Some(raw_json_schema),
        }
    }

    async fn execute(
        &self,
        scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        let task_id = nonblank_task_id(&arguments, ID_ARGUMENT)?;
        let agent_id = optional_agent_id(&arguments)?;
        let owner = task_owner(scope)?;
        let snapshot = owner
            .get_for(scope, &task_id, agent_id.as_ref())
            .await?
            .ok_or_else(|| {
                policy::tool_error(format!(
                    "no background task with id '{}' exists in the selected agent context",
                    task_id.as_str()
                ))
            })?;
        forward_snapshot_images(scope, std::iter::once(&snapshot));
        Ok(format_snapshot(&snapshot))
    }

    fn display_id(&self) -> Option<&str> {
        Some(BGTASK_GET_DISPLAY_ID)
    }

    /// Presents the canonical task-snapshot output as literal fenced text.
    ///
    /// Spec: TOOL-API-04, PROTO-API-13
    fn render_result(
        &self,
        _call: &ToolCallRequest,
        result: &ToolCallResult,
        _extra: Option<&Map<String, Value>>,
        _hook_rewritten: bool,
    ) -> Option<ToolResultDisplay> {
        fenced_literal_markdown(&result.output).map(|markdown| ToolResultDisplay {
            segments: vec![ToolResultSegment {
                text: markdown,
                format: rcode_protocol::TextFormat::Markdown,
                max_lines: None,
            }],
            header_suffix: None,
            failure_reason: None,
        })
    }
}

/// Requests cancellation of one caller-owned background task.
///
/// Spec: TOOL-API-04, TOOL-ACC-01
pub(crate) struct BgtaskStopTool;

#[async_trait]
impl Tool for BgtaskStopTool {
    fn definition(&self) -> ToolDefinition {
        let parameters = vec![id_parameter("Exact background task ID shown by bgtask_list")];
        let mut raw_json_schema = raw_schema_from_parameters(&parameters);
        raw_json_schema["properties"][ID_ARGUMENT]["pattern"] =
            Value::String(NONBLANK_PATTERN.to_string());
        ToolDefinition {
            name: BGTASK_STOP_TOOL_NAME.to_string(),
            description: "Request cancellation of one running background task owned by the caller by exact task ID. Returns immediately with the observed status; tasks that already finished are unchanged. This tool has no agent_id target selector and never targets another agent's tasks.".to_string(),
            parameters,
            raw_json_schema: Some(raw_json_schema),
        }
    }

    async fn execute(
        &self,
        scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        rejects_stop_agent_selector(&arguments)?;
        let task_id = nonblank_task_id(&arguments, ID_ARGUMENT)?;
        let owner = task_owner(scope)?;
        let outcome = owner.stop(scope, &task_id).await?.ok_or_else(|| {
            policy::tool_error(format!(
                "no background task with id '{}' is owned by this agent context",
                task_id.as_str()
            ))
        })?;
        Ok(format_stop_outcome(&outcome))
    }
}

/// Waits for selected background tasks of the selected agent or a snapshot of all of them.
///
/// Spec: TOOL-API-04, TOOL-ACC-01
pub(crate) struct BgtaskWaitTool;

impl BgtaskWaitTool {
    async fn execute_wait(
        &self,
        scope: &Scope,
        arguments: Map<String, Value>,
    ) -> CoreResult<(String, Option<BgTaskWaitReceipt>)> {
        let ids = optional_string_array_argument(&arguments, IDS_ARGUMENT)?
            .map(|ids| ids.into_iter().map(BgTaskId::new).collect::<Vec<_>>());
        let single = optional_string_argument(&arguments, ID_ARGUMENT)?;
        let groups = arguments.get(GROUPS_ARGUMENT).map(|value| {
            let groups = value.as_array().ok_or_else(|| policy::tool_error("parameter 'groups' must be an array of ID arrays"))?;
            groups.iter().map(|group| {
                let ids = group.as_array().ok_or_else(|| policy::tool_error("each group must be an array of task IDs"))?;
                ids.iter().map(|id| {
                    id.as_str().map(BgTaskId::new).ok_or_else(|| policy::tool_error("each group member must be a task ID string"))
                }).collect::<CoreResult<Vec<_>>>()
            }).collect::<CoreResult<Vec<_>>>()
        }).transpose()?;
        let ids = match (ids, single, groups.is_some()) {
            (Some(_), Some(_), _) | (Some(_), _, true) | (_, Some(_), true) => {
                return Err(policy::tool_error(
                    "provide at most one of 'id', 'ids', or 'groups' for bgtask_wait, not both",
                ));
            }
            (Some(ids), None, false) => Some(ids),
            (None, Some(single), false) => Some(vec![BgTaskId::new(single.to_string())]),
            (None, None, _) => None,
        };
        let mode = match optional_string_argument(&arguments, MODE_ARGUMENT)? {
            None => BgTaskWaitMode::Any,
            Some(value) if value == MODE_ANY => BgTaskWaitMode::Any,
            Some(value) if value == MODE_ALL => BgTaskWaitMode::All,
            Some(_) => {
                return Err(policy::tool_error(format!(
                    "parameter '{MODE_ARGUMENT}' must be '{MODE_ANY}' or '{MODE_ALL}'"
                )));
            }
        };
        let timeout_ms = match arguments.get(TIMEOUT_MS_ARGUMENT) {
            None | Some(Value::Null) => None,
            Some(value) => Some(value.as_u64().ok_or_else(|| {
                policy::tool_error(format!(
                    "parameter '{TIMEOUT_MS_ARGUMENT}' must be a nonnegative integer number of milliseconds"
                ))
            })?),
        };
        let agent_id = optional_agent_id(&arguments)?;
        let request = BgTaskWaitRequest { ids, groups, mode, timeout_ms };
        request
            .validate()
            .map_err(|error| policy::tool_error(error.to_string()))?;
        let owner = task_owner(scope)?;
        // The wait receipt is private to this invocation's forked scope until handed to the
        // invocation-keyed registry for deferred hook/settlement acceptance. Peer observations
        // never consume, suppress wake, or carry a receipt.
        let wait_scope = scope.fork();
        let outcome = owner
            .wait_for(&wait_scope, request, agent_id.as_ref())
            .await?;
        let receipt = if targets_own_agent(scope, agent_id.as_ref()) {
            take_bgtask_wait_receipt(&wait_scope)
        } else {
            None
        };
        forward_snapshot_images(scope, &outcome.tasks);
        Ok((format_wait_outcome(&outcome), receipt))
    }
}

#[async_trait]
impl Tool for BgtaskWaitTool {
    fn definition(&self) -> ToolDefinition {
        let parameters = vec![
            parameter(
                IDS_ARGUMENT,
                "Exact task IDs to wait for; mutually exclusive with id and groups. Omit all selectors to wait for current tasks except the caller",
                ParamType::Array,
                false,
                None,
            ),
            parameter(
                ID_ARGUMENT,
                "Single exact task ID; mutually exclusive with ids and groups",
                ParamType::String,
                false,
                None,
            ),
            parameter(
                GROUPS_ARGUMENT,
                "Nonempty groups of exact task IDs; mutually exclusive with id and ids. Each group must be nonempty and contain unique IDs; IDs may repeat across groups. All IDs must belong to the caller and cannot identify the caller itself",
                ParamType::Array,
                false,
                None,
            ),
            parameter(
                MODE_ARGUMENT,
                "Wait condition: for id or ids, 'any' waits for one terminal task and 'all' for every task; for groups, 'any' waits for one complete group and 'all' for every group. A group is complete when all its tasks are terminal, including failure, cancellation, or unknown outcome",
                ParamType::String,
                false,
                Some(Value::String(MODE_ANY.to_string())),
            ),
            parameter(
                TIMEOUT_MS_ARGUMENT,
                "Optional wait timeout in milliseconds; 0 returns immediately with current states. Omit to wait until the condition is met. A timeout never cancels the selected tasks.",
                ParamType::Integer,
                false,
                None,
            ),
            agent_id_parameter(
                "Optional nonblank agent ID in the same session to wait on; omit to select this caller. Peer waits are observational only and issue no receipt",
            ),
        ];
        let mut raw_json_schema = raw_schema_from_parameters(&parameters);
        let properties = raw_json_schema["properties"]
            .as_object_mut()
            .expect("generated schema properties");
        properties[IDS_ARGUMENT]["items"]["pattern"] = Value::String(NONBLANK_PATTERN.to_string());
        properties[IDS_ARGUMENT]["minItems"] = Value::from(1u64);
        properties[IDS_ARGUMENT]["uniqueItems"] = Value::Bool(true);
        properties[ID_ARGUMENT]["pattern"] = Value::String(NONBLANK_PATTERN.to_string());
        properties[GROUPS_ARGUMENT]["items"] = serde_json::json!({
            "type": "array",
            "minItems": 1,
            "uniqueItems": true,
            "items": {"type": "string", "pattern": NONBLANK_PATTERN}
        });
        properties[GROUPS_ARGUMENT]["minItems"] = Value::from(1u64);
        properties[MODE_ARGUMENT]["enum"] =
            Value::Array(vec![Value::String(MODE_ANY.to_string()), Value::String(MODE_ALL.to_string())]);
        properties[TIMEOUT_MS_ARGUMENT]["minimum"] = Value::from(0u64);
        properties[AGENT_ID_ARGUMENT]["pattern"] =
            Value::String(NONBLANK_PATTERN.to_string());
        ToolDefinition {
            name: BGTASK_WAIT_TOOL_NAME.to_string(),
            description: "Wait for one or more background tasks of the selected agent using at most one of id, ids, or groups; omit all selectors for current tasks except the caller. Omit agent_id to select this caller; an explicit peer agent_id in the same session is observational only and issues no receipt. For flat selections, any waits for one terminal task and all waits for every task. For groups, any waits for one complete group and all waits for every group; a group is complete when all its tasks are terminal, including failed, cancelled, or unknown outcomes. Returns all selected task snapshots, deduplicated in first-appearance order. A timeout only stops waiting and never cancels tasks.".to_string(),
            parameters,
            raw_json_schema: Some(raw_json_schema),
        }
    }

    async fn execute(
        &self,
        scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
    ) -> CoreResult<String> {
        let (output, receipt) = self.execute_wait(scope, arguments).await?;
        if let Some(receipt) = receipt {
            // Direct non-presented execution has no later hook/settlement boundary; the
            // returned output is the authoritative delivery for this caller.
            receipt.accept();
            receipt.commit();
        }
        Ok(output)
    }

    async fn execute_presented(
        &self,
        scope: &Scope,
        _workspace_policy: &WorkspacePolicy,
        arguments: Map<String, Value>,
        presentation: ToolPresentationHandle,
    ) -> CoreResult<String> {
        let (output, receipt) = self.execute_wait(scope, arguments).await?;
        if let Some(receipt) = receipt {
            let execution_id = presentation.snapshot().execution_id;
            register_bgtask_wait_receipt(scope, &execution_id, receipt)?;
        }
        Ok(output)
    }
}

#[cfg(test)]
mod display_tests {
    use super::{BgtaskGetTool, BgtaskListTool};
    use rcode_protocol::{Tool, ToolCallRequest, ToolCallResult};

    fn render(tool: &dyn Tool, output: &str) -> Option<rcode_protocol::ToolResultDisplay> {
        let call = ToolCallRequest {
            id: "bg-1".to_string(),
            name: tool.definition().name,
            arguments: serde_json::Map::new(),
        };
        let result = ToolCallResult {
            call_id: "bg-1".to_string(),
            name: tool.definition().name,
            output: output.to_string(),
            is_error: false,
            truncated: false,
            images: Vec::new(),
        };
        tool.render_result(&call, &result, None, false)
    }

    #[test]
    fn background_renderers_return_single_literal_segments() {
        for display in [
            render(&BgtaskListTool, "task-1: running"),
            render(&BgtaskGetTool, "task-1: done"),
        ] {
            let display = display.expect("display");
            assert_eq!(display.segments.len(), 1);
            assert_eq!(display.segments[0].max_lines, None);
            assert!(display.segments[0].text.starts_with("```\n"));
            assert!(display.segments[0].text.contains("task-1"));
        }
        assert!(render(&BgtaskListTool, "").is_none());
    }
}
