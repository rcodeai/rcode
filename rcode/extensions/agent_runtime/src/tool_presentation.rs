//! Tool-presentation invocation identity, live snapshots, metadata, and controller merge helpers.
//!
//! Spec: PROTO-API-13, AGT-API-03, AGT-API-04, AGT-API-05, CTR-EVT-02

use crate::util::lock_or_recover;
use rcode_core::{CoreError, CoreResult, Scope, StateKey};
use rcode_protocol::{
    keys, strip_bgtask_extra, tool_invocation_execution_id, topics, AgentId, BgTaskReport,
    DialogMessage, Role, SessionId, SubagentMessage, Tool, ToolCallRequest, ToolCallResult,
    ToolPresentation, ToolPresentationHandle, ToolPresentationOwner, ToolPresentationStatus,
    ToolReference, ToolRegistry, ToolResultDisplay, TurnId, TOOL_PRESENTATION_KEY,
};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Mutex;

/// Private inherited linkage from a launching tool invocation into the spawned child execution.
///
/// A spawned child installs `Some(launch_execution_id)` (or `None` for direct non-tool spawns),
/// shadowing any ancestor value so nested and resumed children inherit only their actual launcher.
pub(crate) const TOOL_PARENT_EXECUTION_ID: StateKey<Option<String>> =
    StateKey::new("agent_runtime.tool_parent_execution_id");

/// Ordered live invocation handles for one session, including in-flight snapshots.
///
/// Tool handles share their snapshot state, so readers observe live configuration and bounded
/// chunk updates without relying on event delivery. Settled handles are retired after their
/// canonical messages append successfully so durable history serves them instead.
#[derive(Default)]
pub(crate) struct ToolPresentationLive {
    entries: Mutex<Vec<ToolPresentationHandle>>,
}

impl ToolPresentationLive {
    pub(crate) fn register(&self, handle: ToolPresentationHandle) {
        lock_or_recover(&self.entries).push(handle);
    }

    /// Retires handles whose canonical messages are now durable.
    pub(crate) fn retire(&self, handles: &[ToolPresentationHandle]) {
        if handles.is_empty() {
            return;
        }
        let mut entries = lock_or_recover(&self.entries);
        entries.retain(|entry| {
            !handles
                .iter()
                .any(|handle| entry.same_invocation(handle))
        });
    }

    /// Returns the currently active registered handle matching the supplied invocation.
    pub(crate) fn active_handle(
        &self,
        candidate: &ToolPresentationHandle,
    ) -> Option<ToolPresentationHandle> {
        lock_or_recover(&self.entries)
            .iter()
            .find(|entry| entry.same_invocation(candidate))
            .cloned()
    }

    pub(crate) fn snapshots(&self) -> Vec<ToolPresentation> {
        lock_or_recover(&self.entries)
            .iter()
            .map(ToolPresentationHandle::snapshot)
            .collect()
    }
}

/// Returns the launcher's invocation identity when this execution is a spawned child call.
pub(crate) fn parent_tool_execution_id(scope: &Scope) -> CoreResult<Option<String>> {
    Ok(scope
        .get_inherited(&TOOL_PARENT_EXECUTION_ID)?
        .flatten())
}

/// Installs the child execution's launcher identity, explicitly shadowing inherited ancestors.
pub(crate) fn install_parent_tool_execution_id(scope: &Scope, parent_execution_id: Option<String>) {
    scope.set_local(&TOOL_PARENT_EXECUTION_ID, parent_execution_id);
}

/// Creates one initial running enrolled invocation owner for an ordered managed call position.
#[allow(clippy::too_many_arguments)]
pub(crate) fn new_invocation_owner(
    execution_record_id: &str,
    iteration: u32,
    position: usize,
    session_id: &SessionId,
    agent_id: &AgentId,
    turn_id: &TurnId,
    parent_execution_id: Option<String>,
    is_root: bool,
    call: &ToolCallRequest,
) -> ToolPresentationOwner {
    let execution_id = tool_invocation_execution_id(execution_record_id, iteration, position);
    ToolPresentationOwner::new_enrolled(ToolPresentation::running(
        session_id.clone(),
        agent_id.clone(),
        turn_id.clone(),
        execution_id,
        parent_execution_id,
        is_root,
        call,
    ))
}

/// Creates one initial running unenrolled invocation owner for direct execution tests.
#[cfg(test)]
#[allow(clippy::too_many_arguments)]
pub(crate) fn new_direct_invocation_owner(
    execution_record_id: &str,
    iteration: u32,
    position: usize,
    session_id: &SessionId,
    agent_id: &AgentId,
    turn_id: &TurnId,
    parent_execution_id: Option<String>,
    is_root: bool,
    call: &ToolCallRequest,
) -> ToolPresentationOwner {
    let execution_id = tool_invocation_execution_id(execution_record_id, iteration, position);
    ToolPresentationOwner::new(ToolPresentation::running(
        session_id.clone(),
        agent_id.clone(),
        turn_id.clone(),
        execution_id,
        parent_execution_id,
        is_root,
        call,
    ))
}

fn presentation_error(message: impl Into<String>) -> CoreError {
    CoreError::External {
        extension: crate::SOURCE.to_string(),
        message: message.into(),
    }
}

/// Validates that input-aligned handles match the invocation provenance before dispatch/sealing.
pub(crate) fn validate_invocation_handles(
    session_id: &SessionId,
    agent_id: &AgentId,
    turn_id: &TurnId,
    calls: &[ToolCallRequest],
    handles: &[ToolPresentationHandle],
) -> CoreResult<()> {
    if handles.len() != calls.len() {
        return Err(presentation_error(
            "tool presentation handles are not aligned with the tool batch",
        ));
    }
    for (index, (call, handle)) in calls.iter().zip(handles).enumerate() {
        let snapshot = handle.snapshot();
        if snapshot.session_id != *session_id
            || snapshot.agent_id != *agent_id
            || snapshot.turn_id != *turn_id
            || snapshot.call_id != call.id
            || snapshot.name != call.name
        {
            return Err(presentation_error(format!(
                "tool presentation handle {index} does not match its call identity"
            )));
        }
    }
    Ok(())
}

/// Authoritative terminal status for one validated tool result.
pub(crate) fn status_for_result(result: &ToolCallResult) -> ToolPresentationStatus {
    if result.is_error {
        ToolPresentationStatus::Failed
    } else {
        ToolPresentationStatus::Succeeded
    }
}

/// Seals one managed invocation, returning the newly terminal snapshot when this call won.
pub(crate) fn seal_invocation(
    owner: &ToolPresentationOwner,
    status: ToolPresentationStatus,
    result: Option<&ToolCallResult>,
) -> Option<ToolPresentation> {
    owner.finish(status, result)
}

/// Projects display-only results for one exact agent's persisted history.
pub(crate) fn history_result_displays_for_agent(
    session_id: &SessionId,
    agent_id: &AgentId,
    messages: &[DialogMessage],
    registry: Option<&ToolRegistry>,
) -> BTreeMap<usize, ToolResultDisplay> {
    match registry {
        Some(registry) => {
            ToolPresentation::history_results_for_agent(session_id, agent_id, messages, registry)
        }
        None => BTreeMap::new(),
    }
}

/// Projects one display-only result for a persisted tool message without running other
/// callbacks.
pub(crate) fn history_result_display_at(
    session_id: &SessionId,
    messages: &[DialogMessage],
    registry: Option<&ToolRegistry>,
    index: usize,
) -> Option<ToolResultDisplay> {
    registry.and_then(|registry| {
        ToolPresentation::history_result_at(session_id, messages, registry, index)
    })
}

/// Removes private provider display metadata from a frontend replay copy after projection.
///
/// Stored history is never modified. Public presentation metadata and malformed top-level
/// metadata are left untouched so shared legacy/reference redaction keeps ownership.
pub(crate) fn redact_replay_messages(messages: &mut [DialogMessage]) {
    for message in messages {
        strip_bgtask_extra(&mut message.extra);
        let Some(presentation) = message.extra.get_mut(TOOL_PRESENTATION_KEY) else {
            continue;
        };
        let Some(metadata) = presentation.as_object_mut() else {
            continue;
        };
        metadata.remove("provider_extra");
        metadata.remove("display_id");
        metadata.remove("display_eligible");
    }
}

/// Projects tool Markdown, writes public report summaries onto replay copies, then redacts
/// private background and provider metadata without mutating stored history.
pub(crate) fn project_replay_messages(
    session_id: &SessionId,
    agent_id: &AgentId,
    messages: &mut [DialogMessage],
    registry: Option<&ToolRegistry>,
) -> BTreeMap<usize, ToolResultDisplay> {
    let results = history_result_displays_for_agent(session_id, agent_id, messages, registry);
    for message in messages.iter_mut() {
        if message.role != Role::System {
            continue;
        }
        let Some(report) = message.bg_task_report() else {
            continue;
        };
        let provider = registry.and_then(|registry| registry.get(&report.request.name));
        let presentation = if provider.is_some() {
            ToolPresentation::from_bg_task_report(
                &report,
                session_id,
                agent_id,
                provider.as_deref(),
            )
        } else if message.extra.contains_key(TOOL_PRESENTATION_KEY) {
            SubagentMessage::from_dialog_for(session_id, agent_id, message).presentation
        } else {
            ToolPresentation::from_bg_task_report(&report, session_id, agent_id, None)
        };
        let Some(presentation) = presentation else {
            continue;
        };
        presentation.write_report_replay_metadata(message);
    }
    redact_replay_messages(messages);
    results
}

/// Builds the independent display snapshot for one terminal background report row.
///
/// The shared protocol conversion supplies the stable report execution identity, status, true
/// result body, description and verified provider Markdown. Unknown outcomes, ineligible
/// reports, and provider display-id mismatches never yield a frame.
///
/// Spec: PROTO-API-13, AGT-API-04
pub(crate) fn report_presentation(
    report: &BgTaskReport,
    provider: Option<&dyn Tool>,
) -> ToolPresentation {
    if let Some(presentation) = ToolPresentation::from_bg_task_report(
        report,
        &report.origin.session_id,
        &report.origin.agent_id,
        provider,
    ) {
        return presentation;
    }
    let mut presentation = ToolPresentation::running(
        report.origin.session_id.clone(),
        report.origin.agent_id.clone(),
        report.origin.turn_id.clone(),
        report.presentation_execution_id(),
        report.origin.parent_execution_id.clone(),
        report.origin.is_root,
        &report.request,
    );
    presentation.title = report.description.clone();
    presentation.target = report.target.clone();
    presentation.status = report.presentation_status();
    presentation.summary =
        crate::child_display::tool_presentation_status_label(presentation.status).to_string();
    presentation.revision = 1;
    presentation.hook_rewritten = report.hook_rewritten;
    presentation
}

/// Publishes one durably appended report under its authentic owner scope.
///
/// Verifies the retained scope carries the matching inherited agent context and that the
/// payload identity is the exact report identity before inserting a live child activity or
/// publishing the terminal presentation. Display failures never affect the durable report.
///
/// Spec: PROTO-API-13, PROTO-API-03, AGT-API-04
pub(crate) async fn publish_report(published: &crate::background_store::ReportPublished<'_>) {
    let report = published.report;
    let presentation = published.presentation;
    if !report_publication_owner_matches(&published.scope, report, presentation) {
        tracing::warn!(
            task = %report.task_id.0,
            "skipped background report publication with mismatched owner or payload identity"
        );
        return;
    }
    if !report.origin.is_root {
        published.handle.child_displays.apply_report_presentation(
            &report.origin.agent_id,
            presentation,
        );
    }
    publish_completed(&published.scope, presentation.clone()).await;
}

/// Verifies the retained scope carries the exact authentic owner context and that the payload
/// identity is the report's independent presentation identity.
fn report_publication_owner_matches(
    scope: &Scope,
    report: &BgTaskReport,
    presentation: &ToolPresentation,
) -> bool {
    if report.validate().is_err() {
        return false;
    }
    let Ok(Some(context)) = scope.get_inherited(&keys::AGENT_CONTEXT) else {
        return false;
    };
    let root_agent = crate::runtime::root_agent_id(&report.origin.session_id);
    let root_context = context.parent_agent_id.is_none()
        && context.depth == 0
        && context.agent_id == root_agent;
    report.origin.session_id == context.session_id
        && report.origin.agent_id == context.agent_id
        && report.origin.is_root == (report.origin.agent_id == root_agent)
        && report.origin.is_root == root_context
        && presentation.session_id == report.origin.session_id
        && presentation.agent_id == report.origin.agent_id
        && presentation.is_root == report.origin.is_root
        && presentation.execution_id == report.presentation_execution_id()
}

/// Resolves the absolute message index for one validated persisted execution identity.
///
/// The ordered summary and detail projections share the exact metadata, legacy and report
/// identity rules, so repeated call IDs within different batches remain distinct and report
/// rows stay aligned with their system-message positions.
pub(crate) fn persisted_tool_message_index(
    session_id: &SessionId,
    messages: &[DialogMessage],
    execution_id: &str,
) -> Option<usize> {
    ToolPresentation::history_indexed_summaries(session_id, messages)
        .into_iter()
        .find(|(_, row)| row.execution_id == execution_id)
        .map(|(index, _)| index)
}

fn has_valid_linkage(presentation: &ToolPresentation) -> bool {
    if presentation.execution_id.is_empty()
        || presentation.call_id.is_empty()
        || presentation.name.is_empty()
    {
        return false;
    }
    let parent_valid = if presentation.is_root {
        presentation.parent_execution_id.is_none()
    } else {
        match presentation.parent_execution_id.as_deref() {
            None => true,
            Some(parent) => !parent.is_empty() && parent != presentation.execution_id,
        }
    };
    if !parent_valid {
        return false;
    }
    let mut seen = HashSet::with_capacity(presentation.references.len());
    presentation.references.iter().all(|reference| match reference {
        ToolReference::Subagent { child_agent_id } => {
            !child_agent_id.0.is_empty()
                && *child_agent_id != presentation.agent_id
                && seen.insert(child_agent_id.0.as_str())
        }
    })
}

/// Best-effort terminal presentation publication; display failures never change execution.
pub(crate) async fn publish_completed(scope: &Scope, presentation: ToolPresentation) {
    if !has_valid_linkage(&presentation) {
        tracing::warn!(
            topic = topics::TOOL_PRESENTATION_COMPLETED.name(),
            "skipped tool presentation completion with invalid linkage"
        );
        return;
    }
    if let Err(error) = scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_COMPLETED,
            scope,
            crate::SOURCE,
            None,
            presentation,
        )
        .await
    {
        tracing::warn!(
            topic = topics::TOOL_PRESENTATION_COMPLETED.name(),
            error = %error.diagnostic(),
            "failed to publish tool presentation completion"
        );
    }
}

/// Best-effort running-presentation update publication; display failures never change execution.
pub(crate) async fn publish_updated(scope: &Scope, presentation: ToolPresentation) {
    if !has_valid_linkage(&presentation) {
        tracing::warn!(
            topic = topics::TOOL_PRESENTATION_UPDATED.name(),
            "skipped tool presentation update with invalid linkage"
        );
        return;
    }
    if let Err(error) = scope
        .event_bus()
        .publish(
            &topics::TOOL_PRESENTATION_UPDATED,
            scope,
            crate::SOURCE,
            None,
            presentation,
        )
        .await
    {
        tracing::warn!(
            topic = topics::TOOL_PRESENTATION_UPDATED.name(),
            error = %error.diagnostic(),
            "failed to publish tool presentation update"
        );
    }
}

/// Merges ordered root live snapshots with persisted root history without duplicate rows.
///
/// Persisted order is authoritative for settled invocations; live-only invocations (including
/// in-flight calls) follow in invocation registration order. A newer live snapshot may replace
/// a duplicate persisted row when the shared merge rule accepts it, without dropping an available
/// persisted body for a reference-less live projection.
pub(crate) fn merge_root_presentations(
    session_id: &SessionId,
    root_agent_id: &AgentId,
    live: Vec<ToolPresentation>,
    persisted: Vec<ToolPresentation>,
) -> Vec<ToolPresentation> {
    let mut rows: Vec<ToolPresentation> = Vec::new();
    let mut by_id: HashMap<String, usize> = HashMap::new();
    for row in persisted {
        let id = row.execution_id.clone();
        if by_id.contains_key(&id) {
            continue;
        }
        by_id.insert(id, rows.len());
        rows.push(row);
    }
    for row in live {
        if row.session_id != *session_id || row.agent_id != *root_agent_id || !row.is_root {
            continue;
        }
        if let Some(&index) = by_id.get(&row.execution_id) {
            let accepts = rows[index].accepts(&row);
            let keeps_body = rows[index].content.is_some();
            let live_has_body = row.content.is_some();
            if accepts && (!keeps_body || live_has_body) {
                rows[index] = row;
            }
            continue;
        }
        by_id.insert(row.execution_id.clone(), rows.len());
        rows.push(row);
    }
    rows
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::{
        AgentContextState, BgTaskAck, BgTaskId, BgTaskOrigin, BgTaskPolicy, BgTaskStatus,
        ContextMode, ToolCallRequest, ToolCallResult, ToolDefinition, ToolPresentationHints,
        ToolResultSegment, TurnId, TurnInterval, TurnMetricsTotals, WorkspacePolicy, BGTASK_KEY,
        BGTASK_RECORD_VERSION, BGTASK_REPORT_KEY, TOOL_PRESENTATION_KEY,
    };
    use std::sync::Arc;

    fn call(id: &str) -> ToolCallRequest {
        ToolCallRequest {
            id: id.to_string(),
            name: "tool".to_string(),
            arguments: serde_json::Map::new(),
        }
    }

    #[test]
    fn invocation_identities_distinguish_parallel_nested_and_repeated_turns() {
        let first = tool_invocation_execution_id("record-a", 1, 0);
        let parallel = tool_invocation_execution_id("record-a", 1, 1);
        let later_iteration = tool_invocation_execution_id("record-a", 2, 0);
        let repeated_turn_restored = tool_invocation_execution_id("record-b", 1, 0);

        let all = [
            &first,
            &parallel,
            &later_iteration,
            &repeated_turn_restored,
        ];
        for (index, left) in all.iter().enumerate() {
            for right in all.iter().skip(index + 1) {
                assert_ne!(left, right);
            }
        }
        assert_eq!(first, tool_invocation_execution_id("record-a", 1, 0));
        assert_eq!(
            rcode_protocol::parse_tool_invocation_execution_id(&first),
            Some(("record-a", 1, 0))
        );
    }

    #[test]
    fn parentless_direct_child_linkage_is_valid_while_root_with_parent_is_invalid() {
        let session = SessionId::new("session");
        let child = AgentId::new("agent-child");
        let child_call = call("child-call");
        let mut direct_child = ToolPresentation::running(
            session.clone(),
            child.clone(),
            TurnId::new("child-turn"),
            "exec-child".to_string(),
            None,
            false,
            &child_call,
        );
        direct_child.status = ToolPresentationStatus::Succeeded;
        let owner = ToolPresentationOwner::new(direct_child);

        let mut message = DialogMessage::tool_result(
            &ToolCallResult { call_id: child_call.id,
            name: child_call.name,
            output: "done".to_string(),
            is_error: false, truncated: false, images: Vec::new(),  },
            1,
        );
        owner.handle().snapshot().write_metadata(&mut message);
        assert!(has_valid_linkage(&owner.handle().snapshot()));
        assert!(message.extra.contains_key(TOOL_PRESENTATION_KEY));

        let mut invalid_root = ToolPresentation::running(
            session,
            child,
            TurnId::new("root-turn"),
            "exec-root".to_string(),
            Some("exec-parent".to_string()),
            true,
            &call("root-call"),
        );
        invalid_root.status = ToolPresentationStatus::Succeeded;
        assert!(!has_valid_linkage(&invalid_root));
    }

    #[test]
    fn live_registry_retires_durable_handles_and_rejects_stale_launches() {
        let presentation = ToolPresentation::running(
            SessionId::new("session"),
            AgentId::new("session.agent-0"),
            TurnId::new("turn"),
            "exec-live".to_string(),
            None,
            true,
            &call("call-live"),
        );
        let owner = ToolPresentationOwner::new(presentation);
        let handle = owner.handle();
        let live = ToolPresentationLive::default();
        live.register(handle.clone());

        assert_eq!(live.snapshots().len(), 1);
        assert!(live.active_handle(&handle).is_some());

        live.retire(std::slice::from_ref(&handle));
        assert!(live.snapshots().is_empty());
        assert!(live.active_handle(&handle).is_none());
    }

    #[test]
    fn turn_interval_is_live_only_and_never_enters_history_metadata() {
        let session = SessionId::new("session");
        let agent = AgentId::new("session.agent-0");
        let call = call("interval-call");
        let owner = ToolPresentationOwner::new(ToolPresentation::running(
            session,
            agent,
            TurnId::new("turn"),
            "exec-interval".to_string(),
            None,
            true,
            &call,
        ));
        let result = ToolCallResult { call_id: call.id.clone(),
        name: call.name.clone(),
        output: "done".to_string(),
        is_error: false, truncated: false, images: Vec::new(),  };
        let mut sealed = seal_invocation(&owner, ToolPresentationStatus::Succeeded, Some(&result))
            .expect("sealed presentation");
        sealed.turn_interval = Some(TurnInterval {
            record_id: "record-interval".to_string(),
            index: 0,
            tool_execution_id: Some(sealed.execution_id.clone()),
            duration_ms: 5,
            completed_at_ms: 10,
            totals: TurnMetricsTotals::default(),
        });
        let mut message = DialogMessage::tool_result(&result, 1);
        sealed.write_metadata(&mut message);

        let metadata = message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("presentation metadata");
        assert!(metadata.get("turn_interval").is_none());
        assert!(sealed.turn_interval.is_some());
    }

    #[test]
    fn root_merge_keeps_persisted_order_and_skips_duplicate_live_rows() {
        let session = SessionId::new("merge-session");
        let agent = AgentId::new("merge-session.agent-0");
        let first = ToolPresentation::running(
            session.clone(),
            agent.clone(),
            TurnId::new("turn-1"),
            "exec-1".to_string(),
            None,
            true,
            &call("call-1"),
        );
        let second = ToolPresentation::running(
            session.clone(),
            agent.clone(),
            TurnId::new("turn-1"),
            "exec-2".to_string(),
            None,
            true,
            &call("call-2"),
        );
        let child = ToolPresentation::running(
            session.clone(),
            AgentId::new("agent-child"),
            TurnId::new("turn-child"),
            "exec-child".to_string(),
            Some("exec-1".to_string()),
            false,
            &call("call-child"),
        );
        let rows = merge_root_presentations(
            &session,
            &agent,
            vec![first.clone(), child, second.clone()],
            vec![first, second],
        );
        assert_eq!(
            rows.iter()
                .map(|row| row.execution_id.as_str())
                .collect::<Vec<_>>(),
            vec!["exec-1", "exec-2"]
        );
    }

    struct ReportRenderTool {
        display_id: Option<&'static str>,
    }

    #[async_trait::async_trait]
    impl Tool for ReportRenderTool {
        fn definition(&self) -> ToolDefinition {
            ToolDefinition {
                name: "lookup".to_string(),
                description: "lookup tool".to_string(),
                parameters: Vec::new(),
                raw_json_schema: None,
            }
        }

        fn presentation(&self, _call: &ToolCallRequest) -> ToolPresentationHints {
            ToolPresentationHints::default()
        }

        async fn execute(
            &self,
            _scope: &Scope,
            _workspace_policy: &WorkspacePolicy,
            _args: serde_json::Map<String, serde_json::Value>,
        ) -> CoreResult<String> {
            Ok(String::new())
        }

        fn render_result(
            &self,
            _call: &ToolCallRequest,
            result: &ToolCallResult,
            extra: Option<&serde_json::Map<String, serde_json::Value>>,
            _hook_rewritten: bool,
        ) -> Option<ToolResultDisplay> {
            let marker = extra
                .and_then(|extra| extra.get("kind"))
                .and_then(serde_json::Value::as_str)
                .unwrap_or("none");
            Some(ToolResultDisplay {
                segments: vec![ToolResultSegment {
                    format: rcode_protocol::TextFormat::Markdown, text: format!("rendered:{}:{marker}", result.output),
                    max_lines: std::num::NonZeroU16::new(8),
                }],
                header_suffix: Some("2 lines".to_string()),
                failure_reason: result
                    .is_error
                    .then(|| "provider failure reason".to_string()),
            })
        }

        fn display_id(&self) -> Option<&str> {
            self.display_id
        }
    }

    fn background_report(status: BgTaskStatus) -> BgTaskReport {
        let session = SessionId::new("report-session");
        let agent = AgentId::new("report-session.agent-0");
        let ack = BgTaskAck {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new("job-report"),
            description: "render it".to_string(),
            policy: BgTaskPolicy::Always,
            origin: BgTaskOrigin {
                session_id: session,
                agent_id: agent,
                turn_id: TurnId::new("turn-report"),
                execution_id: "exec-report".to_string(),
                call_id: "call-report".to_string(),
                tool_name: "lookup".to_string(),
                is_root: true,
                parent_execution_id: None,
            },
        };
        let result = (status != BgTaskStatus::OutcomeUnknown).then(|| ToolCallResult { call_id: ack.origin.call_id.clone(),
        name: ack.origin.tool_name.clone(),
        output: "done".to_string(),
        is_error: false, truncated: false, images: Vec::new(),  });
        let mut provider_extra = serde_json::Map::new();
        provider_extra.insert("kind".to_string(), serde_json::json!("extra"));
        BgTaskReport {
            version: BGTASK_RECORD_VERSION,
            task_id: ack.task_id.clone(),
            description: ack.description.clone(),
            target: Some("lookup target".to_string()),
            policy: ack.policy,
            status,
            origin: ack.origin.clone(),
            request: ToolCallRequest {
                id: ack.origin.call_id.clone(),
                name: ack.origin.tool_name.clone(),
                arguments: serde_json::Map::new(),
            },
            result,
            provider_extra: Some(provider_extra),
            display_eligible: true,
            display_id: Some("stable-display".to_string()),
            hook_rewritten: true,
            duration_ms: Some(9),
        }
    }

    #[test]
    fn report_presentation_binds_independent_identity_and_verified_render_only() {
        let report = background_report(BgTaskStatus::Succeeded);
        report.validate().expect("valid report");
        let tool = ReportRenderTool {
            display_id: Some("stable-display"),
        };
        let tool_ref: &dyn Tool = &tool;
        let presentation = report_presentation(&report, Some(tool_ref));
        assert_eq!(
            presentation.execution_id,
            "bgtask-report:job-report@exec-report"
        );
        assert_ne!(presentation.execution_id, report.origin.execution_id);
        assert_eq!(presentation.status, ToolPresentationStatus::Succeeded);
        assert_eq!(presentation.target.as_deref(), Some("lookup target"));
        assert_eq!(presentation.summary, "succeeded");
        assert_eq!(presentation.content.as_deref(), Some("done"));
        assert_eq!(
            presentation.result_segments.as_slice(),
            &[ToolResultSegment {
                format: rcode_protocol::TextFormat::Markdown, text: "rendered:done:extra".to_string(),
                max_lines: std::num::NonZeroU16::new(8),
            }]
        );
        assert_eq!(
            presentation.result_header_suffix.as_deref(),
            Some("2 lines")
        );
        assert!(presentation.hook_rewritten);
        assert_eq!(presentation.duration_ms, Some(9));

        let mut mismatched = report.clone();
        mismatched.display_id = Some("other-display".to_string());
        mismatched.validate().expect("still structurally valid");
        let mismatched_presentation = report_presentation(&mismatched, Some(tool_ref));
        assert!(mismatched_presentation.result_segments.is_empty());
        assert_eq!(mismatched_presentation.result_header_suffix, None);
        assert!(mismatched_presentation.hook_rewritten);

        let mut unknown = background_report(BgTaskStatus::OutcomeUnknown);
        unknown.result = None;
        unknown.display_eligible = false;
        unknown.display_id = None;
        unknown.provider_extra = None;
        unknown.validate().expect("valid unknown outcome");
        let unknown_presentation = report_presentation(&unknown, Some(tool_ref));
        assert_eq!(
            unknown_presentation.status,
            ToolPresentationStatus::OutcomeUnknown
        );
        assert_eq!(unknown_presentation.summary, "outcome_unknown");
        assert_eq!(unknown_presentation.content, None);
        assert!(unknown_presentation.result_segments.is_empty());
        assert_eq!(unknown_presentation.result_header_suffix, None);
        assert!(unknown_presentation.hook_rewritten);
    }

    #[test]
    fn replay_redaction_strips_private_background_provenance_and_projects_report_rows() {
        let report = background_report(BgTaskStatus::Succeeded);
        let mut report_message = DialogMessage::system("report body", 5);
        report.write_to_message(&mut report_message).expect("report extra");
        let mut ack_message = DialogMessage::tool_result(
            &ToolCallResult { call_id: report.origin.call_id.clone(),
            name: report.origin.tool_name.clone(),
            output: "ack".to_string(),
            is_error: false, truncated: false, images: Vec::new(),  },
            4,
        );
        let ack = BgTaskAck {
            version: BGTASK_RECORD_VERSION,
            task_id: report.task_id.clone(),
            description: report.description.clone(),
            policy: report.policy,
            origin: report.origin.clone(),
        };
        ack.write_to_message(&mut ack_message).expect("ack extra");
        let original_owner = ToolPresentationOwner::new(ToolPresentation::running(
            report.origin.session_id.clone(),
            report.origin.agent_id.clone(),
            report.origin.turn_id.clone(),
            report.origin.execution_id.clone(),
            report.origin.parent_execution_id.clone(),
            report.origin.is_root,
            &report.request,
        ));
        assert!(original_owner.mark_backgrounded());
        original_owner
            .finish(ToolPresentationStatus::Succeeded, None)
            .expect("backgrounded ack seals");
        original_owner.write_metadata(&mut ack_message);
        let assistant = DialogMessage::assistant("calling", vec![report.request.clone()], 3);
        assert!(report_message.extra.contains_key(BGTASK_REPORT_KEY));
        assert!(ack_message.extra.contains_key(BGTASK_KEY));

        let stored = vec![
            assistant,
            ack_message.clone(),
            report_message.clone(),
        ];
        let stored_rows =
            ToolPresentation::history_indexed(&report.origin.session_id, &stored);
        let stored_report = stored_rows.get(&2).expect("stored report row");
        assert_eq!(stored_report.execution_id, report.presentation_execution_id());
        assert_eq!(stored_report.status, ToolPresentationStatus::Succeeded);
        assert_eq!(stored_report.title, report.description);
        assert_eq!(stored_report.target.as_deref(), Some("lookup target"));

        let registry = Arc::new(ToolRegistry::new());
        registry
            .register(Arc::new(ReportRenderTool {
                display_id: Some("stable-display"),
            }))
            .expect("register report render provider");
        let mut replay = stored.clone();
        let results = project_replay_messages(
            &report.origin.session_id,
            &report.origin.agent_id,
            &mut replay,
            Some(registry.as_ref()),
        );
        assert_eq!(
            results
                .get(&2)
                .and_then(|display| display.segments.first())
                .map(|segment| segment.text.as_str()),
            Some("rendered:done:extra")
        );
        let report_display = results.get(&2).expect("report result display");
        assert_eq!(
            report_display.segments[0].max_lines,
            std::num::NonZeroU16::new(8)
        );
        assert_eq!(report_display.header_suffix.as_deref(), Some("2 lines"));
        assert!(!replay[1].extra.contains_key(BGTASK_KEY));
        assert!(!replay[2].extra.contains_key(BGTASK_REPORT_KEY));
        assert!(replay[2].extra.contains_key(TOOL_PRESENTATION_KEY));
        assert!(stored[1].extra.contains_key(BGTASK_KEY));
        assert!(stored[2].extra.contains_key(BGTASK_REPORT_KEY));

        let rows = ToolPresentation::history_indexed(&report.origin.session_id, &replay);
        let replay_report = rows.get(&2).expect("replay report row");
        assert_eq!(replay_report.execution_id, report.presentation_execution_id());
        assert_eq!(replay_report.status, ToolPresentationStatus::Succeeded);
        assert_eq!(replay_report.title, report.description);
        assert_eq!(replay_report.target.as_deref(), Some("lookup target"));
        assert_eq!(replay_report.content, None);
        assert!(replay_report.result_segments.is_empty());
        assert_eq!(replay_report.result_header_suffix, None);
        assert!(replay_report.hook_rewritten);
        let replay_metadata = replay[2]
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("report replay metadata");
        assert_eq!(
            replay_metadata.get("hook_rewritten"),
            Some(&serde_json::Value::Bool(true))
        );
        let sanitized = serde_json::to_string(&replay[2].extra)
            .expect("sanitized report replay metadata");
        assert!(!sanitized.contains("bgtask_report"));
        assert!(!sanitized.contains("provider_extra"));
        assert!(!sanitized.contains("display_id"));
        assert!(!sanitized.contains("display_eligible"));
        let other_rows = ToolPresentation::history_indexed(
            &SessionId::new("other-session"),
            &stored,
        );
        assert!(!other_rows
            .values()
            .any(|row| row.execution_id == report.presentation_execution_id()));
    }

    #[test]
    fn failed_report_replay_preserves_trusted_summary_and_falls_back_when_untrusted() {
        let mut report = background_report(BgTaskStatus::Failed);
        let result = report.result.as_mut().expect("failed result");
        result.output = "{\"targets\":[{\"error\":\"structured detail\"}]}".to_string();
        result.is_error = true;
        report.validate().expect("valid failed report");
        let tool = ReportRenderTool {
            display_id: Some("stable-display"),
        };
        let tool_ref: &dyn Tool = &tool;
        let presentation = report_presentation(&report, Some(tool_ref));
        assert_eq!(presentation.status, ToolPresentationStatus::Failed);
        assert_eq!(presentation.summary, "provider failure reason");
        assert_eq!(
            presentation.result_segments.first().map(|s| s.text.as_str()),
            Some("rendered:{\"targets\":[{\"error\":\"structured detail\"}]}:extra")
        );

        let mut stored_message = DialogMessage::system("report body", 3);
        report
            .write_to_message(&mut stored_message)
            .expect("report extra");
        assert!(presentation.write_report_replay_metadata(&mut stored_message));
        let metadata = stored_message
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("report metadata");
        assert_eq!(
            metadata.get("summary").and_then(serde_json::Value::as_str),
            Some("provider failure reason")
        );
        assert_eq!(
            metadata.get("failure_reason_trusted"),
            Some(&serde_json::json!(true))
        );
        let encoded = serde_json::to_string(metadata).expect("metadata json");
        assert!(!encoded.contains("rendered:"));
        assert!(!encoded.contains("structured detail"));

        let original_owner = ToolPresentationOwner::new(ToolPresentation::running(
            report.origin.session_id.clone(),
            report.origin.agent_id.clone(),
            report.origin.turn_id.clone(),
            report.origin.execution_id.clone(),
            report.origin.parent_execution_id.clone(),
            report.origin.is_root,
            &report.request,
        ));
        assert!(original_owner.mark_backgrounded());
        original_owner
            .finish(ToolPresentationStatus::Succeeded, None)
            .expect("backgrounded ack seals");
        let mut ack_message = DialogMessage::tool_result(
            &ToolCallResult { call_id: report.origin.call_id.clone(),
            name: report.origin.tool_name.clone(),
            output: "ack".to_string(),
            is_error: false, truncated: false, images: Vec::new(),  },
            2,
        );
        let ack = BgTaskAck {
            version: BGTASK_RECORD_VERSION,
            task_id: report.task_id.clone(),
            description: report.description.clone(),
            policy: report.policy,
            origin: report.origin.clone(),
        };
        ack.write_to_message(&mut ack_message).expect("ack extra");
        original_owner.write_metadata(&mut ack_message);
        let stored = vec![
            DialogMessage::assistant("calling", vec![report.request.clone()], 1),
            ack_message,
            stored_message,
        ];
        let registry = Arc::new(ToolRegistry::new());
        registry
            .register(Arc::new(ReportRenderTool {
                display_id: Some("stable-display"),
            }))
            .expect("register report render provider");
        let mut replay = stored.clone();
        let results = project_replay_messages(
            &report.origin.session_id,
            &report.origin.agent_id,
            &mut replay,
            Some(registry.as_ref()),
        );
        assert!(results.get(&2).is_some(), "report result display remains framed");
        let replay_metadata = replay[2]
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("replay report metadata");
        assert_eq!(
            replay_metadata
                .get("summary")
                .and_then(serde_json::Value::as_str),
            Some("provider failure reason")
        );
        assert_eq!(
            replay_metadata.get("failure_reason_trusted"),
            Some(&serde_json::json!(true))
        );
        assert!(!replay[2].extra.contains_key(BGTASK_REPORT_KEY));
        let rows = ToolPresentation::history_indexed(&report.origin.session_id, &replay);
        assert_eq!(
            rows.get(&2).map(|row| row.summary.as_str()),
            Some("provider failure reason")
        );

        let mut legacy = stored;
        let legacy_metadata = legacy[2]
            .extra
            .get_mut(TOOL_PRESENTATION_KEY)
            .and_then(serde_json::Value::as_object_mut)
            .expect("legacy metadata object");
        legacy_metadata.remove("failure_reason_trusted");
        let _ = project_replay_messages(
            &report.origin.session_id,
            &report.origin.agent_id,
            &mut legacy,
            None,
        );
        let legacy_metadata = legacy[2]
            .extra
            .get(TOOL_PRESENTATION_KEY)
            .expect("legacy replay metadata");
        assert_eq!(
            legacy_metadata
                .get("summary")
                .and_then(serde_json::Value::as_str),
            Some("failed"),
            "structured untrusted legacy summaries fall back neutrally"
        );
    }

    #[test]
    fn persisted_tool_message_index_stays_aligned_with_report_rows() {
        let report = background_report(BgTaskStatus::Succeeded);
        let mut report_message = DialogMessage::system("report body", 2);
        report
            .write_to_message(&mut report_message)
            .expect("report extra");
        let ack_message = DialogMessage::tool_result(
            &ToolCallResult { call_id: report.origin.call_id.clone(),
            name: report.origin.tool_name.clone(),
            output: "ack".to_string(),
            is_error: false, truncated: false, images: Vec::new(),  },
            1,
        );
        let messages = vec![ack_message, report_message];
        let summaries =
            ToolPresentation::history_summaries(&report.origin.session_id, &messages);
        assert_eq!(summaries.len(), 2);
        assert_eq!(
            persisted_tool_message_index(
                &report.origin.session_id,
                &messages,
                &summaries[0].execution_id,
            ),
            Some(0)
        );
        assert_eq!(
            persisted_tool_message_index(
                &report.origin.session_id,
                &messages,
                &report.presentation_execution_id(),
            ),
            Some(1)
        );
        assert_eq!(
            persisted_tool_message_index(
                &report.origin.session_id,
                &messages,
                &summaries[1].execution_id,
            ),
            Some(1)
        );
    }

    #[test]
    fn report_publication_requires_authentic_owner_scope_and_exact_payload() {
        let root_report = background_report(BgTaskStatus::Succeeded);
        let session = root_report.origin.session_id.clone();
        let root_agent = root_report.origin.agent_id.clone();
        let root_presentation =
            ToolPresentation::from_bg_task_report(&root_report, &session, &root_agent, None)
                .expect("root report presentation");

        let root_scope = Scope::new_root(rcode_core::ConfigDocument::new());
        assert!(!report_publication_owner_matches(
            &root_scope,
            &root_report,
            &root_presentation,
        ));
        let agent_scope = root_scope.fork();
        agent_scope.set_local(
            &keys::AGENT_CONTEXT,
            AgentContextState {
                session_id: session.clone(),
                agent_id: root_agent.clone(),
                parent_agent_id: None,
                depth: 0,
                context_mode: ContextMode::Isolated,
                role: None,
                allowed_tools: None,
            },
        );
        assert!(report_publication_owner_matches(
            &agent_scope,
            &root_report,
            &root_presentation,
        ));
        let task_scope = agent_scope.fork();
        assert!(report_publication_owner_matches(
            &task_scope,
            &root_report,
            &root_presentation,
        ));

        let mut child_report = root_report.clone();
        let child = AgentId::new("child-owner");
        child_report.origin.agent_id = child.clone();
        child_report.origin.is_root = false;
        let child_presentation =
            ToolPresentation::from_bg_task_report(&child_report, &session, &child, None)
                .expect("child report presentation");
        assert!(!report_publication_owner_matches(
            &agent_scope,
            &child_report,
            &child_presentation,
        ));
        let child_agent_scope = root_scope.fork();
        child_agent_scope.set_local(
            &keys::AGENT_CONTEXT,
            AgentContextState {
                session_id: session.clone(),
                agent_id: child.clone(),
                parent_agent_id: Some(root_agent),
                depth: 1,
                context_mode: ContextMode::Isolated,
                role: None,
                allowed_tools: None,
            },
        );
        assert!(report_publication_owner_matches(
            &child_agent_scope,
            &child_report,
            &child_presentation,
        ));
        let mut wrong_identity = child_presentation.clone();
        wrong_identity.execution_id = "bgtask-report:job-report@other-exec".to_string();
        assert!(!report_publication_owner_matches(
            &child_agent_scope,
            &child_report,
            &wrong_identity,
        ));
    }
}
