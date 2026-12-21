//! Tool-presentation invocation identity, live snapshots, metadata, and controller merge helpers.
//!
//! Spec: PROTO-API-13, AGT-API-03, AGT-API-04, AGT-API-05, CTR-EVT-02

use crate::util::lock_or_recover;
use rcode_core::{CoreError, CoreResult, Scope, StateKey};
use rcode_protocol::{
    topics, AgentId, DialogMessage, Role, SessionId, ToolCallRequest, ToolCallResult,
    ToolPresentation, ToolPresentationHandle, ToolPresentationOwner, ToolPresentationStatus,
    ToolReference, ToolRegistry, TurnId, TOOL_PRESENTATION_KEY,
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

/// Allocates an independent invocation identity from fresh execution provenance and call position.
///
/// The execution record id is freshly generated for every root or child turn execution, so the
/// identity remains unique even when a restored session reuses a turn id and process-local scope
/// counters repeat. Iteration and call position separate repeated call ids within one execution.
pub(crate) fn invocation_execution_id(
    execution_record_id: &str,
    iteration: u32,
    position: usize,
) -> String {
    format!(
        "tool:{}:{}:{}:{}",
        execution_record_id.len(),
        execution_record_id,
        iteration,
        position
    )
}

/// Creates one initial running invocation owner for an ordered call position.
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
    let execution_id = invocation_execution_id(execution_record_id, iteration, position);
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

/// Projects display-only Markdown results from ordered persisted tool history.
///
/// Missing provider registry support is a safe fallback to no rendered frames; callbacks run
/// only through the shared zero-I/O projection and never re-execute tools.
pub(crate) fn history_result_markdown(
    session_id: &SessionId,
    messages: &[DialogMessage],
    registry: Option<&ToolRegistry>,
) -> BTreeMap<usize, String> {
    match registry {
        Some(registry) => ToolPresentation::history_results(session_id, messages, registry),
        None => BTreeMap::new(),
    }
}

/// Projects display-only Markdown for one persisted tool message without running other callbacks.
pub(crate) fn history_result_at(
    session_id: &SessionId,
    messages: &[DialogMessage],
    registry: Option<&ToolRegistry>,
    index: usize,
) -> Option<String> {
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

/// Resolves the absolute tool-message index for one validated persisted execution identity.
///
/// The ordered summary projection shares the exact metadata and legacy identity rules used by
/// detail reads, so repeated call IDs within different batches remain distinct.
pub(crate) fn persisted_tool_message_index(
    session_id: &SessionId,
    messages: &[DialogMessage],
    execution_id: &str,
) -> Option<usize> {
    let summaries = ToolPresentation::history_summaries(session_id, messages);
    let mut rows = summaries.into_iter();
    for (index, message) in messages.iter().enumerate() {
        if message.role != Role::Tool {
            continue;
        }
        let row = rows.next()?;
        if row.execution_id == execution_id {
            return Some(index);
        }
    }
    None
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
            %error,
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
            %error,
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
    use rcode_protocol::{TurnInterval, TurnMetricsTotals, TOOL_PRESENTATION_KEY};

    fn call(id: &str) -> ToolCallRequest {
        ToolCallRequest {
            id: id.to_string(),
            name: "tool".to_string(),
            arguments: serde_json::Map::new(),
        }
    }

    #[test]
    fn invocation_identities_distinguish_parallel_nested_and_repeated_turns() {
        let first = invocation_execution_id("record-a", 1, 0);
        let parallel = invocation_execution_id("record-a", 1, 1);
        let later_iteration = invocation_execution_id("record-a", 2, 0);
        let repeated_turn_restored = invocation_execution_id("record-b", 1, 0);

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
        assert_eq!(first, invocation_execution_id("record-a", 1, 0));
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
            &ToolCallResult {
                call_id: child_call.id,
                name: child_call.name,
                output: "done".to_string(),
                is_error: false,
                truncated: false,
            },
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
        let result = ToolCallResult {
            call_id: call.id.clone(),
            name: call.name.clone(),
            output: "done".to_string(),
            is_error: false,
            truncated: false,
        };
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
}
