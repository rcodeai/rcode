//! Shared caller identity and observational event publication for `tool.call.*` events.
//!
//! Spec: TOOL-API-03, TOOL-API-04, TOOL-ACC-04, TOOL-ACC-09, CTR-EVT-01

use rcode_core::{CoreError, CoreResult, EventTopic, Scope};
use rcode_protocol::{
    keys, topics, AgentContextState, AgentId, ChildDisplayEvent, SessionId, ToolOutputChunkEvent,
    ToolPresentation, ToolPresentationHandle, ToolPresentationMode, TurnId, TurnState,
};

pub(crate) const EVENT_SOURCE: &str = "rcode-tool-runtime";

/// Identity keys shared by every `tool.call.*` event of one call.
#[derive(Debug, Clone)]
pub(crate) struct Identity {
    pub(crate) session_id: SessionId,
    pub(crate) agent_id: AgentId,
    pub(crate) turn_id: TurnId,
}

impl Identity {
    /// Builds the event identity from already-resolved inherited states, preserving IDs verbatim.
    ///
    /// Spec: TOOL-API-03, PROTO-API-01
    pub(crate) fn from_states(agent: &AgentContextState, turn: &TurnState) -> Self {
        Self {
            session_id: agent.session_id.clone(),
            agent_id: agent.agent_id.clone(),
            turn_id: turn.turn_id.clone(),
        }
    }

    /// Resolves both required inherited states; missing either is an error before any event.
    ///
    /// Spec: TOOL-API-03, TOOL-ACC-09, PROTO-API-01
    pub(crate) fn from_scope(scope: &Scope) -> CoreResult<Self> {
        let agent = require_agent_context(scope)?;
        let turn = require_turn_state(scope)?;
        Ok(Self::from_states(&agent, &turn))
    }
}

/// Resolves the inherited agent context or reports the missing state key.
///
/// The error carries only the state-key name, never caller data.
///
/// Spec: TOOL-API-03, TOOL-ACC-09
pub(crate) fn require_agent_context(scope: &Scope) -> CoreResult<AgentContextState> {
    scope
        .get_inherited(&keys::AGENT_CONTEXT)?
        .ok_or_else(|| CoreError::StateKeyMissing(keys::AGENT_CONTEXT.name().to_string()))
}

/// Resolves the inherited turn state or reports the missing state key.
///
/// The error carries only the state-key name, never caller data.
///
/// Spec: TOOL-API-03, TOOL-ACC-09
pub(crate) fn require_turn_state(scope: &Scope) -> CoreResult<TurnState> {
    scope
        .get_inherited(&keys::TURN_STATE)?
        .ok_or_else(|| CoreError::StateKeyMissing(keys::TURN_STATE.name().to_string()))
}

/// Records a child-display event when the caller inherited an execution-scoped sink.
///
/// Spec: TOOL-API-03, PROTO-API-02
pub(crate) fn record_child_display(scope: &Scope, event: ChildDisplayEvent<'_>) {
    if let Ok(Some(sink)) = scope.get_inherited(&keys::CHILD_DISPLAY_SINK) {
        sink.record(event);
    }
}

/// Captures a presentation snapshot for synchronous child display without reference content.
///
/// Spec: TOOL-API-03, TOOL-API-04, PROTO-API-13
pub(crate) fn capture_presentation_snapshot(
    presentation: &ToolPresentationHandle,
) -> ToolPresentation {
    let mut snapshot = presentation.snapshot();
    if snapshot.mode == ToolPresentationMode::Reference {
        snapshot.content = None;
    }
    snapshot
}

/// Publishes one presentation snapshot; publication is observational and best-effort.
///
/// Spec: TOOL-API-03, PROTO-API-13, CTR-EVT-02
pub(crate) async fn publish_presentation(
    scope: &Scope,
    topic: &EventTopic<ToolPresentation>,
    snapshot: ToolPresentation,
) {
    if let Err(error) = scope
        .event_bus()
        .publish(topic, scope, EVENT_SOURCE, None, snapshot)
        .await
    {
        tracing::warn!(
            topic = topic.name(),
            error = %error.diagnostic(),
            "failed to publish tool presentation event"
        );
    }
}

/// Publishes one real stdout/stderr chunk; publication is observational and best-effort.
///
/// Spec: TOOL-API-04, TOOL-ACC-04, CTR-EVT-01
pub(crate) async fn publish_output_chunk(
    scope: &Scope,
    identity: &Identity,
    call_id: &str,
    stream: &'static str,
    chunk: String,
    presentation: Option<&ToolPresentationHandle>,
) {
    let event = ToolOutputChunkEvent {
        session_id: identity.session_id.clone(),
        agent_id: identity.agent_id.clone(),
        turn_id: identity.turn_id.clone(),
        call_id: call_id.to_string(),
        stream: stream.to_string(),
        chunk,
    };
    let presentation_snapshot = presentation.map(capture_presentation_snapshot);
    let sanitized: ToolOutputChunkEvent;
    let capture_event = match presentation_snapshot.as_ref() {
        Some(snapshot) if snapshot.mode == ToolPresentationMode::Reference => {
            sanitized = ToolOutputChunkEvent {
                session_id: event.session_id.clone(),
                agent_id: event.agent_id.clone(),
                turn_id: event.turn_id.clone(),
                call_id: event.call_id.clone(),
                stream: event.stream.clone(),
                chunk: String::new(),
            };
            &sanitized
        }
        _ => &event,
    };
    record_child_display(
        scope,
        ChildDisplayEvent::ToolChunk {
            event: capture_event,
            presentation: presentation_snapshot.as_ref(),
        },
    );
    if let Err(error) = scope
        .event_bus()
        .publish(&topics::TOOL_CALL_OUTPUT_CHUNK, scope, EVENT_SOURCE, None, event)
        .await
    {
        tracing::warn!(
            call_id,
            stream,
            error = %error.diagnostic(),
            "failed to publish tool output chunk event"
        );
    }
}
