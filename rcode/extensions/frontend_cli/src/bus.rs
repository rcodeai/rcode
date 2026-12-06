//! Scoped event subscriptions consumed by the interactive frontend (`CLI-API-03`).

use rcode_core::{
    ConfigReloadFailedEvent, ConfigReloadedEvent, CoreError, CoreResult, EventReceiver, Scope,
    ScopeFilter,
};
use rcode_protocol::topics;
use rcode_protocol::{
    FrontendOutputDisplayEvent, LlmErrorEvent, LlmResponseChunkEvent, LlmResponseCompletedEvent,
    SessionClosedEvent, SessionCreatedEvent, SessionMetadataUpdatedEvent, SessionMeta,
    SubagentCompletedEvent, SubagentSpawnedEvent, ToolCallCompletedEvent, ToolCallStartedEvent,
    ToolOutputChunkEvent, TurnCompletedEvent, TurnStartedEvent,
};
use std::sync::Arc;

/// Domain event delivered to the renderer.
pub(crate) enum BusEvent {
    SessionCreated(Arc<SessionCreatedEvent>),
    SessionClosed(Arc<SessionClosedEvent>),
    SessionMetadataUpdated(SessionMeta),
    TurnStarted(Arc<TurnStartedEvent>),
    TurnCompleted(Arc<TurnCompletedEvent>),
    StatusBarUpdated,
    LlmChunk(Arc<LlmResponseChunkEvent>),
    LlmCompleted(Arc<LlmResponseCompletedEvent>),
    LlmError(Arc<LlmErrorEvent>),
    ToolStarted(Arc<ToolCallStartedEvent>),
    ToolOutput(Arc<ToolOutputChunkEvent>),
    ToolCompleted(Arc<ToolCallCompletedEvent>),
    SubagentSpawned(Arc<SubagentSpawnedEvent>),
    SubagentCompleted(Arc<SubagentCompletedEvent>),
    OutputDisplay(Arc<FrontendOutputDisplayEvent>, String),
    ConfigReloaded(Arc<ConfigReloadedEvent>),
    ConfigReloadFailed(Arc<ConfigReloadFailedEvent>),
}

/// Pre-subscribed receivers for every topic the frontend renders (`CLI-API-01`).
pub(crate) struct EventStreams {
    session_created: EventReceiver<SessionCreatedEvent>,
    session_closed: EventReceiver<SessionClosedEvent>,
    session_metadata_updated: EventReceiver<SessionMetadataUpdatedEvent>,
    turn_started: EventReceiver<TurnStartedEvent>,
    turn_completed: EventReceiver<TurnCompletedEvent>,
    status_bar_updated: EventReceiver<rcode_protocol::StatusBarUpdatedEvent>,
    llm_chunk: EventReceiver<LlmResponseChunkEvent>,
    llm_completed: EventReceiver<LlmResponseCompletedEvent>,
    llm_error: EventReceiver<LlmErrorEvent>,
    tool_started: EventReceiver<ToolCallStartedEvent>,
    tool_output: EventReceiver<ToolOutputChunkEvent>,
    tool_completed: EventReceiver<ToolCallCompletedEvent>,
    subagent_spawned: EventReceiver<SubagentSpawnedEvent>,
    subagent_completed: EventReceiver<SubagentCompletedEvent>,
    output_display: EventReceiver<FrontendOutputDisplayEvent>,
    config_reloaded: EventReceiver<ConfigReloadedEvent>,
    config_reload_failed: EventReceiver<ConfigReloadFailedEvent>,
}

impl EventStreams {
    /// Subscribes to required topics before runtime execution begins (`CLI-API-01`).
    pub(crate) fn subscribe(scope: &Scope) -> CoreResult<Self> {
        let bus = scope.event_bus();
        Ok(Self {
            session_created: bus.subscribe(&topics::SESSION_CREATED, ScopeFilter::All)?,
            session_closed: bus.subscribe(&topics::SESSION_CLOSED, ScopeFilter::All)?,
            turn_started: bus.subscribe(&topics::SESSION_TURN_STARTED, ScopeFilter::All)?,
            session_metadata_updated: bus.subscribe(
                &topics::SESSION_METADATA_UPDATED,
                ScopeFilter::All,
            )?,
            turn_completed: bus.subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)?,
            status_bar_updated: bus.subscribe(&topics::STATUS_BAR_UPDATED, ScopeFilter::All)?,
            llm_chunk: bus.subscribe(&topics::LLM_RESPONSE_CHUNK, ScopeFilter::All)?,
            llm_completed: bus.subscribe(&topics::LLM_RESPONSE_COMPLETED, ScopeFilter::All)?,
            llm_error: bus.subscribe(&topics::LLM_ERROR, ScopeFilter::All)?,
            tool_started: bus.subscribe(&topics::TOOL_CALL_STARTED, ScopeFilter::All)?,
            tool_output: bus.subscribe(&topics::TOOL_CALL_OUTPUT_CHUNK, ScopeFilter::All)?,
            tool_completed: bus.subscribe(&topics::TOOL_CALL_COMPLETED, ScopeFilter::All)?,
            subagent_spawned: bus.subscribe(&topics::AGENT_SUBAGENT_SPAWNED, ScopeFilter::All)?,
            subagent_completed: bus
                .subscribe(&topics::AGENT_SUBAGENT_COMPLETED, ScopeFilter::All)?,
            output_display: bus.subscribe(&topics::FRONTEND_OUTPUT_DISPLAY, ScopeFilter::All)?,
            config_reloaded: bus.subscribe(&rcode_core::TOPIC_CONFIG_RELOADED, ScopeFilter::All)?,
            config_reload_failed: bus
                .subscribe(&rcode_core::TOPIC_CONFIG_RELOAD_FAILED, ScopeFilter::All)?,
        })
    }

    /// Awaits the next event across all subscribed topics.
    ///
    /// Every `recv` is cancellation safe, so the run loop may race this future against input
    /// and cancellation without losing envelopes.
    pub(crate) async fn next(&mut self) -> CoreResult<Option<BusEvent>> {
        tokio::select! {
            biased;
            envelope = self.session_created.recv() => envelope
                .map(|envelope| BusEvent::SessionCreated(envelope.payload))
                .ok_or_else(|| closed("session.created"))
                .map(Some),
            envelope = self.session_closed.recv() => envelope
                .map(|envelope| BusEvent::SessionClosed(envelope.payload))
                .ok_or_else(|| closed("session.closed"))
                .map(Some),
            envelope = self.session_metadata_updated.recv() => envelope
                .map(|envelope| BusEvent::SessionMetadataUpdated(envelope.payload.meta.clone()))
                .ok_or_else(|| closed("session.metadata_updated"))
                .map(Some),
            envelope = self.turn_started.recv() => envelope
                .map(|envelope| BusEvent::TurnStarted(envelope.payload))
                .ok_or_else(|| closed("session.turn.started"))
                .map(Some),
            envelope = self.llm_chunk.recv() => envelope
                .map(|envelope| BusEvent::LlmChunk(envelope.payload))
                .ok_or_else(|| closed("llm.response.chunk"))
                .map(Some),
            envelope = self.llm_completed.recv() => envelope
                .map(|envelope| BusEvent::LlmCompleted(envelope.payload))
                .ok_or_else(|| closed("llm.response.completed"))
                .map(Some),
            envelope = self.llm_error.recv() => envelope
                .map(|envelope| BusEvent::LlmError(envelope.payload))
                .ok_or_else(|| closed("llm.error"))
                .map(Some),
            envelope = self.tool_started.recv() => envelope
                .map(|envelope| BusEvent::ToolStarted(envelope.payload))
                .ok_or_else(|| closed("tool.call.started"))
                .map(Some),
            envelope = self.tool_output.recv() => envelope
                .map(|envelope| BusEvent::ToolOutput(envelope.payload))
                .ok_or_else(|| closed("tool.call.output_chunk"))
                .map(Some),
            envelope = self.tool_completed.recv() => envelope
                .map(|envelope| BusEvent::ToolCompleted(envelope.payload))
                .ok_or_else(|| closed("tool.call.completed"))
                .map(Some),
            envelope = self.subagent_spawned.recv() => envelope
                .map(|envelope| BusEvent::SubagentSpawned(envelope.payload))
                .ok_or_else(|| closed("agent.subagent.spawned"))
                .map(Some),
            envelope = self.subagent_completed.recv() => envelope
                .map(|envelope| BusEvent::SubagentCompleted(envelope.payload))
                .ok_or_else(|| closed("agent.subagent.completed"))
                .map(Some),
            envelope = self.turn_completed.recv() => envelope
                .map(|envelope| BusEvent::TurnCompleted(envelope.payload))
                .ok_or_else(|| closed("session.turn.completed"))
                .map(Some),
            envelope = self.status_bar_updated.recv() => envelope
                .map(|_| BusEvent::StatusBarUpdated)
                .ok_or_else(|| closed("status_bar.updated"))
                .map(Some),
            envelope = self.output_display.recv() => envelope
                .map(|envelope| BusEvent::OutputDisplay(envelope.payload, envelope.source))
                .ok_or_else(|| closed("frontend.output.display"))
                .map(Some),
            envelope = self.config_reloaded.recv() => envelope
                .map(|envelope| BusEvent::ConfigReloaded(envelope.payload))
                .ok_or_else(|| closed("config.reloaded"))
                .map(Some),
            envelope = self.config_reload_failed.recv() => envelope
                .map(|envelope| BusEvent::ConfigReloadFailed(envelope.payload))
                .ok_or_else(|| closed("config.reload.failed"))
                .map(Some),
        }
    }
}

fn closed(topic: &str) -> CoreError {
    CoreError::External {
        extension: crate::EXTENSION_NAME.to_string(),
        message: format!("event subscription for '{topic}' closed unexpectedly"),
    }
}
