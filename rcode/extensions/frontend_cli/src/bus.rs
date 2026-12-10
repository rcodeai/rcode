//! Scoped event subscriptions consumed by the interactive frontend (`CLI-API-03`).

use rcode_core::{
    ConfigReloadFailedEvent, ConfigReloadedEvent, CoreError, CoreResult, DeliveryMode,
    EventReceiver, EventTopic, Scope, ScopeFilter, ScopeId,
};
#[cfg(feature = "tui")]
use rcode_core::EventEnvelope;
use rcode_protocol::topics;
use rcode_protocol::{
    FrontendOutputDisplayEvent, LlmErrorEvent, LlmResponseChunkEvent, LlmResponseCompletedEvent,
    SessionClosedEvent, SessionCreatedEvent, SessionMetadataUpdatedEvent, SessionMeta,
    StatusBarUpdatedEvent, SubagentCompletedEvent, SubagentSpawnedEvent, ToolCallCompletedEvent,
    ToolCallStartedEvent, ToolOutputChunkEvent, TurnCompletedEvent, TurnStartedEvent,
};
#[cfg(feature = "tui")]
use rcode_protocol::LlmThinkingChunkEvent;
use std::sync::Arc;

const SESSION_GENERATION_FENCE: EventTopic<()> =
    EventTopic::new("frontend_cli.internal.session_generation_fence", DeliveryMode::Reliable);

pub(crate) async fn session_generation_fence(scope: &Scope) -> CoreResult<u64> {
    scope
        .event_bus()
        .publish(&SESSION_GENERATION_FENCE, scope, "frontend_cli", None, ())
        .await
}

pub(crate) struct SequencedBusEvent {
    pub(crate) id: u64,
    pub(crate) event: BusEvent,
}

/// Domain event delivered to the renderer.
pub(crate) enum BusEvent {
    SessionCreated(Arc<SessionCreatedEvent>),
    SessionClosed(Arc<SessionClosedEvent>),
    SessionMetadataUpdated(SessionMeta),
    TurnStarted(Arc<TurnStartedEvent>),
    TurnCompleted(Arc<TurnCompletedEvent>),
    StatusBarUpdated {
        payload: Arc<StatusBarUpdatedEvent>,
        scope_id: ScopeId,
    },
    LlmChunk(Arc<LlmResponseChunkEvent>),
    /// Provider-supplied thinking fragment; TUI-only and never answer text (`CLI-API-07`).
    #[cfg(feature = "tui")]
    LlmThinking(Arc<LlmThinkingChunkEvent>),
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

impl BusEvent {
    /// Identifies queued session-scoped updates that must not revive deleted transcripts.
    pub(crate) fn session_update_id(&self) -> Option<&rcode_protocol::SessionId> {
        match self {
            Self::SessionMetadataUpdated(meta) => Some(&meta.session_id),
            Self::TurnStarted(event) => Some(&event.session_id),
            Self::TurnCompleted(event) => Some(&event.session_id),
            Self::LlmChunk(event) => Some(&event.session_id),
            #[cfg(feature = "tui")]
            Self::LlmThinking(event) => Some(&event.session_id),
            Self::LlmCompleted(event) => Some(&event.session_id),
            Self::LlmError(event) => Some(&event.session_id),
            Self::ToolStarted(event) => Some(&event.session_id),
            Self::ToolOutput(event) => Some(&event.session_id),
            Self::ToolCompleted(event) => Some(&event.session_id),
            Self::SubagentSpawned(event) => Some(&event.session_id),
            Self::SubagentCompleted(event) => Some(&event.session_id),
            Self::OutputDisplay(event, _) => event.session_id.as_ref(),
            Self::SessionCreated(event) => Some(&event.meta.session_id),
            Self::SessionClosed(event) => Some(&event.session_id),
            Self::StatusBarUpdated { .. } | Self::ConfigReloaded(_) | Self::ConfigReloadFailed(_) => None,
        }
    }
}

/// Transcript topic whose relative delivery order is visible to the user.
#[cfg(feature = "tui")]
#[derive(Clone, Copy)]
enum TranscriptSlot {
    Chunk,
    Completed,
    Thinking,
    TurnStarted,
    TurnCompleted,
}

/// Classifies the events that must reach the renderer in `EventBus` envelope-id order.
#[cfg(feature = "tui")]
fn transcript_slot(event: &BusEvent) -> Option<TranscriptSlot> {
    match event {
        BusEvent::LlmChunk(_) => Some(TranscriptSlot::Chunk),
        BusEvent::LlmCompleted(_) => Some(TranscriptSlot::Completed),
        BusEvent::LlmThinking(_) => Some(TranscriptSlot::Thinking),
        BusEvent::TurnStarted(_) => Some(TranscriptSlot::TurnStarted),
        BusEvent::TurnCompleted(_) => Some(TranscriptSlot::TurnCompleted),
        _ => None,
    }
}

/// Ready transcript heads lost to a biased poll, retained for the next delivery.
///
/// At most one head is kept per topic. Each topic is FIFO, so the smallest retained head is the
/// next published transcript event; five retained heads bound the buffer regardless of backlog.
/// `turn_completed` is acquired only through its own select branch so queued tool and subagent
/// events keep their previous priority (`CTR-EVT-02`).
#[cfg(feature = "tui")]
#[derive(Default)]
struct TranscriptHeads {
    chunk: Option<(u64, BusEvent)>,
    completed: Option<(u64, BusEvent)>,
    thinking: Option<(u64, BusEvent)>,
    turn_started: Option<(u64, BusEvent)>,
    turn_completed: Option<(u64, BusEvent)>,
}

#[cfg(feature = "tui")]
impl TranscriptHeads {
    fn is_empty(&self) -> bool {
        self.chunk.is_none()
            && self.completed.is_none()
            && self.thinking.is_none()
            && self.turn_started.is_none()
            && self.turn_completed.is_none()
    }

    /// Stores one ready head; the blocking select only runs with no retained heads, so it is free.
    fn acquire(&mut self, slot: TranscriptSlot, id: u64, event: BusEvent) {
        let target = match slot {
            TranscriptSlot::Chunk => &mut self.chunk,
            TranscriptSlot::Completed => &mut self.completed,
            TranscriptSlot::Thinking => &mut self.thinking,
            TranscriptSlot::TurnStarted => &mut self.turn_started,
            TranscriptSlot::TurnCompleted => &mut self.turn_completed,
        };
        debug_assert!(target.is_none(), "transcript head slot is acquired twice");
        *target = Some((id, event));
    }

    /// Removes and returns the retained head with the smallest envelope id.
    fn pop_min(&mut self) -> Option<SequencedBusEvent> {
        let (id, slot) = self.earliest()?;
        let head = match slot {
            TranscriptSlot::Chunk => self.chunk.take(),
            TranscriptSlot::Completed => self.completed.take(),
            TranscriptSlot::Thinking => self.thinking.take(),
            TranscriptSlot::TurnStarted => self.turn_started.take(),
            TranscriptSlot::TurnCompleted => self.turn_completed.take(),
        };
        head.map(|(_, event)| SequencedBusEvent { id, event })
    }

    fn earliest(&self) -> Option<(u64, TranscriptSlot)> {
        [
            (TranscriptSlot::Chunk, self.chunk.as_ref()),
            (TranscriptSlot::Completed, self.completed.as_ref()),
            (TranscriptSlot::Thinking, self.thinking.as_ref()),
            (TranscriptSlot::TurnStarted, self.turn_started.as_ref()),
            (TranscriptSlot::TurnCompleted, self.turn_completed.as_ref()),
        ]
        .into_iter()
        .filter_map(|(slot, head)| head.map(|head| (head.0, slot)))
        .min_by_key(|entry| entry.0)
    }
}

/// Pre-subscribed receivers for every non-thinking topic the frontend renders.
struct DomainStreams {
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

/// Pre-subscribed receivers for every topic the frontend renders (`CLI-API-01`).
pub(crate) struct EventStreams {
    domain: DomainStreams,
    #[cfg(feature = "tui")]
    llm_thinking: EventReceiver<LlmThinkingChunkEvent>,
    #[cfg(feature = "tui")]
    heads: TranscriptHeads,
}

impl EventStreams {
    /// Subscribes to required topics before runtime execution begins (`CLI-API-01`).
    pub(crate) fn subscribe(scope: &Scope) -> CoreResult<Self> {
        #[cfg(feature = "tui")]
        let llm_thinking = scope
            .event_bus()
            .subscribe(&topics::LLM_THINKING_CHUNK, ScopeFilter::All)?;
        Ok(Self {
            domain: DomainStreams::subscribe(scope)?,
            #[cfg(feature = "tui")]
            llm_thinking,
            #[cfg(feature = "tui")]
            heads: TranscriptHeads::default(),
        })
    }

    /// Awaits the next event across all subscribed topics.
    ///
    /// Every `recv` is cancellation safe, so the run loop may race this future against input
    /// and cancellation without losing envelopes.
    #[cfg(not(feature = "tui"))]
    pub(crate) async fn next(&mut self) -> CoreResult<Option<SequencedBusEvent>> {
        self.domain.next().await.map(|(id, event)| Some(SequencedBusEvent { id, event }))
    }

    /// Awaits the next event including TUI-only thinking chunks.
    ///
    /// Ready transcript events (answer chunks, answer completions, thinking fragments, turn
    /// starts, and turn completions) are delivered in `EventBus` envelope-id order: every topic
    /// contributes at most one retained head, and because each topic is FIFO the smallest head is
    /// the next transcript event published. Losing heads are retained instead of dropped, so a
    /// biased poll cannot hoist thinking ahead of an earlier answer chunk (`CTR-EVT-02`).
    ///
    /// Turn starts join the order so a turn's answer bookkeeping is reset before that turn's
    /// chunks are rendered. Turn completions join it through their own branch, which keeps the
    /// existing tool/subagent priority while ensuring a final event never jumps an already ready
    /// same-turn chunk. Other lifecycle, config, and tool topics keep their previous priority;
    /// events not yet ready carry no ordering promise.
    #[cfg(feature = "tui")]
    pub(crate) async fn next(&mut self) -> CoreResult<Option<SequencedBusEvent>> {
        if !self.heads.is_empty() {
            self.fill_heads().await;
            let event = self.heads.pop_min().expect("a retained transcript head is queued");
            return Ok(Some(event));
        }
        let (id, event) = tokio::select! {
            biased;
            envelope = self.llm_thinking.recv() => {
                let envelope = envelope.ok_or_else(|| closed("llm.thinking.chunk"))?;
                (envelope.id, BusEvent::LlmThinking(envelope.payload))
            }
            next = self.domain.next() => next?,
        };
        let Some(slot) = transcript_slot(&event) else {
            return Ok(Some(SequencedBusEvent { id, event }));
        };
        self.heads.acquire(slot, id, event);
        self.fill_heads().await;
        Ok(Some(self.heads.pop_min().expect("an acquired transcript head is queued")))
    }

    /// Retains the oldest ready envelope of each fillable transcript topic.
    ///
    /// `turn_completed` is deliberately excluded: acquiring it here would let a completion that
    /// lost to an earlier tool/subagent branch jump that queued event (`CLI-API-03`).
    #[cfg(feature = "tui")]
    async fn fill_heads(&mut self) {
        if self.heads.chunk.is_none() {
            if let Some(envelope) = try_recv(&mut self.domain.llm_chunk).await {
                self.heads.chunk = Some((envelope.id, BusEvent::LlmChunk(envelope.payload)));
            }
        }
        if self.heads.completed.is_none() {
            if let Some(envelope) = try_recv(&mut self.domain.llm_completed).await {
                self.heads.completed =
                    Some((envelope.id, BusEvent::LlmCompleted(envelope.payload)));
            }
        }
        if self.heads.turn_started.is_none() {
            if let Some(envelope) = try_recv(&mut self.domain.turn_started).await {
                self.heads.turn_started =
                    Some((envelope.id, BusEvent::TurnStarted(envelope.payload)));
            }
        }
        if self.heads.thinking.is_none() {
            if let Some(envelope) = try_recv(&mut self.llm_thinking).await {
                self.heads.thinking =
                    Some((envelope.id, BusEvent::LlmThinking(envelope.payload)));
            }
        }
    }
}

impl DomainStreams {
    /// Subscribes to required non-thinking topics (`CLI-API-01`).
    fn subscribe(scope: &Scope) -> CoreResult<Self> {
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

    /// Awaits the next event across all subscribed topics, paired with its envelope id.
    ///
    /// The id lets TUI callers merge ready transcript events in `EventBus` order (`CTR-EVT-02`).
    /// Every `recv` is cancellation safe, so the run loop may race this future against input
    /// and cancellation without losing envelopes.
    async fn next(&mut self) -> CoreResult<(u64, BusEvent)> {
        tokio::select! {
            biased;
            envelope = self.session_created.recv() => envelope
                .map(|envelope| (envelope.id, BusEvent::SessionCreated(envelope.payload)))
                .ok_or_else(|| closed("session.created")),
            envelope = self.session_closed.recv() => envelope
                .map(|envelope| (envelope.id, BusEvent::SessionClosed(envelope.payload)))
                .ok_or_else(|| closed("session.closed")),
            envelope = self.session_metadata_updated.recv() => envelope
                .map(|envelope| {
                    (envelope.id, BusEvent::SessionMetadataUpdated(envelope.payload.meta.clone()))
                })
                .ok_or_else(|| closed("session.metadata_updated")),
            envelope = self.turn_started.recv() => envelope
                .map(|envelope| (envelope.id, BusEvent::TurnStarted(envelope.payload)))
                .ok_or_else(|| closed("session.turn.started")),
            envelope = self.llm_chunk.recv() => envelope
                .map(|envelope| (envelope.id, BusEvent::LlmChunk(envelope.payload)))
                .ok_or_else(|| closed("llm.response.chunk")),
            envelope = self.llm_completed.recv() => envelope
                .map(|envelope| (envelope.id, BusEvent::LlmCompleted(envelope.payload)))
                .ok_or_else(|| closed("llm.response.completed")),
            envelope = self.llm_error.recv() => envelope
                .map(|envelope| (envelope.id, BusEvent::LlmError(envelope.payload)))
                .ok_or_else(|| closed("llm.error")),
            envelope = self.tool_started.recv() => envelope
                .map(|envelope| (envelope.id, BusEvent::ToolStarted(envelope.payload)))
                .ok_or_else(|| closed("tool.call.started")),
            envelope = self.tool_output.recv() => envelope
                .map(|envelope| (envelope.id, BusEvent::ToolOutput(envelope.payload)))
                .ok_or_else(|| closed("tool.call.output_chunk")),
            envelope = self.tool_completed.recv() => envelope
                .map(|envelope| (envelope.id, BusEvent::ToolCompleted(envelope.payload)))
                .ok_or_else(|| closed("tool.call.completed")),
            envelope = self.subagent_spawned.recv() => envelope
                .map(|envelope| (envelope.id, BusEvent::SubagentSpawned(envelope.payload)))
                .ok_or_else(|| closed("agent.subagent.spawned")),
            envelope = self.subagent_completed.recv() => envelope
                .map(|envelope| (envelope.id, BusEvent::SubagentCompleted(envelope.payload)))
                .ok_or_else(|| closed("agent.subagent.completed")),
            envelope = self.turn_completed.recv() => envelope
                .map(|envelope| (envelope.id, BusEvent::TurnCompleted(envelope.payload)))
                .ok_or_else(|| closed("session.turn.completed")),
            envelope = self.status_bar_updated.recv() => envelope
                .map(|envelope| {
                    (
                        envelope.id,
                        BusEvent::StatusBarUpdated {
                            payload: envelope.payload,
                            scope_id: envelope.scope_id,
                        },
                    )
                })
                .ok_or_else(|| closed("status_bar.updated")),
            envelope = self.output_display.recv() => envelope
                .map(|envelope| {
                    (envelope.id, BusEvent::OutputDisplay(envelope.payload, envelope.source))
                })
                .ok_or_else(|| closed("frontend.output.display")),
            envelope = self.config_reloaded.recv() => envelope
                .map(|envelope| (envelope.id, BusEvent::ConfigReloaded(envelope.payload)))
                .ok_or_else(|| closed("config.reloaded")),
            envelope = self.config_reload_failed.recv() => envelope
                .map(|envelope| (envelope.id, BusEvent::ConfigReloadFailed(envelope.payload)))
                .ok_or_else(|| closed("config.reload.failed")),
        }
    }
}

/// Polls one subscription once: a queued envelope wins over the immediately ready fallback, so a
/// ready head is retained without blocking or dropping it (`CTR-EVT-02`).
#[cfg(feature = "tui")]
async fn try_recv<T: Send + Sync + 'static>(
    receiver: &mut EventReceiver<T>,
) -> Option<EventEnvelope<T>> {
    tokio::select! {
        biased;
        envelope = receiver.recv() => envelope,
        _ = std::future::ready(()) => None,
    }
}

fn closed(topic: &str) -> CoreError {
    CoreError::External {
        extension: crate::EXTENSION_NAME.to_string(),
        message: format!("event subscription for '{topic}' closed unexpectedly"),
    }
}

#[cfg(all(test, feature = "tui"))]
mod tests {
    use super::*;
    use rcode_core::{ConfigDocument, EventTopic};
    use rcode_protocol::topics;
    use rcode_protocol::{
        AgentId, DialogMessage, FinishReason, LlmResponseChunkEvent, LlmResponseCompletedEvent,
        SessionId, TokenUsage, ToolOutputChunkEvent, TurnCompletionStatus, TurnId,
        TurnStartedEvent,
    };

    fn session() -> SessionId {
        SessionId::new("session-1")
    }

    fn agent() -> AgentId {
        AgentId::new("agent-1")
    }

    fn turn() -> TurnId {
        TurnId::new("turn-1")
    }

    fn thinking(delta: &str) -> LlmThinkingChunkEvent {
        LlmThinkingChunkEvent {
            session_id: session(),
            agent_id: agent(),
            turn_id: turn(),
            delta: delta.to_string(),
        }
    }

    fn chunk(delta: &str) -> LlmResponseChunkEvent {
        LlmResponseChunkEvent {
            session_id: session(),
            agent_id: agent(),
            turn_id: turn(),
            delta: delta.to_string(),
        }
    }

    fn completed() -> LlmResponseCompletedEvent {
        LlmResponseCompletedEvent {
            session_id: session(),
            agent_id: agent(),
            turn_id: turn(),
            message: DialogMessage::assistant("X", Vec::new(), 0),
            finish_reason: FinishReason::Stop,
            usage: TokenUsage::default(),
        }
    }

    fn started() -> TurnStartedEvent {
        TurnStartedEvent {
            session_id: session(),
            agent_id: agent(),
            turn_id: turn(),
            config_version: 1,
        }
    }

    fn turn_completed() -> TurnCompletedEvent {
        TurnCompletedEvent {
            session_id: session(),
            agent_id: agent(),
            turn_id: turn(),
            status: TurnCompletionStatus::Completed,
            final_content: Some("X".to_string()),
            error: None,
            total_usage: TokenUsage::default(),
            turn_metrics: None,
        }
    }

    fn tool_output() -> ToolOutputChunkEvent {
        ToolOutputChunkEvent {
            session_id: session(),
            agent_id: agent(),
            turn_id: turn(),
            call_id: "call-1".to_string(),
            stream: "stdout".to_string(),
            chunk: "out".to_string(),
        }
    }

    async fn publish<T: Send + Sync + 'static>(
        scope: &Scope,
        topic: &EventTopic<T>,
        payload: T,
    ) {
        scope
            .event_bus()
            .publish(topic, scope, "bus-test", None, payload)
            .await
            .expect("event publishes");
    }
    #[tokio::test]
    async fn status_update_preserves_payload_and_publishing_scope() {
        let (scope, mut events) = streams();
        let payload = StatusBarUpdatedEvent {
            session_id: None,
            key: Some("live_session_count".to_string()),
        };
        publish(&scope, &topics::STATUS_BAR_UPDATED, payload.clone()).await;
        let received = events.next().await.expect("stream is open")
            .expect("status update is delivered");
        match received.event {
            BusEvent::StatusBarUpdated {
                payload: received,
                scope_id,
            } => {
                assert_eq!(*received, payload);
                assert_eq!(scope_id, scope.id());
            }
            _ => panic!("status update preserves its event type"),
        }
    }

    fn label(event: BusEvent) -> String {
        match event {
            BusEvent::LlmThinking(event) => format!("thinking:{}", event.delta),
            BusEvent::LlmChunk(event) => format!("chunk:{}", event.delta),
            BusEvent::LlmCompleted(_) => "completed".to_string(),
            BusEvent::TurnStarted(_) => "turn.started".to_string(),
            BusEvent::TurnCompleted(_) => "turn.completed".to_string(),
            BusEvent::ToolOutput(event) => format!("tool:{}", event.chunk),
            _ => "unexpected".to_string(),
        }
    }

    async fn take(events: &mut EventStreams, count: usize) -> Vec<String> {
        let mut labels = Vec::with_capacity(count);
        for _ in 0..count {
            labels.push(label(
                events.next().await.expect("stream is open").expect("an event").event,
            ));
        }
        labels
    }

    fn streams() -> (Scope, EventStreams) {
        let scope = Scope::new_root(ConfigDocument::new());
        let events = EventStreams::subscribe(&scope).expect("streams subscribe");
        (scope, events)
    }

    /// The gate repro: thinking `A`, answer `X`, thinking `B` queued before the first poll must
    /// arrive as `A`, `X`, `B` even though the biased select would drain thinking first.
    #[tokio::test]
    async fn ready_transcript_events_merge_by_envelope_id() {
        let (scope, mut events) = streams();
        publish(&scope, &topics::LLM_THINKING_CHUNK, thinking("A")).await;
        publish(&scope, &topics::LLM_RESPONSE_CHUNK, chunk("X")).await;
        publish(&scope, &topics::LLM_THINKING_CHUNK, thinking("B")).await;
        publish(&scope, &topics::LLM_RESPONSE_COMPLETED, completed()).await;

        assert_eq!(
            take(&mut events, 4).await,
            vec![
                "thinking:A".to_string(),
                "chunk:X".to_string(),
                "thinking:B".to_string(),
                "completed".to_string(),
            ]
        );
    }

    /// A ready turn start must precede its own chunks so answer bookkeeping resets first.
    #[tokio::test]
    async fn turn_start_precedes_a_ready_same_turn_chunk() {
        let (scope, mut events) = streams();
        publish(&scope, &topics::SESSION_TURN_STARTED, started()).await;
        publish(&scope, &topics::LLM_THINKING_CHUNK, thinking("A")).await;
        publish(&scope, &topics::LLM_RESPONSE_CHUNK, chunk("X")).await;

        assert_eq!(
            take(&mut events, 3).await,
            vec![
                "turn.started".to_string(),
                "thinking:A".to_string(),
                "chunk:X".to_string(),
            ]
        );
    }

    /// A queued answer chunk keeps its place ahead of the turn's final completion.
    #[tokio::test]
    async fn turn_completion_stays_behind_a_ready_same_turn_chunk() {
        let (scope, mut events) = streams();
        publish(&scope, &topics::LLM_RESPONSE_CHUNK, chunk("X")).await;
        publish(&scope, &topics::SESSION_TURN_COMPLETED, turn_completed()).await;

        assert_eq!(
            take(&mut events, 2).await,
            vec!["chunk:X".to_string(), "turn.completed".to_string()]
        );
    }

    /// Tool events keep their previous priority over turn completion (`CLI-API-03`).
    #[tokio::test]
    async fn queued_tool_output_keeps_priority_over_turn_completion() {
        let (scope, mut events) = streams();
        publish(&scope, &topics::TOOL_CALL_OUTPUT_CHUNK, tool_output()).await;
        publish(&scope, &topics::SESSION_TURN_COMPLETED, turn_completed()).await;

        assert_eq!(
            take(&mut events, 2).await,
            vec!["tool:out".to_string(), "turn.completed".to_string()]
        );
    }
}
