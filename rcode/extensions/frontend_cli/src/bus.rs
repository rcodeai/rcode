//! Scoped event subscriptions consumed by the interactive frontend (`CLI-API-03`).

use rcode_core::{
    ConfigReloadFailedEvent, ConfigReloadedEvent, CoreError, CoreResult, DeliveryMode,
    EventEnvelope, EventReceiver, EventTopic, Scope, ScopeFilter, ScopeId,
};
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
use std::collections::VecDeque;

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
    pub(crate) scope_id: ScopeId,
    pub(crate) scope_lineage: Arc<[ScopeId]>,
    pub(crate) event: BusEvent,
    pub(crate) transcript_snapshot_lagged: bool,
}

fn sequence_event<T: Send + Sync + 'static>(
    envelope: EventEnvelope<T>,
    make_event: impl FnOnce(Arc<T>, ScopeId, String) -> BusEvent,
) -> SequencedBusEvent {
    let id = envelope.id;
    let scope_id = envelope.scope_id;
    let scope_lineage = envelope.scope_lineage;
    let event = make_event(envelope.payload, scope_id, envelope.source);
    SequencedBusEvent {
        id,
        scope_id,
        scope_lineage,
        event,
        transcript_snapshot_lagged: false,
    }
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
    chunk: Option<SequencedBusEvent>,
    completed: Option<SequencedBusEvent>,
    thinking: Option<SequencedBusEvent>,
    turn_started: Option<SequencedBusEvent>,
    turn_completed: Option<SequencedBusEvent>,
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
    fn acquire(&mut self, slot: TranscriptSlot, event: SequencedBusEvent) {
        let target = match slot {
            TranscriptSlot::Chunk => &mut self.chunk,
            TranscriptSlot::Completed => &mut self.completed,
            TranscriptSlot::Thinking => &mut self.thinking,
            TranscriptSlot::TurnStarted => &mut self.turn_started,
            TranscriptSlot::TurnCompleted => &mut self.turn_completed,
        };
        debug_assert!(target.is_none(), "transcript head slot is acquired twice");
        *target = Some(event);
    }

    /// Removes and returns the retained head with the smallest envelope id.
    fn pop_min(&mut self) -> Option<SequencedBusEvent> {
        let (_, slot) = self.earliest()?;
        match slot {
            TranscriptSlot::Chunk => self.chunk.take(),
            TranscriptSlot::Completed => self.completed.take(),
            TranscriptSlot::Thinking => self.thinking.take(),
            TranscriptSlot::TurnStarted => self.turn_started.take(),
            TranscriptSlot::TurnCompleted => self.turn_completed.take(),
        }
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
        .filter_map(|(slot, head)| head.map(|head| (head.id, slot)))
        .min_by_key(|entry| entry.0)
    }
}

#[derive(Default)]
struct StagedAnswerEvents {
    chunks: VecDeque<SequencedBusEvent>,
    completed: VecDeque<SequencedBusEvent>,
    #[cfg(feature = "tui")]
    thinking: VecDeque<SequencedBusEvent>,
}

impl StagedAnswerEvents {
    fn is_empty(&self) -> bool {
        self.chunks.is_empty()
            && self.completed.is_empty()
            && {
                #[cfg(feature = "tui")]
                {
                    self.thinking.is_empty()
                }
                #[cfg(not(feature = "tui"))]
                {
                    true
                }
            }
    }

    #[cfg(feature = "tui")]
    fn fill_heads(&mut self, heads: &mut TranscriptHeads) {
        if heads.chunk.is_none() {
            heads.chunk = self.chunks.pop_front();
        }
        if heads.completed.is_none() {
            heads.completed = self.completed.pop_front();
        }
        if heads.thinking.is_none() {
            heads.thinking = self.thinking.pop_front();
        }
    }
}

fn is_child_answer_event(
    event: &SequencedBusEvent,
    session_id: &rcode_protocol::SessionId,
    child_agent_id: &rcode_protocol::AgentId,
    child_scope: ScopeId,
) -> bool {
    let identity_matches = match &event.event {
        BusEvent::LlmChunk(payload) => {
            &payload.session_id == session_id && &payload.agent_id == child_agent_id
        }
        BusEvent::LlmCompleted(payload) => {
            &payload.session_id == session_id && &payload.agent_id == child_agent_id
        }
        #[cfg(feature = "tui")]
        BusEvent::LlmThinking(payload) => {
            &payload.session_id == session_id && &payload.agent_id == child_agent_id
        }
        _ => false,
    };
    identity_matches
        && event.scope_lineage.last().copied() == Some(event.scope_id)
        && event.scope_lineage.iter().rev().nth(1).copied() == Some(child_scope)
}

fn partition_child_answer_events(
    events: &mut VecDeque<SequencedBusEvent>,
    session_id: &rcode_protocol::SessionId,
    child_agent_id: &rcode_protocol::AgentId,
    child_scope: ScopeId,
    matching: &mut Vec<SequencedBusEvent>,
) {
    let mut unrelated = VecDeque::with_capacity(events.len());
    while let Some(event) = events.pop_front() {
        if is_child_answer_event(&event, session_id, child_agent_id, child_scope) {
            matching.push(event);
        } else {
            unrelated.push_back(event);
        }
    }
    *events = unrelated;
}

fn is_scoped_child_terminal(event: &SequencedBusEvent) -> bool {
    matches!(&event.event, BusEvent::SubagentCompleted(_))
        && event.scope_lineage.last().copied() == Some(event.scope_id)
        && event.scope_lineage.len() >= 2
}

fn terminal_snapshot_lagged<T: Send + Sync + 'static>(
    receiver: &EventReceiver<T>,
    lagged_before: u64,
    snapshot: &Option<Vec<EventEnvelope<T>>>,
) -> bool {
    receiver.lagged_count() > lagged_before || snapshot.is_none()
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
    pending_child_terminal: Option<SequencedBusEvent>,
    child_answer_prefix: VecDeque<SequencedBusEvent>,
    staged_child_answers: StagedAnswerEvents,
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
            pending_child_terminal: None,
            child_answer_prefix: VecDeque::new(),
            staged_child_answers: StagedAnswerEvents::default(),
        })
    }

    /// Awaits the next event across all subscribed topics.
    ///
    /// Every `recv` is cancellation safe, so the run loop may race this future against input
    /// and cancellation without losing envelopes.
    #[cfg(not(feature = "tui"))]
    pub(crate) async fn next(&mut self) -> CoreResult<Option<SequencedBusEvent>> {
        loop {
            if let Some(event) = self.next_pending_child_delivery() {
                return Ok(Some(event));
            }
            let event = self
                .domain
                .next(
                    &mut self.staged_child_answers.chunks,
                    &mut self.staged_child_answers.completed,
                )
                .await?;
            if is_scoped_child_terminal(&event) {
                self.stage_child_terminal(event);
                continue;
            }
            return Ok(Some(event));
        }
    }

    /// Awaits the next event including TUI-only thinking chunks.
    ///
    /// Ready transcript heads retain the existing per-topic ready-head priority. A scoped child
    /// terminal takes one bounded observer snapshot before it is delivered; only that child's
    /// surviving earlier answer stream is pulled ahead of the terminal. Unrelated snapshot items
    /// remain staged per topic until after the terminal, and are served before another terminal
    /// can add a second batch.
    #[cfg(feature = "tui")]
    pub(crate) async fn next(&mut self) -> CoreResult<Option<SequencedBusEvent>> {
        loop {
            if let Some(event) = self.next_pending_child_delivery() {
                return Ok(Some(event));
            }
            if !self.heads.is_empty() {
                self.staged_child_answers.fill_heads(&mut self.heads);
                self.fill_heads().await;
                return Ok(Some(self.heads.pop_min().expect("a retained transcript head is queued")));
            }
            if let Some(thinking) = self.staged_child_answers.thinking.pop_front() {
                self.heads.acquire(TranscriptSlot::Thinking, thinking);
                self.staged_child_answers.fill_heads(&mut self.heads);
                self.fill_heads().await;
                return Ok(Some(self.heads.pop_min().expect("a staged transcript head is queued")));
            }
            let sequenced = tokio::select! {
                biased;
                envelope = self.llm_thinking.recv() => {
                    let envelope = envelope.ok_or_else(|| closed("llm.thinking.chunk"))?;
                    sequence_event(envelope, |payload, _, _| BusEvent::LlmThinking(payload))
                }
                next = self.domain.next(
                    &mut self.staged_child_answers.chunks,
                    &mut self.staged_child_answers.completed,
                ) => next?,
            };
            if is_scoped_child_terminal(&sequenced) {
                self.stage_child_terminal(sequenced);
                continue;
            }
            let Some(slot) = transcript_slot(&sequenced.event) else {
                return Ok(Some(sequenced));
            };
            self.heads.acquire(slot, sequenced);
            self.staged_child_answers.fill_heads(&mut self.heads);
            self.fill_heads().await;
            return Ok(Some(self.heads.pop_min().expect("an acquired transcript head is queued")));
        }
    }
    fn next_pending_child_delivery(&mut self) -> Option<SequencedBusEvent> {
        self.child_answer_prefix
            .pop_front()
            .or_else(|| self.pending_child_terminal.take())
    }

    /// Commits snapshots into bounded local ownership without an await/cancellation point.
    fn stage_child_terminal(&mut self, mut terminal: SequencedBusEvent) {
        debug_assert!(self.pending_child_terminal.is_none());
        debug_assert!(self.child_answer_prefix.is_empty());
        debug_assert!(self.staged_child_answers.is_empty());
        let BusEvent::SubagentCompleted(payload) = &terminal.event else {
            unreachable!("only subagent terminal events are staged");
        };
        let session_id = payload.session_id.clone();
        let child_agent_id = payload.child_agent_id.clone();
        let child_scope = terminal.scope_id;

        #[cfg(feature = "tui")]
        {
            if let Some(head) = self.heads.chunk.take() {
                self.staged_child_answers.chunks.push_back(head);
            }
            if let Some(head) = self.heads.completed.take() {
                self.staged_child_answers.completed.push_back(head);
            }
            if let Some(head) = self.heads.thinking.take() {
                self.staged_child_answers.thinking.push_back(head);
            }
        }

        let chunk_lagged_before = self.domain.llm_chunk.lagged_count();
        let completed_lagged_before = self.domain.llm_completed.lagged_count();
        #[cfg(feature = "tui")]
        let thinking_lagged_before = self.llm_thinking.lagged_count();
        let chunks = self.domain.llm_chunk.drain_observer_snapshot();
        let completions = self.domain.llm_completed.drain_observer_snapshot();
        #[cfg(feature = "tui")]
        let thinking = self.llm_thinking.drain_observer_snapshot();
        let incomplete = terminal_snapshot_lagged(
            &self.domain.llm_chunk,
            chunk_lagged_before,
            &chunks,
        ) || terminal_snapshot_lagged(
            &self.domain.llm_completed,
            completed_lagged_before,
            &completions,
        );
        #[cfg(feature = "tui")]
        let incomplete = incomplete
            || terminal_snapshot_lagged(
                &self.llm_thinking,
                thinking_lagged_before,
                &thinking,
            );
        for envelope in chunks.unwrap_or_default() {
            self.staged_child_answers
                .chunks
                .push_back(sequence_event(envelope, |payload, _, _| BusEvent::LlmChunk(payload)));
        }
        for envelope in completions.unwrap_or_default() {
            self.staged_child_answers.completed.push_back(sequence_event(
                envelope,
                |payload, _, _| BusEvent::LlmCompleted(payload),
            ));
        }
        #[cfg(feature = "tui")]
        for envelope in thinking.unwrap_or_default() {
            self.staged_child_answers.thinking.push_back(sequence_event(
                envelope,
                |payload, _, _| BusEvent::LlmThinking(payload),
            ));
        }

        let mut child_prefix = Vec::new();
        partition_child_answer_events(
            &mut self.staged_child_answers.chunks,
            &session_id,
            &child_agent_id,
            child_scope,
            &mut child_prefix,
        );
        partition_child_answer_events(
            &mut self.staged_child_answers.completed,
            &session_id,
            &child_agent_id,
            child_scope,
            &mut child_prefix,
        );
        #[cfg(feature = "tui")]
        partition_child_answer_events(
            &mut self.staged_child_answers.thinking,
            &session_id,
            &child_agent_id,
            child_scope,
            &mut child_prefix,
        );
        child_prefix.sort_by_key(|event| event.id);
        self.child_answer_prefix.extend(child_prefix);
        terminal.transcript_snapshot_lagged = incomplete;
        self.pending_child_terminal = Some(terminal);
    }

    /// Retains the oldest ready envelope of each fillable transcript topic.
    ///
    /// `turn_completed` is deliberately excluded: acquiring it here would let a completion that
    /// lost to an earlier tool/subagent branch jump that queued event (`CLI-API-03`).
    #[cfg(feature = "tui")]
    async fn fill_heads(&mut self) {
        if self.heads.chunk.is_none() {
            if let Some(envelope) = try_recv(&mut self.domain.llm_chunk).await {
                self.heads.chunk =
                    Some(sequence_event(envelope, |payload, _, _| BusEvent::LlmChunk(payload)));
            }
        }
        if self.heads.completed.is_none() {
            if let Some(envelope) = try_recv(&mut self.domain.llm_completed).await {
                self.heads.completed =
                    Some(sequence_event(envelope, |payload, _, _| BusEvent::LlmCompleted(payload)));
            }
        }
        if self.heads.turn_started.is_none() {
            if let Some(envelope) = try_recv(&mut self.domain.turn_started).await {
                self.heads.turn_started =
                    Some(sequence_event(envelope, |payload, _, _| BusEvent::TurnStarted(payload)));
            }
        }
        if self.heads.thinking.is_none() {
            if let Some(envelope) = try_recv(&mut self.llm_thinking).await {
                self.heads.thinking =
                    Some(sequence_event(envelope, |payload, _, _| BusEvent::LlmThinking(payload)));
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
    async fn next(
        &mut self,
        staged_chunks: &mut VecDeque<SequencedBusEvent>,
        staged_completed: &mut VecDeque<SequencedBusEvent>,
    ) -> CoreResult<SequencedBusEvent> {
        let has_staged_chunk = !staged_chunks.is_empty();
        let has_staged_completed = !staged_completed.is_empty();
        tokio::select! {
            biased;
            envelope = self.session_created.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| BusEvent::SessionCreated(payload))
                })
                .ok_or_else(|| closed("session.created")),
            envelope = self.session_closed.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| BusEvent::SessionClosed(payload))
                })
                .ok_or_else(|| closed("session.closed")),
            envelope = self.session_metadata_updated.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| {
                        BusEvent::SessionMetadataUpdated(payload.meta.clone())
                    })
                })
                .ok_or_else(|| closed("session.metadata_updated")),
            envelope = self.turn_started.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| BusEvent::TurnStarted(payload))
                })
                .ok_or_else(|| closed("session.turn.started")),
            event = async {
                Ok::<_, CoreError>(
                    staged_chunks.pop_front().expect("staged answer chunk is available"),
                )
            }, if has_staged_chunk => event,
            envelope = self.llm_chunk.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| BusEvent::LlmChunk(payload))
                })
                .ok_or_else(|| closed("llm.response.chunk")),
            event = async {
                Ok::<_, CoreError>(
                    staged_completed
                        .pop_front()
                        .expect("staged answer completion is available"),
                )
            }, if has_staged_completed => event,
            envelope = self.llm_completed.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| BusEvent::LlmCompleted(payload))
                })
                .ok_or_else(|| closed("llm.response.completed")),
            envelope = self.llm_error.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| BusEvent::LlmError(payload))
                })
                .ok_or_else(|| closed("llm.error")),
            envelope = self.tool_started.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| BusEvent::ToolStarted(payload))
                })
                .ok_or_else(|| closed("tool.call.started")),
            envelope = self.tool_output.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| BusEvent::ToolOutput(payload))
                })
                .ok_or_else(|| closed("tool.call.output_chunk")),
            envelope = self.tool_completed.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| BusEvent::ToolCompleted(payload))
                })
                .ok_or_else(|| closed("tool.call.completed")),
            envelope = self.subagent_spawned.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| BusEvent::SubagentSpawned(payload))
                })
                .ok_or_else(|| closed("agent.subagent.spawned")),
            envelope = self.subagent_completed.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| BusEvent::SubagentCompleted(payload))
                })
                .ok_or_else(|| closed("agent.subagent.completed")),
            envelope = self.turn_completed.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| BusEvent::TurnCompleted(payload))
                })
                .ok_or_else(|| closed("session.turn.completed")),
            envelope = self.status_bar_updated.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, scope_id, _| {
                        BusEvent::StatusBarUpdated { payload, scope_id }
                    })
                })
                .ok_or_else(|| closed("status_bar.updated")),
            envelope = self.output_display.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, source| {
                        BusEvent::OutputDisplay(payload, source)
                    })
                })
                .ok_or_else(|| closed("frontend.output.display")),
            envelope = self.config_reloaded.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| BusEvent::ConfigReloaded(payload))
                })
                .ok_or_else(|| closed("config.reloaded")),
            envelope = self.config_reload_failed.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| {
                        BusEvent::ConfigReloadFailed(payload)
                    })
                })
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
        SessionId, SubagentCompletedEvent, TokenUsage, ToolOutputChunkEvent, TurnCompletionStatus,
        TurnId, TurnStartedEvent,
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
            llm_call_id: None,
            turn_id: turn(),
            delta: delta.to_string(),
        }
    }

    fn completed() -> LlmResponseCompletedEvent {
        LlmResponseCompletedEvent {
            session_id: session(),
            agent_id: agent(),
            turn_id: turn(),
            llm_call_id: None,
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
            BusEvent::ToolOutput(event) => format!("tool:{}", event.chunk),
            BusEvent::TurnStarted(_) => "turn.started".to_string(),
            BusEvent::TurnCompleted(_) => "turn.completed".to_string(),
            BusEvent::SubagentCompleted(event) => format!("subagent:{}", event.child_agent_id.0),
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
        let mut identified_chunk = chunk("X");
        identified_chunk.llm_call_id = Some(41);
        publish(&scope, &topics::LLM_RESPONSE_CHUNK, identified_chunk).await;
        publish(&scope, &topics::LLM_THINKING_CHUNK, thinking("B")).await;
        let mut identified_completion = completed();
        identified_completion.llm_call_id = Some(41);
        publish(
            &scope,
            &topics::LLM_RESPONSE_COMPLETED,
            identified_completion,
        )
        .await;

        let mut labels = Vec::new();
        for index in 0..4 {
            let event = events
                .next()
                .await
                .expect("stream is open")
                .expect("an event");
            match index {
                1 => match &event.event {
                    BusEvent::LlmChunk(payload) => {
                        assert_eq!(payload.llm_call_id, Some(41));
                    }
                    _ => panic!("ready answer chunk is delivered as a typed LLM event"),
                },
                3 => match &event.event {
                    BusEvent::LlmCompleted(payload) => {
                        assert_eq!(payload.llm_call_id, Some(41));
                    }
                    _ => panic!("ready answer completion is delivered as a typed LLM event"),
                },
                _ => {}
            }
            labels.push(label(event.event));
        }
        assert_eq!(
            labels,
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
    #[tokio::test]
    async fn child_terminal_snapshot_delivers_only_exact_child_prefix_first() {
        let (scope, mut events) = streams();
        let parent_scope = scope.fork();
        let child_scope = parent_scope.fork();
        let child_turn_scope = child_scope.fork();
        let nested_scope = child_scope.fork();
        let nested_turn_scope = nested_scope.fork();
        let sibling_scope = parent_scope.fork();
        let sibling_turn_scope = sibling_scope.fork();
        let session_id = session();
        let child_agent_id = agent();

        publish(
            &child_turn_scope,
            &topics::LLM_RESPONSE_CHUNK,
            LlmResponseChunkEvent {
                session_id: session_id.clone(),
                agent_id: child_agent_id.clone(),
                llm_call_id: None,
                turn_id: turn(),
                delta: "child-prefix".to_string(),
            },
        )
        .await;
        publish(
            &nested_turn_scope,
            &topics::LLM_RESPONSE_CHUNK,
            LlmResponseChunkEvent {
                session_id: session_id.clone(),
                agent_id: AgentId::new("grandchild"),
                llm_call_id: None,
                turn_id: turn(),
                delta: "nested".to_string(),
            },
        )
        .await;
        publish(&child_turn_scope, &topics::LLM_RESPONSE_COMPLETED, completed()).await;
        publish(
            &sibling_turn_scope,
            &topics::LLM_RESPONSE_CHUNK,
            LlmResponseChunkEvent {
                session_id: session_id.clone(),
                agent_id: child_agent_id.clone(),
                llm_call_id: None,
                turn_id: turn(),
                delta: "sibling".to_string(),
            },
        )
        .await;
        publish(&child_turn_scope, &topics::LLM_THINKING_CHUNK, thinking("child-thought")).await;
        publish(
            &child_turn_scope,
            &topics::LLM_RESPONSE_CHUNK,
            LlmResponseChunkEvent {
                session_id: session_id.clone(),
                agent_id: AgentId::new("wrong-agent"),
                llm_call_id: None,
                turn_id: turn(),
                delta: "wrong-agent".to_string(),
            },
        )
        .await;
        publish(
            &child_scope,
            &topics::AGENT_SUBAGENT_COMPLETED,
            SubagentCompletedEvent {
                session_id,
                parent_agent_id: AgentId::new("parent"),
                child_agent_id: child_agent_id.clone(),
                status: TurnCompletionStatus::Completed,
                output: "done".to_string(),
                total_usage: TokenUsage::default(),
                turn_metrics: None,
            },
        )
        .await;
        let envelope = events
            .domain
            .subagent_completed
            .recv()
            .await
            .expect("terminal is queued");
        let terminal = sequence_event(envelope, |payload, _, _| {
            BusEvent::SubagentCompleted(payload)
        });
        events.stage_child_terminal(terminal);

        assert_eq!(
            take(&mut events, 3).await,
            vec![
                "chunk:child-prefix".to_string(),
                "completed".to_string(),
                "thinking:child-thought".to_string(),
            ]
        );
        let terminal = events.next().await.expect("stream is open").expect("terminal");
        assert_eq!(label(terminal.event), "subagent:agent-1");
        assert!(!terminal.transcript_snapshot_lagged);
        assert_eq!(
            take(&mut events, 3).await,
            vec![
                "chunk:nested".to_string(),
                "chunk:sibling".to_string(),
                "chunk:wrong-agent".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn unrelated_snapshot_answers_follow_normal_priority_without_duplication() {
        let (scope, mut events) = streams();
        let parent_scope = scope.fork();
        let child_scope = parent_scope.fork();
        let child_turn_scope = child_scope.fork();
        let sibling_scope = parent_scope.fork();
        let sibling_turn_scope = sibling_scope.fork();
        let session_id = session();
        let child_agent_id = agent();

        publish(
            &child_turn_scope,
            &topics::LLM_RESPONSE_CHUNK,
            LlmResponseChunkEvent {
                session_id: session_id.clone(),
                agent_id: child_agent_id.clone(),
                llm_call_id: None,
                turn_id: turn(),
                delta: "child-prefix".to_string(),
            },
        )
        .await;
        publish(&parent_scope, &topics::SESSION_TURN_STARTED, started()).await;
        publish(
            &sibling_turn_scope,
            &topics::LLM_RESPONSE_CHUNK,
            LlmResponseChunkEvent {
                session_id: session_id.clone(),
                agent_id: child_agent_id.clone(),
                llm_call_id: None,
                turn_id: turn(),
                delta: "unrelated".to_string(),
            },
        )
        .await;
        publish(
            &child_scope,
            &topics::AGENT_SUBAGENT_COMPLETED,
            SubagentCompletedEvent {
                session_id,
                parent_agent_id: AgentId::new("parent"),
                child_agent_id,
                status: TurnCompletionStatus::Completed,
                output: "done".to_string(),
                total_usage: TokenUsage::default(),
                turn_metrics: None,
            },
        )
        .await;
        publish(&parent_scope, &topics::SESSION_TURN_COMPLETED, turn_completed()).await;

        let envelope = events
            .domain
            .subagent_completed
            .recv()
            .await
            .expect("terminal is queued");
        let terminal = sequence_event(envelope, |payload, _, _| {
            BusEvent::SubagentCompleted(payload)
        });
        events.stage_child_terminal(terminal);

        assert_eq!(
            take(&mut events, 5).await,
            vec![
                "chunk:child-prefix".to_string(),
                "subagent:agent-1".to_string(),
                "turn.started".to_string(),
                "chunk:unrelated".to_string(),
                "turn.completed".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn lagged_child_snapshot_keeps_exact_survivors_and_marks_incomplete() {
        let (scope, mut events) = streams();
        let parent_scope = scope.fork();
        let child_scope = parent_scope.fork();
        let child_turn_scope = child_scope.fork();
        for index in 0..=64 {
            publish(
                &child_turn_scope,
                &topics::LLM_RESPONSE_CHUNK,
                LlmResponseChunkEvent {
                    session_id: session(),
                    agent_id: agent(),
                    llm_call_id: None,
                    turn_id: turn(),
                    delta: format!("child-{index}"),
                },
            )
            .await;
        }
        publish(
            &child_scope,
            &topics::AGENT_SUBAGENT_COMPLETED,
            SubagentCompletedEvent {
                session_id: session(),
                parent_agent_id: AgentId::new("parent"),
                child_agent_id: agent(),
                status: TurnCompletionStatus::Completed,
                output: "done".to_string(),
                total_usage: TokenUsage::default(),
                turn_metrics: None,
            },
        )
        .await;
        let envelope = events
            .domain
            .subagent_completed
            .recv()
            .await
            .expect("terminal is queued");
        let terminal = sequence_event(envelope, |payload, _, _| {
            BusEvent::SubagentCompleted(payload)
        });
        events.stage_child_terminal(terminal);

        let mut surviving_child_chunks = 0;
        loop {
            let event = events.next().await.expect("stream is open").expect("event");
            match event.event {
                BusEvent::LlmChunk(payload) => {
                    assert_eq!(payload.session_id, session());
                    assert_eq!(payload.agent_id, agent());
                    surviving_child_chunks += 1;
                }
                BusEvent::SubagentCompleted(_) => {
                    assert!(event.transcript_snapshot_lagged);
                    break;
                }
                other => panic!("unexpected staged event: {}", label(other)),
            }
        }
        assert!(surviving_child_chunks > 0);
        assert!(surviving_child_chunks < 65);
    }

    #[tokio::test]
    async fn cancelling_idle_next_does_not_consume_a_later_child_prefix() {
        let (scope, mut events) = streams();
        let mut pending = Box::pin(events.next());
        tokio::select! {
            biased;
            _ = tokio::task::yield_now() => {}
            _ = &mut pending => panic!("unexpected event before publication"),
        }
        drop(pending);

        publish(&scope, &topics::LLM_RESPONSE_CHUNK, chunk("still queued")).await;
        assert_eq!(take(&mut events, 1).await, vec!["chunk:still queued".to_string()]);
    }
}
