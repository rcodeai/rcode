//! Scoped event subscriptions consumed by the interactive frontend (`CLI-API-03`).

use rcode_core::{
    ConfigReloadedEvent, CoreError, CoreResult, DeliveryMode, EventEnvelope, EventOwner,
    EventReceiver, EventTopic, Scope, ScopeFilter, ScopeId,
};
use rcode_protocol::topics;
use rcode_protocol::{
    ActivityCompletedEvent, FrontendOutputDisplayEvent, FrontendPresentationEvent, LlmErrorEvent,
    LlmResponseChunkEvent, ModelCatalogUpdatedEvent, OperationMessage, LlmResponseCompletedEvent,
    SessionClosedEvent, SessionCreatedEvent, SessionDeletedEvent, SessionMetadataUpdatedEvent,
    SessionMeta, StatusBarUpdatedEvent, SubagentCompletedEvent, SubagentSpawnedEvent,
    ToolPresentation, TurnCompletedEvent, TurnInjectionUpdatedEvent, TurnStartedEvent,
    UserInjectionCommittedEvent, SystemInjectionCommittedEvent,
};

#[cfg(feature = "tui")]
use rcode_protocol::LlmThinkingChunkEvent;
use std::sync::Arc;
use std::collections::{HashMap, VecDeque};
/// Domain event delivered to the renderer.
pub(crate) enum BusEvent {
    SessionCreated(Arc<SessionCreatedEvent>),
    SessionClosed(Arc<SessionClosedEvent>),
    SessionDeleted(Arc<SessionDeletedEvent>),
    SessionMetadataUpdated(SessionMeta),
    TurnStarted(Arc<TurnStartedEvent>),
    TurnCompleted(Arc<TurnCompletedEvent>),
    TurnInjectionUpdated(Arc<TurnInjectionUpdatedEvent>),
    UserInjectionCommitted(Arc<UserInjectionCommittedEvent>),
    SystemInjectionCommitted(Arc<SystemInjectionCommittedEvent>),
    ActivityCompleted(Arc<ActivityCompletedEvent>),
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
    ToolPresentation(Arc<ToolPresentation>),
    SubagentSpawned(Arc<SubagentSpawnedEvent>),
    SubagentCompleted(Arc<SubagentCompletedEvent>),
    OutputDisplay(Arc<FrontendOutputDisplayEvent>, String),
    FrontendPresentation(Arc<FrontendPresentationEvent>),
    ConfigReloaded,
    ModelsUpdated(Arc<ModelCatalogUpdatedEvent>),

    OperationMessage(Arc<OperationMessage>),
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
            Self::ToolPresentation(event) => Some(&event.session_id),
            Self::SubagentSpawned(event) => Some(&event.session_id),
            Self::SubagentCompleted(event) => Some(&event.session_id),
            Self::StatusBarUpdated { payload, .. } => payload.session_id.as_ref(),
            Self::OutputDisplay(event, _) => event.session_id.as_ref(),
            Self::SessionCreated(_)
            | Self::SessionClosed(_)
            | Self::SessionDeleted(_)
            | Self::ActivityCompleted(_)
            | Self::OperationMessage(_)
            | Self::ModelsUpdated(_)
            | Self::FrontendPresentation(_)
            | Self::ConfigReloaded
            | Self::TurnInjectionUpdated(_)
            | Self::UserInjectionCommitted(_)
            | Self::SystemInjectionCommitted(_) => None,

        }
    }
}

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
    pub(crate) owner: Option<EventOwner>,
    pub(crate) event: BusEvent,
    pub(crate) transcript_snapshot_lagged: bool,
    #[cfg(feature = "tui")]
    presentation_slot: Option<TranscriptSlot>,
}

#[cfg(feature = "tui")]
impl SequencedBusEvent {
    fn with_presentation_slot(mut self, slot: TranscriptSlot) -> Self {
        self.presentation_slot = Some(slot);
        self
    }
}

fn sequence_event<T: Send + Sync + 'static>(
    envelope: EventEnvelope<T>,
    make_event: impl FnOnce(Arc<T>, ScopeId, String) -> BusEvent,
) -> SequencedBusEvent {
    let id = envelope.id;
    let scope_id = envelope.scope_id;
    let scope_lineage = envelope.scope_lineage;
    let owner = envelope.owner;
    let event = make_event(envelope.payload, scope_id, envelope.source);
    SequencedBusEvent {
        id,
        scope_id,
        scope_lineage,
        owner,
        event,
        transcript_snapshot_lagged: false,
        #[cfg(feature = "tui")]
        presentation_slot: None,
    }
}


/// Slot identifying one retained lifecycle, subagent, or transcript event head.
#[cfg(feature = "tui")]
#[derive(Clone, Copy)]
enum TranscriptSlot {
    SessionCreated,
    SessionClosed,
    SessionDeleted,
    Chunk,
    Completed,
    Thinking,
    TurnStarted,
    TurnCompleted,
    ToolStarted,
    ToolUpdated,
    ToolCompleted,
    SubagentSpawned,
    UserInjectionCommitted,
    SystemInjectionCommitted,
}

/// Classifies ready lifecycle, subagent, and transcript events for envelope-id ordering.
#[cfg(feature = "tui")]
fn transcript_slot(event: &BusEvent) -> Option<TranscriptSlot> {
    match event {
        BusEvent::SessionCreated(_) => Some(TranscriptSlot::SessionCreated),
        BusEvent::SessionClosed(_) => Some(TranscriptSlot::SessionClosed),
        BusEvent::SessionDeleted(_) => Some(TranscriptSlot::SessionDeleted),
        BusEvent::LlmChunk(_) => Some(TranscriptSlot::Chunk),
        BusEvent::LlmCompleted(_) => Some(TranscriptSlot::Completed),
        BusEvent::LlmThinking(_) => Some(TranscriptSlot::Thinking),
        BusEvent::TurnStarted(_) => Some(TranscriptSlot::TurnStarted),
        BusEvent::TurnCompleted(_) => Some(TranscriptSlot::TurnCompleted),
        BusEvent::SubagentSpawned(_) => Some(TranscriptSlot::SubagentSpawned),
        BusEvent::UserInjectionCommitted(_) => Some(TranscriptSlot::UserInjectionCommitted),
        BusEvent::SystemInjectionCommitted(_) => Some(TranscriptSlot::SystemInjectionCommitted),
        _ => None,
    }
}

/// Ready lifecycle and transcript heads lost to a biased poll, retained for the next delivery.
///
/// At most one head is kept per topic. Each topic is FIFO, so the smallest retained head is the
/// next published event; the fixed set of heads bounds this buffer regardless of backlog.
/// `turn_completed` is acquired only through its own select branch so queued tool and subagent
/// events keep their previous priority (`CTR-EVT-02`).
#[cfg(feature = "tui")]
#[derive(Default)]
struct TranscriptHeads {
    session_created: Option<SequencedBusEvent>,
    session_closed: Option<SequencedBusEvent>,
    session_deleted: Option<SequencedBusEvent>,
    chunk: Option<SequencedBusEvent>,
    completed: Option<SequencedBusEvent>,
    thinking: Option<SequencedBusEvent>,
    turn_started: Option<SequencedBusEvent>,
    turn_completed: Option<SequencedBusEvent>,
    tool_started: Option<SequencedBusEvent>,
    tool_updated: Option<SequencedBusEvent>,
    tool_completed: Option<SequencedBusEvent>,
    subagent_spawned: Option<SequencedBusEvent>,
    user_injection_committed: Option<SequencedBusEvent>,
    system_injection_committed: Option<SequencedBusEvent>,
}

#[cfg(feature = "tui")]
impl TranscriptHeads {
    fn is_empty(&self) -> bool {
        self.session_created.is_none()
            && self.session_closed.is_none()
            && self.session_deleted.is_none()
            && self.chunk.is_none()
            && self.completed.is_none()
            && self.thinking.is_none()
            && self.turn_started.is_none()
            && self.turn_completed.is_none()
            && self.tool_started.is_none()
            && self.tool_updated.is_none()
            && self.tool_completed.is_none()
            && self.subagent_spawned.is_none()
            && self.user_injection_committed.is_none()
            && self.system_injection_committed.is_none()
    }

    /// Stores one ready head; the blocking select only runs with no retained heads, so it is free.
    fn acquire(&mut self, slot: TranscriptSlot, event: SequencedBusEvent) {
        let target = match slot {
            TranscriptSlot::SessionCreated => &mut self.session_created,
            TranscriptSlot::SessionClosed => &mut self.session_closed,
            TranscriptSlot::SessionDeleted => &mut self.session_deleted,
            TranscriptSlot::Chunk => &mut self.chunk,
            TranscriptSlot::Completed => &mut self.completed,
            TranscriptSlot::Thinking => &mut self.thinking,
            TranscriptSlot::TurnStarted => &mut self.turn_started,
            TranscriptSlot::TurnCompleted => &mut self.turn_completed,
            TranscriptSlot::ToolStarted => &mut self.tool_started,
            TranscriptSlot::ToolUpdated => &mut self.tool_updated,
            TranscriptSlot::ToolCompleted => &mut self.tool_completed,
            TranscriptSlot::SubagentSpawned => &mut self.subagent_spawned,
            TranscriptSlot::UserInjectionCommitted => &mut self.user_injection_committed,
            TranscriptSlot::SystemInjectionCommitted => &mut self.system_injection_committed,
        };
        debug_assert!(target.is_none(), "ready event head slot is acquired twice");
        *target = Some(event);
    }

    /// Removes and returns the retained head with the smallest envelope id.
    fn pop_min(&mut self) -> Option<SequencedBusEvent> {
        let (_, slot) = self.earliest()?;
        match slot {
            TranscriptSlot::SessionCreated => self.session_created.take(),
            TranscriptSlot::SessionClosed => self.session_closed.take(),
            TranscriptSlot::SessionDeleted => self.session_deleted.take(),
            TranscriptSlot::Chunk => self.chunk.take(),
            TranscriptSlot::Completed => self.completed.take(),
            TranscriptSlot::Thinking => self.thinking.take(),
            TranscriptSlot::TurnStarted => self.turn_started.take(),
            TranscriptSlot::TurnCompleted => self.turn_completed.take(),
            TranscriptSlot::ToolStarted => self.tool_started.take(),
            TranscriptSlot::ToolUpdated => self.tool_updated.take(),
            TranscriptSlot::ToolCompleted => self.tool_completed.take(),
            TranscriptSlot::SubagentSpawned => self.subagent_spawned.take(),
            TranscriptSlot::UserInjectionCommitted => self.user_injection_committed.take(),
            TranscriptSlot::SystemInjectionCommitted => self.system_injection_committed.take(),
        }
    }

    fn pop_min_lifecycle(&mut self) -> Option<SequencedBusEvent> {
        let (_, slot) = [
            (TranscriptSlot::SessionCreated, self.session_created.as_ref()),
            (TranscriptSlot::SessionClosed, self.session_closed.as_ref()),
            (TranscriptSlot::SessionDeleted, self.session_deleted.as_ref()),
        ]
        .into_iter()
        .filter_map(|(slot, head)| head.map(|head| (head.id, slot)))
        .min_by_key(|entry| entry.0)?;
        match slot {
            TranscriptSlot::SessionCreated => self.session_created.take(),
            TranscriptSlot::SessionClosed => self.session_closed.take(),
            TranscriptSlot::SessionDeleted => self.session_deleted.take(),
            _ => unreachable!("only lifecycle heads are selected"),
        }
    }

    fn earliest(&self) -> Option<(u64, TranscriptSlot)> {
        [
            (TranscriptSlot::SessionCreated, self.session_created.as_ref()),
            (TranscriptSlot::SessionClosed, self.session_closed.as_ref()),
            (TranscriptSlot::SessionDeleted, self.session_deleted.as_ref()),
            (TranscriptSlot::Chunk, self.chunk.as_ref()),
            (TranscriptSlot::Completed, self.completed.as_ref()),
            (TranscriptSlot::Thinking, self.thinking.as_ref()),
            (TranscriptSlot::TurnStarted, self.turn_started.as_ref()),
            (TranscriptSlot::TurnCompleted, self.turn_completed.as_ref()),
            (TranscriptSlot::ToolStarted, self.tool_started.as_ref()),
            (TranscriptSlot::ToolUpdated, self.tool_updated.as_ref()),
            (TranscriptSlot::ToolCompleted, self.tool_completed.as_ref()),
            (TranscriptSlot::SubagentSpawned, self.subagent_spawned.as_ref()),
            (TranscriptSlot::UserInjectionCommitted, self.user_injection_committed.as_ref()),
            (TranscriptSlot::SystemInjectionCommitted, self.system_injection_committed.as_ref()),
        ]
        .into_iter()
        .filter_map(|(slot, head)| head.map(|head| (head.id, slot)))
        .min_by_key(|entry| entry.0)
    }
}

/// Slot identifying one queued reliable committed ordinary injection.
#[cfg(not(feature = "tui"))]
#[derive(Clone, Copy)]
enum InjectionCommitSlot {
    User,
    System,
}

/// Ready committed-injection heads retained so plain-mode user and system commits follow
/// EventBus envelope order within the existing injection branch priority.
#[derive(Default)]
struct InjectionCommitHeads {
    #[cfg(not(feature = "tui"))]
    user: Option<SequencedBusEvent>,
    #[cfg(not(feature = "tui"))]
    system: Option<SequencedBusEvent>,
}

#[cfg(not(feature = "tui"))]
impl InjectionCommitHeads {
    fn acquire(&mut self, slot: InjectionCommitSlot, event: SequencedBusEvent) {
        let target = match slot {
            InjectionCommitSlot::User => &mut self.user,
            InjectionCommitSlot::System => &mut self.system,
        };
        debug_assert!(target.is_none(), "ready injection head slot is acquired twice");
        *target = Some(event);
    }

    fn pop_min(&mut self) -> Option<SequencedBusEvent> {
        let (_, slot) = [
            (InjectionCommitSlot::User, self.user.as_ref()),
            (InjectionCommitSlot::System, self.system.as_ref()),
        ]
        .into_iter()
        .filter_map(|(slot, head)| head.map(|head| (head.id, slot)))
        .min_by_key(|entry| entry.0)?;
        match slot {
            InjectionCommitSlot::User => self.user.take(),
            InjectionCommitSlot::System => self.system.take(),
        }
    }
}

#[derive(Clone, Copy)]
enum LifecycleSlot {
    SessionCreated,
    SessionClosed,
    SessionDeleted,
}

#[derive(Default)]
struct LifecycleHeads {
    session_created: Option<SequencedBusEvent>,
    session_closed: Option<SequencedBusEvent>,
    session_deleted: Option<SequencedBusEvent>,
}

impl LifecycleHeads {
    fn acquire(&mut self, event: SequencedBusEvent) {
        let target = match &event.event {
            BusEvent::SessionCreated(_) => &mut self.session_created,
            BusEvent::SessionClosed(_) => &mut self.session_closed,
            BusEvent::SessionDeleted(_) => &mut self.session_deleted,
            _ => unreachable!("only lifecycle events are staged"),
        };
        debug_assert!(target.is_none(), "lifecycle head slot is acquired twice");
        *target = Some(event);
    }

    fn pop_min(&mut self) -> Option<SequencedBusEvent> {
        let (_, slot) = [
            (LifecycleSlot::SessionCreated, self.session_created.as_ref()),
            (LifecycleSlot::SessionClosed, self.session_closed.as_ref()),
            (LifecycleSlot::SessionDeleted, self.session_deleted.as_ref()),
        ]
        .into_iter()
        .filter_map(|(slot, head)| head.map(|head| (head.id, slot)))
        .min_by_key(|entry| entry.0)?;
        match slot {
            LifecycleSlot::SessionCreated => self.session_created.take(),
            LifecycleSlot::SessionClosed => self.session_closed.take(),
            LifecycleSlot::SessionDeleted => self.session_deleted.take(),
        }
    }

    #[cfg(feature = "tui")]
    fn transfer_to(&mut self, heads: &mut TranscriptHeads) {
        if heads.session_created.is_none() {
            if let Some(event) = self.session_created.take() {
                heads.acquire(TranscriptSlot::SessionCreated, event);
            }
        }
        if heads.session_closed.is_none() {
            if let Some(event) = self.session_closed.take() {
                heads.acquire(TranscriptSlot::SessionClosed, event);
            }
        }
        if heads.session_deleted.is_none() {
            if let Some(event) = self.session_deleted.take() {
                heads.acquire(TranscriptSlot::SessionDeleted, event);
            }
        }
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

fn order_child_answers_before_terminals(
    mut events: Vec<SequencedBusEvent>,
) -> Vec<SequencedBusEvent> {
    events.sort_by_key(|event| event.id);
    let mut terminal_index = 0;
    while terminal_index < events.len() {
        if !is_scoped_child_terminal(&events[terminal_index]) {
            terminal_index += 1;
            continue;
        }
        let BusEvent::SubagentCompleted(payload) = &events[terminal_index].event else {
            unreachable!("scoped child terminals are subagent completions");
        };
        let session_id = payload.session_id.clone();
        let child_agent_id = payload.child_agent_id.clone();
        let child_scope = events[terminal_index].scope_id;
        let mut child_answers = Vec::new();
        let mut index = 0;
        while index < events.len() {
            if index != terminal_index
                && is_child_answer_event(
                    &events[index],
                    &session_id,
                    &child_agent_id,
                    child_scope,
                )
            {
                let event = events.remove(index);
                if index < terminal_index {
                    terminal_index -= 1;
                }
                child_answers.push(event);
            } else {
                index += 1;
            }
        }
        child_answers.sort_by_key(|event| event.id);
        let child_answer_count = child_answers.len();
        events.splice(terminal_index..terminal_index, child_answers);
        terminal_index += child_answer_count + 1;
    }
    events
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
    session_deleted: EventReceiver<SessionDeletedEvent>,
    session_metadata_updated: EventReceiver<SessionMetadataUpdatedEvent>,
    turn_started: EventReceiver<TurnStartedEvent>,
    turn_completed: EventReceiver<TurnCompletedEvent>,
    turn_injection_updated: EventReceiver<TurnInjectionUpdatedEvent>,
    turn_injection_user_committed: EventReceiver<UserInjectionCommittedEvent>,
    turn_injection_system_committed: EventReceiver<SystemInjectionCommittedEvent>,
    injection_heads: InjectionCommitHeads,
    activity_completed: EventReceiver<ActivityCompletedEvent>,
    operation_message: EventReceiver<OperationMessage>,
    models_updated: EventReceiver<ModelCatalogUpdatedEvent>,

    status_bar_updated: EventReceiver<rcode_protocol::StatusBarUpdatedEvent>,
    llm_chunk: EventReceiver<LlmResponseChunkEvent>,
    llm_completed: EventReceiver<LlmResponseCompletedEvent>,
    llm_error: EventReceiver<LlmErrorEvent>,
    tool_presentation_started: EventReceiver<ToolPresentation>,
    tool_presentation_updated: EventReceiver<ToolPresentation>,
    tool_presentation_completed: EventReceiver<ToolPresentation>,
    subagent_spawned: EventReceiver<SubagentSpawnedEvent>,
    subagent_completed: EventReceiver<SubagentCompletedEvent>,
    output_display: EventReceiver<FrontendOutputDisplayEvent>,
    frontend_presentation: EventReceiver<FrontendPresentationEvent>,
    config_reloaded: EventReceiver<ConfigReloadedEvent>,
    lifecycle_heads: LifecycleHeads,
    operation_message_workspace_rx:
        tokio::sync::mpsc::UnboundedReceiver<EventEnvelope<OperationMessage>>,
    operation_message_workspace_tx:
        tokio::sync::mpsc::UnboundedSender<EventEnvelope<OperationMessage>>,
    workspace_operations: HashMap<ScopeId, WorkspaceOperationReceiver>,
}

/// One exact Workspace Scope `operation.message` subscription (`CLI-ACC-28`).
///
/// Holds the single bus receiver for that Workspace Scope on a forwarder task so all dynamic
/// Workspace Scopes share one `select!` arm while keeping one exact receiver per ScopeId.
struct WorkspaceOperationReceiver {
    task: tokio::task::JoinHandle<()>,
}

impl Drop for WorkspaceOperationReceiver {
    fn drop(&mut self) {
        self.task.abort();
    }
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
    pending_ready_events: VecDeque<SequencedBusEvent>,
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
            pending_ready_events: VecDeque::new(),
        })
    }
    /// Maintains one shared exact `operation.message` receiver per associated Workspace Scope (`CLI-ACC-28`).
    pub(crate) fn sync_workspace_subscriptions(&mut self, workspaces: &[Scope]) -> CoreResult<()> {
        self.domain.sync_workspace_subscriptions(workspaces)
    }

    #[cfg(test)]
    pub(crate) fn workspace_subscription_ids(&self) -> Vec<ScopeId> {
        self.domain.workspace_operations.keys().copied().collect()
    }

    /// Drains a finite, envelope-ordered snapshot through the latest ready operation message.
    pub(crate) async fn drain_operation_messages(
        &mut self,
    ) -> CoreResult<Vec<SequencedBusEvent>> {
        let messages = self.domain.operation_message.drain_observer_snapshot()
            .expect("operation.message uses broadcast delivery");
        tokio::task::yield_now().await;
        let mut workspace_messages = Vec::new();
        while let Ok(envelope) = self.domain.operation_message_workspace_rx.try_recv() {
            workspace_messages.push(envelope);
        }
        let Some(cutoff) = messages
            .iter()
            .chain(workspace_messages.iter())
            .map(|envelope| envelope.id)
            .max()
        else {
            return Ok(Vec::new());
        };

        let mut ready = messages
            .into_iter()
            .map(|envelope| {
                sequence_event(envelope, |payload, _, _| BusEvent::OperationMessage(payload))
            })
            .collect::<Vec<_>>();
        let mut pending = Vec::new();
        for envelope in workspace_messages {
            let event = sequence_event(envelope, |payload, _, _| {
                BusEvent::OperationMessage(payload)
            });
            if event.id <= cutoff {
                ready.push(event);
            } else {
                pending.push(event);
            }
        }
        while let Some(event) = self.pending_ready_events.pop_front() {
            if event.id <= cutoff {
                ready.push(event);
            } else {
                pending.push(event);
            }
        }
        while let Some(event) = self.next_pending_child_delivery() {
            if event.id <= cutoff {
                ready.push(event);
            } else {
                pending.push(event);
            }
        }
        while let Some(event) = self.domain.lifecycle_heads.pop_min() {
            if event.id <= cutoff {
                ready.push(event);
            } else {
                pending.push(event);
            }
        }
        #[cfg(feature = "tui")]
        {
            while let Some(event) = self.heads.pop_min() {
                if event.id <= cutoff {
                    ready.push(event);
                } else {
                    pending.push(event);
                }
            }
            while let Some(event) = self.staged_child_answers.chunks.pop_front() {
                if event.id <= cutoff {
                    ready.push(event);
                } else {
                    pending.push(event);
                }
            }
            while let Some(event) = self.staged_child_answers.completed.pop_front() {
                if event.id <= cutoff {
                    ready.push(event);
                } else {
                    pending.push(event);
                }
            }
            while let Some(event) = self.staged_child_answers.thinking.pop_front() {
                if event.id <= cutoff {
                    ready.push(event);
                } else {
                    pending.push(event);
                }
            }
        }
        #[cfg(not(feature = "tui"))]
        {
            while let Some(event) = self.domain.try_next_injection_committed().await {
                if event.id <= cutoff {
                    ready.push(event);
                } else {
                    pending.push(event);
                }
            }
            while let Some(event) = self.staged_child_answers.chunks.pop_front() {
                if event.id <= cutoff {
                    ready.push(event);
                } else {
                    pending.push(event);
                }
            }
            while let Some(event) = self.staged_child_answers.completed.pop_front() {
                if event.id <= cutoff {
                    ready.push(event);
                } else {
                    pending.push(event);
                }
            }
        }

        let incomplete = self.domain.drain_ready_before(cutoff, &mut ready, &mut pending).await;
        #[cfg(feature = "tui")]
        let incomplete = {
            let lagged_before = self.llm_thinking.lagged_count();
            append_ready_through(
                &mut self.llm_thinking,
                cutoff,
                &mut ready,
                &mut pending,
                |payload, _, _| BusEvent::LlmThinking(payload),
            )
            .await;
            incomplete || self.llm_thinking.lagged_count() > lagged_before
        };
        for event in &mut ready {
            if is_scoped_child_terminal(event) {
                event.transcript_snapshot_lagged |= incomplete;
            }
        }
        ready = order_child_answers_before_terminals(ready);
        pending.sort_by_key(|event| event.id);
        self.pending_ready_events.extend(pending);
        Ok(ready)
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
            if let Some(event) = self.pending_ready_events.pop_front() {
                if is_scoped_child_terminal(&event) {
                    self.stage_child_terminal(event);
                    continue;
                }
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
    /// Ready lifecycle and transcript heads retain per-topic ready-head priority. A scoped child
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
            if let Some(event) = self.pending_ready_events.pop_front() {
                if is_scoped_child_terminal(&event) {
                    self.stage_child_terminal(event);
                    continue;
                }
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
            let Some(slot) = sequenced
                .presentation_slot
                .or_else(|| transcript_slot(&sequenced.event))
            else {
                return Ok(Some(sequenced));
            };
            self.heads.acquire(slot, sequenced);
            self.staged_child_answers.fill_heads(&mut self.heads);
            self.fill_heads().await;
            return Ok(Some(self.heads.pop_min().expect("an acquired transcript head is queued")));
        }
    }
    /// Drains every ready reliable lifecycle receiver in event order, including staged TUI heads.
    pub(crate) async fn try_next_lifecycle(
        &mut self,
    ) -> CoreResult<Option<SequencedBusEvent>> {
        #[cfg(feature = "tui")]
        {
            self.domain.fill_lifecycle_heads().await;
            self.domain.lifecycle_heads.transfer_to(&mut self.heads);
            if let Some(event) = self.heads.pop_min_lifecycle() {
                return Ok(Some(event));
            }
        }
        self.domain.try_next_lifecycle().await
    }
    /// Drains ready value-free activity completions at an admitted operation boundary.
    pub(crate) async fn try_next_activity_completed(
        &mut self,
    ) -> Option<SequencedBusEvent> {
        self.domain.try_next_activity_completed().await
    }

    /// Number of discarded broadcast injection invalidations observed so far.
    pub(crate) fn turn_injection_updated_lagged(&self) -> u64 {
        self.domain.turn_injection_updated.lagged_count()
    }

    /// Drains one queued reliable committed ordinary injection without blocking.
    pub(crate) async fn try_next_injection_committed(&mut self) -> Option<SequencedBusEvent> {
        #[cfg(feature = "tui")]
        {
            self.fill_heads().await;
            if matches!(
                self.heads.earliest(),
                Some((
                    _,
                    TranscriptSlot::UserInjectionCommitted
                        | TranscriptSlot::SystemInjectionCommitted
                ))
            ) {
                return self.heads.pop_min();
            }
            return None;
        }
        #[cfg(not(feature = "tui"))]
        self.domain.try_next_injection_committed().await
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

    /// Retains the oldest ready lifecycle and transcript head for each fillable topic.
    ///
    /// `turn_completed` is deliberately excluded: acquiring it here would let a completion that
    /// lost to an earlier tool/subagent branch jump that queued event (`CLI-API-03`).
    #[cfg(feature = "tui")]
    async fn fill_heads(&mut self) {
        self.domain.fill_lifecycle_heads().await;
        self.domain.lifecycle_heads.transfer_to(&mut self.heads);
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
        if self.heads.tool_started.is_none() {
            if let Some(envelope) = try_recv(&mut self.domain.tool_presentation_started).await {
                self.heads.tool_started = Some(sequence_event(envelope, |payload, _, _| {
                    BusEvent::ToolPresentation(payload)
                }));
            }
        }
        if self.heads.tool_updated.is_none() {
            if let Some(envelope) = try_recv(&mut self.domain.tool_presentation_updated).await {
                self.heads.tool_updated = Some(sequence_event(envelope, |payload, _, _| {
                    BusEvent::ToolPresentation(payload)
                }));
            }
        }
        if self.heads.tool_completed.is_none() {
            if let Some(envelope) = try_recv(&mut self.domain.tool_presentation_completed).await {
                self.heads.tool_completed = Some(sequence_event(envelope, |payload, _, _| {
                    BusEvent::ToolPresentation(payload)
                }));
            }
        }
        if self.heads.subagent_spawned.is_none() {
            if let Some(envelope) = try_recv(&mut self.domain.subagent_spawned).await {
                self.heads.subagent_spawned = Some(sequence_event(envelope, |payload, _, _| {
                    BusEvent::SubagentSpawned(payload)
                }));
            }
        }
        if self.heads.user_injection_committed.is_none() {
            if let Some(envelope) = try_recv(&mut self.domain.turn_injection_user_committed).await {
                self.heads.user_injection_committed =
                    Some(sequence_event(envelope, |payload, _, _| {
                        BusEvent::UserInjectionCommitted(payload)
                    }));
            }
        }
        if self.heads.system_injection_committed.is_none() {
            if let Some(envelope) =
                try_recv(&mut self.domain.turn_injection_system_committed).await
            {
                self.heads.system_injection_committed =
                    Some(sequence_event(envelope, |payload, _, _| {
                        BusEvent::SystemInjectionCommitted(payload)
                    }));
            }
        }
    }
}

impl DomainStreams {
    /// Subscribes to required non-thinking topics (`CLI-API-01`).
    fn subscribe(scope: &Scope) -> CoreResult<Self> {
        let bus = scope.event_bus();
        let (workspace_tx, workspace_rx) = tokio::sync::mpsc::unbounded_channel();
        let root_scope_id = scope
            .lineage()
            .first()
            .copied()
            .expect("scope lineage contains a root");
        Ok(Self {
            session_created: bus.subscribe(&topics::SESSION_CREATED, ScopeFilter::All)?,
            session_closed: bus.subscribe(&topics::SESSION_CLOSED, ScopeFilter::All)?,
            session_deleted: bus.subscribe(&topics::SESSION_DELETED, ScopeFilter::All)?,
            turn_started: bus.subscribe(&topics::SESSION_TURN_STARTED, ScopeFilter::All)?,
            session_metadata_updated: bus.subscribe(
                &topics::SESSION_METADATA_UPDATED,
                ScopeFilter::All,
            )?,
            turn_completed: bus.subscribe(&topics::SESSION_TURN_COMPLETED, ScopeFilter::All)?,
            turn_injection_updated: bus.subscribe(
                &topics::TURN_INJECTION_UPDATED,
                ScopeFilter::All,
            )?,
            turn_injection_user_committed: bus.subscribe(
                &topics::TURN_INJECTION_USER_COMMITTED,
                ScopeFilter::All,
            )?,
            turn_injection_system_committed: bus.subscribe(
                &topics::TURN_INJECTION_SYSTEM_COMMITTED,
                ScopeFilter::All,
            )?,
            injection_heads: InjectionCommitHeads::default(),
            activity_completed: bus.subscribe(&topics::ACTIVITY_COMPLETED, ScopeFilter::All)?,
            operation_message: bus.subscribe(
                &topics::OPERATION_MESSAGE,
                ScopeFilter::Exact(root_scope_id),
            )?,
            models_updated: bus.subscribe(
                &topics::MODELS_UPDATED,
                ScopeFilter::Exact(root_scope_id),
            )?,

            status_bar_updated: bus.subscribe(&topics::STATUS_BAR_UPDATED, ScopeFilter::All)?,
            llm_chunk: bus.subscribe(&topics::LLM_RESPONSE_CHUNK, ScopeFilter::All)?,
            llm_completed: bus.subscribe(&topics::LLM_RESPONSE_COMPLETED, ScopeFilter::All)?,
            llm_error: bus.subscribe(&topics::LLM_ERROR, ScopeFilter::All)?,
            tool_presentation_started: bus.subscribe(
                &topics::TOOL_PRESENTATION_STARTED,
                ScopeFilter::All,
            )?,
            tool_presentation_updated: bus.subscribe(
                &topics::TOOL_PRESENTATION_UPDATED,
                ScopeFilter::All,
            )?,
            tool_presentation_completed: bus.subscribe(
                &topics::TOOL_PRESENTATION_COMPLETED,
                ScopeFilter::All,
            )?,
            subagent_spawned: bus.subscribe(&topics::AGENT_SUBAGENT_SPAWNED, ScopeFilter::All)?,
            subagent_completed: bus
                .subscribe(&topics::AGENT_SUBAGENT_COMPLETED, ScopeFilter::All)?,
            output_display: bus.subscribe(&topics::FRONTEND_OUTPUT_DISPLAY, ScopeFilter::All)?,
            frontend_presentation: bus
                .subscribe(&topics::FRONTEND_PRESENTATION, ScopeFilter::All)?,
            config_reloaded: bus.subscribe(&rcode_core::TOPIC_CONFIG_RELOADED, ScopeFilter::All)?,
            lifecycle_heads: LifecycleHeads::default(),
            operation_message_workspace_rx: workspace_rx,
            operation_message_workspace_tx: workspace_tx,
            workspace_operations: HashMap::new(),
        })
    }

    /// Maintains at most one `ScopeFilter::Exact(ws.id())` receiver per distinct live Workspace Scope.
    fn sync_workspace_subscriptions(&mut self, workspaces: &[Scope]) -> CoreResult<()> {
        let mut desired: HashMap<ScopeId, &Scope> = HashMap::new();
        for ws in workspaces {
            desired.entry(ws.id()).or_insert(ws);
        }
        self.workspace_operations
            .retain(|scope_id, _| desired.contains_key(scope_id));
        for (scope_id, ws) in desired {
            if self.workspace_operations.contains_key(&scope_id) {
                continue;
            }
            let mut receiver = ws
                .event_bus()
                .subscribe(&topics::OPERATION_MESSAGE, ScopeFilter::Exact(scope_id))?;
            let sender = self.operation_message_workspace_tx.clone();
            let task = tokio::spawn(async move {
                while let Some(envelope) = receiver.recv().await {
                    if sender.send(envelope).is_err() {
                        break;
                    }
                }
            });
            self.workspace_operations
                .insert(scope_id, WorkspaceOperationReceiver { task });
        }
        Ok(())
    }

    /// Awaits the next event across all subscribed topics, paired with its envelope id.
    ///
    /// The id lets TUI callers merge ready lifecycle and transcript heads in `EventBus` order (`CTR-EVT-02`).
    /// Every `recv` is cancellation safe, so the run loop may race this future against input
    /// and cancellation without losing envelopes.
    async fn next(
        &mut self,
        staged_chunks: &mut VecDeque<SequencedBusEvent>,
        staged_completed: &mut VecDeque<SequencedBusEvent>,
    ) -> CoreResult<SequencedBusEvent> {
        self.fill_lifecycle_heads().await;
        if let Some(event) = self.lifecycle_heads.pop_min() {
            return Ok(event);
        }
        let has_staged_chunk = !staged_chunks.is_empty();
        let has_staged_completed = !staged_completed.is_empty();
        let event = tokio::select! {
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
            envelope = self.session_deleted.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| BusEvent::SessionDeleted(payload))
                })
                .ok_or_else(|| closed("session.deleted")),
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
            event = next_injection_committed(
                &mut self.turn_injection_user_committed,
                &mut self.turn_injection_system_committed,
                &mut self.injection_heads,
            ) => event,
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
            envelope = self.tool_presentation_started.recv() => envelope
                .map(|envelope| {
                    let event = sequence_event(envelope, |payload, _, _| {
                        BusEvent::ToolPresentation(payload)
                    });
                    #[cfg(feature = "tui")]
                    let event = event.with_presentation_slot(TranscriptSlot::ToolStarted);
                    event
                })
                .ok_or_else(|| closed("tool.presentation.started")),
            envelope = self.tool_presentation_updated.recv() => envelope
                .map(|envelope| {
                    let event = sequence_event(envelope, |payload, _, _| {
                        BusEvent::ToolPresentation(payload)
                    });
                    #[cfg(feature = "tui")]
                    let event = event.with_presentation_slot(TranscriptSlot::ToolUpdated);
                    event
                })
                .ok_or_else(|| closed("tool.presentation.updated")),
            envelope = self.tool_presentation_completed.recv() => envelope
                .map(|envelope| {
                    let event = sequence_event(envelope, |payload, _, _| {
                        BusEvent::ToolPresentation(payload)
                    });
                    #[cfg(feature = "tui")]
                    let event = event.with_presentation_slot(TranscriptSlot::ToolCompleted);
                    event
                })
                .ok_or_else(|| closed("tool.presentation.completed")),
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
            envelope = self.turn_injection_updated.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| {
                        BusEvent::TurnInjectionUpdated(payload)
                    })
                })
                .ok_or_else(|| closed("turn.injection.updated")),
            envelope = self.activity_completed.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| {
                        BusEvent::ActivityCompleted(payload)
                    })
                })
                .ok_or_else(|| closed("activity.completed")),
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
            envelope = self.frontend_presentation.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| {
                        BusEvent::FrontendPresentation(payload)
                    })
                })
                .ok_or_else(|| closed("frontend.presentation")),
            envelope = self.config_reloaded.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |_, _, _| BusEvent::ConfigReloaded)
                })
                .ok_or_else(|| closed("config.reloaded")),
            envelope = self.operation_message.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| {
                        BusEvent::OperationMessage(payload)
                    })
                })
                .ok_or_else(|| closed("operation.message")),
            envelope = self.operation_message_workspace_rx.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| {
                        BusEvent::OperationMessage(payload)
                    })
                })
                .ok_or_else(|| closed("operation.message")),
            envelope = self.models_updated.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| BusEvent::ModelsUpdated(payload))
                })
                .ok_or_else(|| closed("models.updated")),

        }?;
        let is_lifecycle = matches!(
            &event.event,
            BusEvent::SessionCreated(_)
                | BusEvent::SessionClosed(_)
                | BusEvent::SessionDeleted(_)
        );
        if is_lifecycle {
            self.lifecycle_heads.acquire(event);
            self.fill_lifecycle_heads().await;
            Ok(self
                .lifecycle_heads
                .pop_min()
                .expect("a ready lifecycle head is queued"))
        } else {
            Ok(event)
        }
    }
    async fn try_next_lifecycle(&mut self) -> CoreResult<Option<SequencedBusEvent>> {
        self.fill_lifecycle_heads().await;
        Ok(self.lifecycle_heads.pop_min())
    }
    pub(crate) async fn try_next_activity_completed(&mut self) -> Option<SequencedBusEvent> {
        try_recv(&mut self.activity_completed).await.map(|envelope| {
            sequence_event(envelope, |payload, _, _| BusEvent::ActivityCompleted(payload))
        })
    }
    #[cfg(not(feature = "tui"))]
    async fn try_next_injection_committed(&mut self) -> Option<SequencedBusEvent> {
        fill_injection_committed_heads(
            &mut self.turn_injection_user_committed,
            &mut self.turn_injection_system_committed,
            &mut self.injection_heads,
        )
        .await;
        self.injection_heads.pop_min()
    }
    async fn drain_ready_before(
        &mut self,
        cutoff: u64,
        ready: &mut Vec<SequencedBusEvent>,
        pending: &mut Vec<SequencedBusEvent>,
    ) -> bool {
        let chunk_lagged_before = self.llm_chunk.lagged_count();
        let completed_lagged_before = self.llm_completed.lagged_count();
        append_ready_through(
            &mut self.session_created,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::SessionCreated(payload),
        )
        .await;
        append_ready_through(
            &mut self.session_closed,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::SessionClosed(payload),
        )
        .await;
        append_ready_through(
            &mut self.session_deleted,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::SessionDeleted(payload),
        )
        .await;
        append_ready_through(
            &mut self.session_metadata_updated,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::SessionMetadataUpdated(payload.meta.clone()),
        )
        .await;
        append_ready_through(
            &mut self.turn_started,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::TurnStarted(payload),
        )
        .await;
        append_ready_through(
            &mut self.turn_completed,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::TurnCompleted(payload),
        )
        .await;
        append_ready_through(
            &mut self.turn_injection_updated,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::TurnInjectionUpdated(payload),
        )
        .await;
        append_ready_through(
            &mut self.turn_injection_user_committed,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::UserInjectionCommitted(payload),
        )
        .await;
        append_ready_through(
            &mut self.turn_injection_system_committed,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::SystemInjectionCommitted(payload),
        )
        .await;
        append_ready_through(
            &mut self.activity_completed,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::ActivityCompleted(payload),
        )
        .await;
        append_ready_through(
            &mut self.status_bar_updated,
            cutoff,
            ready,
            pending,
            |payload, scope_id, _| BusEvent::StatusBarUpdated { payload, scope_id },
        )
        .await;
        append_ready_through(
            &mut self.llm_chunk,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::LlmChunk(payload),
        )
        .await;
        append_ready_through(
            &mut self.llm_completed,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::LlmCompleted(payload),
        )
        .await;
        append_ready_through(
            &mut self.llm_error,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::LlmError(payload),
        )
        .await;
        append_ready_through(
            &mut self.tool_presentation_started,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::ToolPresentation(payload),
        )
        .await;
        append_ready_through(
            &mut self.tool_presentation_updated,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::ToolPresentation(payload),
        )
        .await;
        append_ready_through(
            &mut self.tool_presentation_completed,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::ToolPresentation(payload),
        )
        .await;
        append_ready_through(
            &mut self.subagent_spawned,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::SubagentSpawned(payload),
        )
        .await;
        append_ready_through(
            &mut self.subagent_completed,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::SubagentCompleted(payload),
        )
        .await;
        append_ready_through(
            &mut self.output_display,
            cutoff,
            ready,
            pending,
            |payload, _, source| BusEvent::OutputDisplay(payload, source),
        )
        .await;
        append_ready_through(
            &mut self.frontend_presentation,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::FrontendPresentation(payload),
        )
        .await;
        append_ready_through(
            &mut self.config_reloaded,
            cutoff,
            ready,
            pending,
            |_, _, _| BusEvent::ConfigReloaded,
        )
        .await;
        append_ready_through(
            &mut self.models_updated,
            cutoff,
            ready,
            pending,
            |payload, _, _| BusEvent::ModelsUpdated(payload),
        )
        .await;

        self.llm_chunk.lagged_count() > chunk_lagged_before
            || self.llm_completed.lagged_count() > completed_lagged_before
    }

    async fn fill_lifecycle_heads(&mut self) {
        if self.lifecycle_heads.session_created.is_none() {
            if let Some(envelope) = try_recv(&mut self.session_created).await {
                self.lifecycle_heads.acquire(sequence_event(envelope, |payload, _, _| {
                    BusEvent::SessionCreated(payload)
                }));
            }
        }
        if self.lifecycle_heads.session_closed.is_none() {
            if let Some(envelope) = try_recv(&mut self.session_closed).await {
                self.lifecycle_heads.acquire(sequence_event(envelope, |payload, _, _| {
                    BusEvent::SessionClosed(payload)
                }));
            }
        }
        if self.lifecycle_heads.session_deleted.is_none() {
            if let Some(envelope) = try_recv(&mut self.session_deleted).await {
                self.lifecycle_heads.acquire(sequence_event(envelope, |payload, _, _| {
                    BusEvent::SessionDeleted(payload)
                }));
            }
        }
    }
}

/// Awaits the next user or ordinary-system commit, preserving envelope order between the two
/// reliable injection topics.
async fn next_injection_committed(
    user: &mut EventReceiver<UserInjectionCommittedEvent>,
    system: &mut EventReceiver<SystemInjectionCommittedEvent>,
    heads: &mut InjectionCommitHeads,
) -> CoreResult<SequencedBusEvent> {
    #[cfg(not(feature = "tui"))]
    {
        fill_injection_committed_heads(user, system, heads).await;
        if let Some(event) = heads.pop_min() {
            return Ok(event);
        }
        let (slot, first) = tokio::select! {
            biased;
            envelope = user.recv() => {
                let envelope = envelope
                    .ok_or_else(|| closed("turn.injection.user_committed"))?;
                (
                    InjectionCommitSlot::User,
                    sequence_event(envelope, |payload, _, _| {
                        BusEvent::UserInjectionCommitted(payload)
                    }),
                )
            }
            envelope = system.recv() => {
                let envelope = envelope
                    .ok_or_else(|| closed("turn.injection.system_committed"))?;
                (
                    InjectionCommitSlot::System,
                    sequence_event(envelope, |payload, _, _| {
                        BusEvent::SystemInjectionCommitted(payload)
                    }),
                )
            }
        };
        let (other_slot, other) = match slot {
            InjectionCommitSlot::User => (
                InjectionCommitSlot::System,
                try_recv(system).await.map(|envelope| {
                    sequence_event(envelope, |payload, _, _| {
                        BusEvent::SystemInjectionCommitted(payload)
                    })
                }),
            ),
            InjectionCommitSlot::System => (
                InjectionCommitSlot::User,
                try_recv(user).await.map(|envelope| {
                    sequence_event(envelope, |payload, _, _| {
                        BusEvent::UserInjectionCommitted(payload)
                    })
                }),
            ),
        };
        if let Some(other) = other {
            if other.id < first.id {
                heads.acquire(slot, first);
                Ok(other)
            } else {
                heads.acquire(other_slot, other);
                Ok(first)
            }
        } else {
            Ok(first)
        }
    }
    #[cfg(feature = "tui")]
    {
        let _ = heads;
        tokio::select! {
            biased;
            envelope = user.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| {
                        BusEvent::UserInjectionCommitted(payload)
                    })
                })
                .ok_or_else(|| closed("turn.injection.user_committed")),
            envelope = system.recv() => envelope
                .map(|envelope| {
                    sequence_event(envelope, |payload, _, _| {
                        BusEvent::SystemInjectionCommitted(payload)
                    })
                })
                .ok_or_else(|| closed("turn.injection.system_committed")),
        }
    }
}

#[cfg(not(feature = "tui"))]
async fn fill_injection_committed_heads(
    user: &mut EventReceiver<UserInjectionCommittedEvent>,
    system: &mut EventReceiver<SystemInjectionCommittedEvent>,
    heads: &mut InjectionCommitHeads,
) {
    if heads.user.is_none() {
        if let Some(envelope) = try_recv(user).await {
            heads.user = Some(sequence_event(envelope, |payload, _, _| {
                BusEvent::UserInjectionCommitted(payload)
            }));
        }
    }
    if heads.system.is_none() {
        if let Some(envelope) = try_recv(system).await {
            heads.system = Some(sequence_event(envelope, |payload, _, _| {
                BusEvent::SystemInjectionCommitted(payload)
            }));
        }
    }
}

/// Polls one subscription once: a queued envelope wins over the immediately ready fallback, so a
/// ready head is retained without blocking or dropping it (`CTR-EVT-02`).
async fn try_recv<T: Send + Sync + 'static>(
    receiver: &mut EventReceiver<T>,
) -> Option<EventEnvelope<T>> {
    tokio::select! {
        biased;
        envelope = receiver.recv() => envelope,
        _ = std::future::ready(()) => None,
    }
}

async fn append_ready_through<T, F>(
    receiver: &mut EventReceiver<T>,
    cutoff: u64,
    ready: &mut Vec<SequencedBusEvent>,
    pending: &mut Vec<SequencedBusEvent>,
    make_event: F,
)
where
    T: Send + Sync + 'static,
    F: Fn(Arc<T>, ScopeId, String) -> BusEvent + Copy,
{
    while let Some(envelope) = try_recv(receiver).await {
        let event = sequence_event(envelope, make_event);
        if event.id <= cutoff {
            ready.push(event);
        } else {
            pending.push(event);
            break;
        }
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
    use rcode_protocol::operation_message_kinds;
    use rcode_protocol::{
        keys, ActivityStatus, AgentContextState, AgentEventOwner, AgentId, ContextMode,
        DialogMessage, FinishReason, InjectionTarget, LlmResponseChunkEvent,
        LlmResponseCompletedEvent, OperationMessage, OperationSource, SessionId,
        SessionMetadataUpdatedEvent, SubagentCompletedEvent, TokenUsage, ToolPresentation,
        ToolPresentationMode, ToolPresentationStatus, ToolPreview, ToolPreviewKind,
        TurnCompletionStatus, TurnId, TurnStartedEvent, UserInjectionCommittedEvent,
        SystemInjectionCommittedEvent,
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
            operation_id: None,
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
            operation_id: None,
        }
    }

    fn tool_output() -> ToolPresentation {
        ToolPresentation {
            session_id: session(),
            agent_id: agent(),
            turn_id: turn(),
            execution_id: "exec-1".to_string(),
            call_id: "call-1".to_string(),
            name: "tool".to_string(),
            title: "tool".to_string(),
            summary: "out".to_string(),
            is_root: true,
            truncated: false,
            revision: 0,
            mode: ToolPresentationMode::Inline,
            status: ToolPresentationStatus::Running,
            references: Vec::new(),
            parent_execution_id: None,
            content: Some("out".to_string()),
            duration_ms: None,
            turn_interval: None,
            preview: None,
            result_segments: Vec::new(),
            result_header_suffix: None,
            target: None,
            hook_rewritten: false,
            consumed_report_execution_ids: Vec::new(),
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
            BusEvent::ToolPresentation(event) => match (&event.preview, &event.content) {
                (Some(preview), _) => format!("tool:{}", preview.message),
                (None, Some(content)) => format!("tool:{content}"),
                (None, None) => format!("tool:{}", event.title),
            },
            BusEvent::TurnStarted(_) => "turn.started".to_string(),
            BusEvent::TurnCompleted(_) => "turn.completed".to_string(),
            BusEvent::SessionMetadataUpdated(meta) => {
                format!("metadata:{}", meta.session_id.0)
            }
            BusEvent::ConfigReloaded => "config.reloaded".to_string(),
            BusEvent::ModelsUpdated(event) => format!("models.updated:{}", event.provider_id),

            BusEvent::SubagentSpawned(event) => format!("spawn:{}", event.child_agent_id.0),
            BusEvent::SubagentCompleted(event) => format!("subagent:{}", event.child_agent_id.0),
            BusEvent::UserInjectionCommitted(event) => format!("commit:{}", event.id),
            BusEvent::SystemInjectionCommitted(event) => format!("system-commit:{}", event.id),
            BusEvent::OperationMessage(message) => format!("operation:{}", message.content),
            _ => "unexpected".to_string(),
        }
    }
    #[tokio::test]
    async fn operation_message_snapshot_delivers_preceding_state_and_child_events_first() {
        let (scope, mut events) = streams();
        let child_scope = scope.fork();
        let child_turn_scope = child_scope.fork();
        publish(
            &scope,
            &topics::SESSION_METADATA_UPDATED,
            SessionMetadataUpdatedEvent {
                meta: SessionMeta {
                    session_id: session(),
                    title: Some("updated".to_string()),
                    directory: None,
                    created_at_ms: 1,
                    tags: Vec::new(),
                    metadata: Default::default(),
                    extra: Default::default(),
                },
                operation_id: None,
            },
        )
        .await;
        publish(
            &scope,
            &rcode_core::TOPIC_CONFIG_RELOADED,
            ConfigReloadedEvent {
                previous_version: 1,
                new_version: 2,
                changed_sections: Vec::new(),
            },
        )
        .await;
        publish(
            &scope,
            &topics::MODELS_UPDATED,
            ModelCatalogUpdatedEvent {
                provider_id: "provider-a".to_string(),
                generation: 1,
                count: 2,
            },
        )
        .await;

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
                operation_id: None,
            },
        )
        .await;
        publish(&child_turn_scope, &topics::LLM_RESPONSE_CHUNK, chunk("child-answer")).await;
        publish(
            &scope,
            &topics::OPERATION_MESSAGE,
            OperationMessage::background(
                OperationSource::Internal,
                ActivityStatus::Succeeded,
                operation_message_kinds::SESSION_CREATE,
                "done".to_string(),
            ),
        )
        .await;
        publish(&scope, &topics::SESSION_TURN_STARTED, started()).await;

        let ready = events
            .drain_operation_messages()
            .await
            .expect("snapshot is drained");
        assert_eq!(
            ready.into_iter().map(|event| label(event.event)).collect::<Vec<_>>(),
            vec![
                "metadata:session-1",
                "config.reloaded",
                "models.updated:provider-a",
                "chunk:child-answer",
                "subagent:agent-1",
                "operation:done",
            ]
        );

        assert!(matches!(
            events.next().await.expect("stream remains open").expect("later event").event,
            BusEvent::TurnStarted(_)
        ));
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

    /// A parent launch preview replacement and child spawn keep their sequence ahead of queued
    /// child tool activity, without broadly prioritizing spawn over unrelated events.
    #[tokio::test]
    async fn spawn_precedes_queued_child_tool_activity_after_parent_launch_preview_update() {
        let (scope, mut events) = streams();
        let session_scope = scope.fork();
        let root_agent_scope = session_scope.fork();
        let root_turn_scope = root_agent_scope.fork();
        let child_scope = root_turn_scope.fork();
        let child_turn_scope = child_scope.fork();
        let parent = AgentId::new("parent");
        let child = agent();

        let mut launch = tool_output();
        launch.agent_id = parent.clone();
        launch.content = None;
        launch.preview = Some(ToolPreview {
            title: "Launch".to_string(),
            message: "launch".to_string(),
            max_lines: 2,
            kind: ToolPreviewKind::Tool,
        });
        publish(
            &root_turn_scope,
            &topics::TOOL_PRESENTATION_UPDATED,
            launch,
        )
        .await;
        publish(
            &child_scope,
            &topics::AGENT_SUBAGENT_SPAWNED,
            SubagentSpawnedEvent {
                session_id: session(),
                parent_agent_id: parent,
                child_agent_id: child.clone(),
                depth: 1,
                context_mode: rcode_protocol::ContextMode::Isolated,
                task_summary: "preview child".to_string(),
                operation_id: None,
            },
        )
        .await;
        publish(&child_turn_scope, &topics::LLM_THINKING_CHUNK, thinking("A")).await;
        publish(&child_turn_scope, &topics::LLM_RESPONSE_CHUNK, chunk("X")).await;
        let mut child_tool = tool_output();
        child_tool.agent_id = child;
        child_tool.execution_id = "exec-child".to_string();
        child_tool.call_id = "call-child".to_string();
        child_tool.name = "read".to_string();
        child_tool.title = "read".to_string();
        child_tool.is_root = false;
        child_tool.content = None;
        child_tool.preview = Some(ToolPreview {
            title: "Read".to_string(),
            message: "child-tool".to_string(),
            max_lines: 1,
            kind: ToolPreviewKind::Tool,
        });
        publish(
            &child_turn_scope,
            &topics::TOOL_PRESENTATION_STARTED,
            child_tool,
        )
        .await;

        assert_eq!(
            take(&mut events, 5).await,
            vec![
                "tool:launch".to_string(),
                "spawn:agent-1".to_string(),
                "thinking:A".to_string(),
                "chunk:X".to_string(),
                "tool:child-tool".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn ready_lifecycle_events_merge_by_envelope_id() {
        let (scope, mut events) = streams();
        let session_id = session();
        publish(
            &scope,
            &topics::SESSION_DELETED,
            SessionDeletedEvent {
                session_id: session_id.clone(),
                operation_id: None,
            },
        )
        .await;
        publish(
            &scope,
            &topics::SESSION_CREATED,
            SessionCreatedEvent {
                meta: SessionMeta {
                    session_id,
                    title: Some("new generation".to_string()),
                    directory: None,
                    created_at_ms: 1,
                    tags: Vec::new(),
                    metadata: Default::default(),
                    extra: Default::default(),
                },
                scope_id: scope.id(),
                operation_id: None,
            },
        )
        .await;

        let deleted = events
            .next()
            .await
            .expect("stream is open")
            .expect("deletion is delivered");
        let created = events
            .next()
            .await
            .expect("stream is open")
            .expect("creation is delivered");
        assert!(matches!(deleted.event, BusEvent::SessionDeleted(_)));
        assert!(matches!(created.event, BusEvent::SessionCreated(_)));
        assert!(deleted.id < created.id);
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
        publish(&scope, &topics::TOOL_PRESENTATION_UPDATED, tool_output()).await;
        publish(&scope, &topics::SESSION_TURN_COMPLETED, turn_completed()).await;

        assert_eq!(
            take(&mut events, 2).await,
            vec!["tool:out".to_string(), "turn.completed".to_string()]
        );
    }

    /// Ready presentation events merge with answer chunks and thinking by envelope id.
    #[tokio::test]
    async fn ready_tool_presentations_merge_between_queued_answer_events() {
        let (scope, mut events) = streams();
        publish(&scope, &topics::LLM_THINKING_CHUNK, thinking("A")).await;
        let mut started = tool_output();
        started.content = Some("started".to_string());
        publish(&scope, &topics::TOOL_PRESENTATION_STARTED, started).await;
        let mut updated = tool_output();
        updated.content = Some("updated".to_string());
        publish(&scope, &topics::TOOL_PRESENTATION_UPDATED, updated).await;
        let mut completed_tool = tool_output();
        completed_tool.content = Some("completed".to_string());
        publish(&scope, &topics::TOOL_PRESENTATION_COMPLETED, completed_tool).await;
        publish(&scope, &topics::LLM_RESPONSE_CHUNK, chunk("B")).await;

        assert_eq!(
            take(&mut events, 5).await,
            vec![
                "thinking:A".to_string(),
                "tool:started".to_string(),
                "tool:updated".to_string(),
                "tool:completed".to_string(),
                "chunk:B".to_string(),
            ]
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
                operation_id: None,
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
                operation_id: None,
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
                operation_id: None,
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

    #[cfg(feature = "tui")]
    #[tokio::test]
    async fn committed_injection_waits_behind_queued_chunks_in_envelope_order() {
        let (scope, mut events) = streams();
        publish(&scope, &topics::LLM_RESPONSE_CHUNK, chunk("first")).await;
        publish(&scope, &topics::LLM_RESPONSE_CHUNK, chunk("second")).await;
        publish(
            &scope,
            &topics::TURN_INJECTION_USER_COMMITTED,
            UserInjectionCommittedEvent {
                target: InjectionTarget {
                    session_id: session(),
                    agent_id: agent(),
                    execution_id: "exec-root".to_string(),
                },
                id: "injection-1".to_string(),
                source_id: "daemon".to_string(),
                content: "committed".to_string(),
            },
        )
        .await;
        publish(&scope, &topics::LLM_RESPONSE_CHUNK, chunk("after")).await;

        assert_eq!(
            take(&mut events, 4).await,
            vec![
                "chunk:first".to_string(),
                "chunk:second".to_string(),
                "commit:injection-1".to_string(),
                "chunk:after".to_string(),
            ]
        );
    }

    #[cfg(feature = "tui")]
    #[tokio::test]
    async fn committed_user_and_system_injections_follow_envelope_order() {
        let (scope, mut events) = streams();
        let target = InjectionTarget {
            session_id: session(),
            agent_id: agent(),
            execution_id: "exec-root".to_string(),
        };
        publish(
            &scope,
            &topics::TURN_INJECTION_USER_COMMITTED,
            UserInjectionCommittedEvent {
                target: target.clone(),
                id: "u-1".to_string(),
                source_id: "daemon".to_string(),
                content: "user first".to_string(),
            },
        )
        .await;
        publish(
            &scope,
            &topics::TURN_INJECTION_SYSTEM_COMMITTED,
            SystemInjectionCommittedEvent {
                target: target.clone(),
                id: "s-1".to_string(),
                source_id: "daemon".to_string(),
                content: "system second".to_string(),
            },
        )
        .await;
        publish(&scope, &topics::LLM_RESPONSE_CHUNK, chunk("between")).await;
        publish(
            &scope,
            &topics::TURN_INJECTION_SYSTEM_COMMITTED,
            SystemInjectionCommittedEvent {
                target: target.clone(),
                id: "s-2".to_string(),
                source_id: "daemon".to_string(),
                content: "system fourth".to_string(),
            },
        )
        .await;
        publish(
            &scope,
            &topics::TURN_INJECTION_USER_COMMITTED,
            UserInjectionCommittedEvent {
                target,
                id: "u-2".to_string(),
                source_id: "daemon".to_string(),
                content: "user fifth".to_string(),
            },
        )
        .await;

        assert_eq!(
            take(&mut events, 5).await,
            vec![
                "commit:u-1".to_string(),
                "system-commit:s-1".to_string(),
                "chunk:between".to_string(),
                "system-commit:s-2".to_string(),
                "commit:u-2".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn envelope_owner_survives_sequencing_and_child_answer_staging() {
        let scope = Scope::new_root(ConfigDocument::new());
        let session_id = session();
        let root_agent = AgentId::new(format!("{}.agent-0", session_id.0));
        let session_scope = scope.fork();
        let root_agent_scope = session_scope.fork();
        root_agent_scope.set_local(
            &keys::AGENT_CONTEXT,
            AgentContextState {
                session_id: session_id.clone(),
                agent_id: root_agent.clone(),
                parent_agent_id: None,
                depth: 0,
                context_mode: ContextMode::Isolated,
                allowed_tools: None,
                role: None,
            },
        );
        let root_iteration_scope = root_agent_scope.fork().fork().fork();
        let child_scope = root_agent_scope.fork();
        let child_agent = AgentId::new("child-1");
        child_scope.set_local(
            &keys::AGENT_CONTEXT,
            AgentContextState {
                session_id: session_id.clone(),
                agent_id: child_agent.clone(),
                parent_agent_id: Some(root_agent.clone()),
                depth: 1,
                context_mode: ContextMode::Isolated,
                allowed_tools: None,
                role: None,
            },
        );
        let child_turn_scope = child_scope.fork();
        let mut events = EventStreams::subscribe(&scope).expect("streams subscribe");

        let mut root_tool = tool_output();
        root_tool.agent_id = root_agent.clone();
        publish(
            &root_iteration_scope,
            &topics::TOOL_PRESENTATION_STARTED,
            root_tool,
        )
        .await;
        let delivered = events
            .next()
            .await
            .expect("stream is open")
            .expect("tool event delivered");
        let owner = delivered
            .owner
            .as_ref()
            .and_then(|owner| owner.downcast_ref::<AgentEventOwner>())
            .expect("root tool owner captured");
        assert_eq!(
            owner,
            &AgentEventOwner {
                session_id: session_id.clone(),
                agent_id: root_agent.clone(),
                is_root: true,
            }
        );
        assert!(matches!(delivered.event, BusEvent::ToolPresentation(_)));

        publish(
            &child_turn_scope,
            &topics::LLM_RESPONSE_CHUNK,
            LlmResponseChunkEvent {
                session_id: session_id.clone(),
                agent_id: child_agent.clone(),
                llm_call_id: None,
                turn_id: turn(),
                delta: "child-answer".to_string(),
            },
        )
        .await;
        publish(
            &child_scope,
            &topics::AGENT_SUBAGENT_COMPLETED,
            SubagentCompletedEvent {
                session_id: session_id.clone(),
                parent_agent_id: root_agent,
                child_agent_id: child_agent.clone(),
                status: TurnCompletionStatus::Completed,
                output: "done".to_string(),
                total_usage: TokenUsage::default(),
                turn_metrics: None,
                operation_id: None,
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

        let staged_chunk = events
            .next()
            .await
            .expect("stream is open")
            .expect("staged child chunk");
        let owner = staged_chunk
            .owner
            .as_ref()
            .and_then(|owner| owner.downcast_ref::<AgentEventOwner>())
            .expect("marked child LLM owner survives staging");
        assert_eq!(
            owner,
            &AgentEventOwner {
                session_id: session_id.clone(),
                agent_id: child_agent.clone(),
                is_root: false,
            }
        );
        assert!(matches!(staged_chunk.event, BusEvent::LlmChunk(_)));

        let staged_terminal = events
            .next()
            .await
            .expect("stream is open")
            .expect("staged child terminal");
        assert!(
            staged_terminal.owner.is_none(),
            "unmarked subagent terminal remains unowned while preserving marked LLM ownership and order"
        );
        assert!(matches!(
            staged_terminal.event,
            BusEvent::SubagentCompleted(_)
        ));
    }
}

#[cfg(all(test, not(feature = "tui")))]
mod plain_tests {
    use super::*;
    use rcode_core::{ConfigDocument, EventTopic};
    use rcode_protocol::topics;
    use rcode_protocol::{
        AgentId, InjectionTarget, SessionId, SystemInjectionCommittedEvent,
        UserInjectionCommittedEvent,
    };

    fn target() -> InjectionTarget {
        let session_id = SessionId::new("session-1");
        InjectionTarget {
            session_id,
            agent_id: AgentId::new("agent-1"),
            execution_id: "exec-root".to_string(),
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

    fn label(event: BusEvent) -> String {
        match event {
            BusEvent::UserInjectionCommitted(event) => format!("user:{}", event.id),
            BusEvent::SystemInjectionCommitted(event) => format!("system:{}", event.id),
            _ => "unexpected".to_string(),
        }
    }

    async fn take(events: &mut EventStreams, count: usize) -> Vec<String> {
        let mut labels = Vec::with_capacity(count);
        for _ in 0..count {
            labels.push(label(
                events
                    .next()
                    .await
                    .expect("stream is open")
                    .expect("an event")
                    .event,
            ));
        }
        labels
    }

    #[tokio::test]
    async fn committed_user_and_system_injections_follow_envelope_order() {
        let scope = Scope::new_root(ConfigDocument::new());
        let mut events = EventStreams::subscribe(&scope).expect("streams subscribe");
        let target = target();
        publish(
            &scope,
            &topics::TURN_INJECTION_USER_COMMITTED,
            UserInjectionCommittedEvent {
                target: target.clone(),
                id: "u-1".to_string(),
                source_id: "daemon".to_string(),
                content: "user first".to_string(),
            },
        )
        .await;
        publish(
            &scope,
            &topics::TURN_INJECTION_SYSTEM_COMMITTED,
            SystemInjectionCommittedEvent {
                target: target.clone(),
                id: "s-1".to_string(),
                source_id: "daemon".to_string(),
                content: "system second".to_string(),
            },
        )
        .await;
        publish(
            &scope,
            &topics::TURN_INJECTION_SYSTEM_COMMITTED,
            SystemInjectionCommittedEvent {
                target: target.clone(),
                id: "s-2".to_string(),
                source_id: "daemon".to_string(),
                content: "system third".to_string(),
            },
        )
        .await;
        publish(
            &scope,
            &topics::TURN_INJECTION_USER_COMMITTED,
            UserInjectionCommittedEvent {
                target,
                id: "u-2".to_string(),
                source_id: "daemon".to_string(),
                content: "user fourth".to_string(),
            },
        )
        .await;

        assert_eq!(
            take(&mut events, 4).await,
            vec![
                "user:u-1".to_string(),
                "system:s-1".to_string(),
                "system:s-2".to_string(),
                "user:u-2".to_string(),
            ]
        );
    }
}
