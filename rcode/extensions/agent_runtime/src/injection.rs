//! Shared injection admission and committed delivery.
//!
//! Ordinary live input uses one bounded, withdrawable, deadline-aware FIFO per execution role.
//! Mandatory background reports use durable owner-context identity without entering those
//! withdrawable queues. Both policies share the per-agent history write fence, the retained
//! ordered write path in `SettlementRegistry`, append-receipt reconciliation, and commit
//! authority; mandatory report publication occurs outside all store and fence locks. Ordinary
//! committed entries stage and publish role-specific user or system committed events only after
//! history reconciliation verifies the complete claim; mandatory reports never take that path.
//!
//! Spec: PROTO-API-01, PROTO-API-03, PROTO-API-06, AGT-API-04

use crate::util::{lock_or_recover, now_ms};
use crate::SOURCE;
use futures_util::FutureExt;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::topics;
use rcode_protocol::{
    AgentId, BgTaskReport, DialogMessage, InjectionRequest, InjectionRole, InjectionTarget,
    PendingInjection, Role, SessionLease, SystemInjectionCommittedEvent, TurnInjectionStatus,
    TurnInjectionUpdatedEvent, UserInjectionCommittedEvent,
};
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{watch, OwnedMutexGuard};
use tokio::time::Instant;
use uuid::Uuid;

/// Per-role pending FIFO bound for one execution (`PROTO-API-06`).
///
/// The protocol defines no shared injection-queue capacity constant; both role queues stay
/// independently bounded by this fixed limit and overflow never evicts an existing entry.
pub(crate) const INJECTION_QUEUE_CAPACITY: usize = 64;

/// One pending entry plus its execution-local monotonic deadline.
struct QueuedInjection {
    pending: PendingInjection,
    deadline: Option<Instant>,
    /// Set once an iteration race resolved this entry's deadline. The entry cannot interrupt a
    /// later race; claims remove it entirely.
    interrupting_emitted: bool,
}

/// Metadata-only ledger entry for a claimed append. The queue keeps no copy of message bodies.
struct InFlightInjection {
    id: String,
    source_id: String,
    /// True while an owned `AppendCommitGuard` owns the append outcome.
    owned: bool,
}

struct QueueState {
    open: bool,
    closed_announced: bool,
    next_sequence: u64,
    system: VecDeque<QueuedInjection>,
    user: VecDeque<QueuedInjection>,
    in_flight: VecDeque<InFlightInjection>,
    capacity: usize,
    earliest_unfired_deadline: Option<Instant>,
    outbox: VecDeque<TurnInjectionUpdatedEvent>,
}

impl QueueState {
    fn has_pending(&self) -> bool {
        !self.system.is_empty() || !self.user.is_empty()
    }
}

/// Outcome of the post-iteration atomic claim/close step.
pub(crate) enum ClaimOutcome {
    /// Pending entries were claimed in delivery order (system FIFO then user FIFO), possibly
    /// empty when admission stays open.
    Claimed(Vec<PendingInjection>),
    /// Admission is closed: either no work remained on a final response, or an earlier terminal
    /// close already ran.
    Closed,
}

/// Outcome of racing one iteration future against pending deadlines.
pub(crate) enum IterationRace<T> {
    /// The iteration future was polled and produced output; a legitimately observed completion is
    /// preserved rather than discarded.
    Completed(T),
    /// A still-pending deadline was due and resolved before polling fresh work for this race; the
    /// supplied iteration scope was cancelled first.
    Interrupted,
    /// Explicit cancellation of the supplied scope was observed before polling fresh work; wins
    /// over deadline and completion.
    Cancelled,
    /// The queue was already closed; the supplied iteration scope was cancelled.
    Closed,
}

/// Private per-execution injection queue shared through `Arc` with its close guard and registry.
pub(crate) struct InjectionQueue {
    target: InjectionTarget,
    scope: Scope,
    state: Mutex<QueueState>,
    wakeup: watch::Sender<u64>,
    publish_order: Mutex<()>,
}

/// RAII owner that closes admission and fails unstarted entries when an execution drops.
///
/// Starts owned by the execution future. Started appends transfer their own `AppendCommitGuard`
/// into retained append futures; closing admission defers `Closed` until those guards resolve.
#[must_use = "dropping the close guard closes injection admission and fails unstarted entries"]
pub(crate) struct InjectionCloseGuard {
    queue: Arc<InjectionQueue>,
}

impl Drop for InjectionCloseGuard {
    fn drop(&mut self) {
        self.queue.close();
    }
}

impl Drop for InjectionQueue {
    fn drop(&mut self) {
        // Safety net when a guard was forgotten; `close` is idempotent.
        self.close();
    }
}

/// Owned outcome authority for one started append.
///
/// Transferred into the retained append future by the loop. `finish(true)` reports `Inserted`,
/// `finish(false)` reports `Failed`, and dropping before either fails the append.
pub(crate) struct AppendCommitGuard {
    queue: Option<Arc<InjectionQueue>>,
    target: InjectionTarget,
    id: String,
    source_id: String,
}

impl AppendCommitGuard {
    /// Exact execution target this append belongs to.
    pub(crate) fn target(&self) -> &InjectionTarget {
        &self.target
    }

    /// Exact admitted entry ID this append commits.
    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    /// Trusted operation source that admitted this entry.
    pub(crate) fn source_id(&self) -> &str {
        &self.source_id
    }

    /// Reports the actual append outcome from the committed write result.
    pub(crate) fn finish(mut self, success: bool) {
        if let Some(queue) = self.queue.take() {
            queue.resolve_append(&self.id, success);
        }
    }
}

impl Drop for AppendCommitGuard {
    fn drop(&mut self) {
        if let Some(queue) = self.queue.take() {
            queue.resolve_append(&self.id, false);
        }
    }
}

/// Per-agent ordered history write fence shared by tool batches, ordinary live injections,
/// standalone history appends, and mandatory durable background reports.
///
/// A live native-request boundary can stage mandatory reports until the request's assistant and
/// ordered batch settlement finish (or the request abandons). Waiting reports take priority over
/// a newly opening boundary so a report committed during one request is applied before the next
/// request reads history instead of starving behind back-to-back iterations.
///
/// Spec: PROTO-API-01, PROTO-API-06, AGT-API-04
#[derive(Default)]
pub(crate) struct HistoryWriteFence {
    agents: Mutex<HashMap<AgentId, Arc<AgentFence>>>,
}

#[derive(Default)]
struct BoundaryState {
    active: usize,
    waiting_reports: usize,
}

struct AgentFence {
    write: Arc<tokio::sync::Mutex<()>>,
    state: Mutex<BoundaryState>,
    wake: watch::Sender<u64>,
}

struct ReportWriteTicket {
    agent: Option<Arc<AgentFence>>,
}

impl ReportWriteTicket {
    fn new(agent: Arc<AgentFence>) -> Self {
        {
            let mut state = lock_or_recover(&agent.state);
            state.waiting_reports = state.waiting_reports.saturating_add(1);
        }
        agent
            .wake
            .send_modify(|version| *version = version.wrapping_add(1));
        Self { agent: Some(agent) }
    }

    fn release(&mut self) {
        let Some(agent) = self.agent.take() else {
            return;
        };
        {
            let mut state = lock_or_recover(&agent.state);
            state.waiting_reports = state.waiting_reports.saturating_sub(1);
        }
        agent
            .wake
            .send_modify(|version| *version = version.wrapping_add(1));
    }
}

impl Drop for ReportWriteTicket {
    fn drop(&mut self) {
        self.release();
    }
}

/// RAII native-request history boundary.
///
/// Dropping the guard releases staged mandatory report writers on every terminal path,
/// including cancellation and abandonment.
#[must_use = "dropping the boundary guard releases staged mandatory report writes"]
pub(crate) struct HistoryBoundaryGuard {
    agent: Arc<AgentFence>,
}

impl Drop for HistoryBoundaryGuard {
    fn drop(&mut self) {
        {
            let mut state = lock_or_recover(&self.agent.state);
            state.active = state.active.saturating_sub(1);
        }
        self.agent
            .wake
            .send_modify(|version| *version = version.wrapping_add(1));
    }
}

impl HistoryWriteFence {
    fn agent(&self, agent_id: &AgentId) -> Arc<AgentFence> {
        Arc::clone(
            lock_or_recover(&self.agents)
                .entry(agent_id.clone())
                .or_insert_with(|| {
                    let (wake, _) = watch::channel(0u64);
                    Arc::new(AgentFence {
                        write: Arc::new(tokio::sync::Mutex::new(())),
                        state: Mutex::new(BoundaryState::default()),
                        wake,
                    })
                }),
        )
    }

    /// Returns the per-agent async mutex serializing ordered history writes.
    pub(crate) fn gate(&self, agent_id: &AgentId) -> Arc<tokio::sync::Mutex<()>> {
        Arc::clone(&self.agent(agent_id).write)
    }

    /// Acquires the per-agent write fence; the guard keeps the fence until dropped.
    pub(crate) async fn lock(&self, agent_id: &AgentId) -> OwnedMutexGuard<()> {
        self.gate(agent_id).lock_owned().await
    }

    /// Opens a native-request boundary for `agent_id`.
    ///
    /// Acquires the write fence before activating, so an in-flight write completes before the
    /// provider request reads history. Mandatory reports arriving while the guard lives are
    /// staged until the guard drops. Nested boundaries on the same exact agent are counted.
    ///
    /// Spec: PROTO-API-01, AGT-API-04
    pub(crate) async fn begin_boundary(&self, agent_id: &AgentId) -> HistoryBoundaryGuard {
        let agent = self.agent(agent_id);
        let mut changed = agent.wake.subscribe();
        loop {
            let write = Arc::clone(&agent.write).lock_owned().await;
            let activated = {
                let mut state = lock_or_recover(&agent.state);
                if state.active > 0 || state.waiting_reports == 0 {
                    state.active = state.active.saturating_add(1);
                    true
                } else {
                    false
                }
            };
            if activated {
                agent
                    .wake
                    .send_modify(|version| *version = version.wrapping_add(1));
                drop(write);
                return HistoryBoundaryGuard { agent };
            }
            drop(write);
            let _ = changed.changed().await;
        }
    }

    /// Acquires the write fence for a mandatory report only after all active native-request
    /// boundaries for the exact owner agent have released.
    async fn lock_report_write(&self, agent_id: &AgentId) -> OwnedMutexGuard<()> {
        let agent = self.agent(agent_id);
        let mut ticket = ReportWriteTicket::new(Arc::clone(&agent));
        let mut changed = agent.wake.subscribe();
        loop {
            let blocked = lock_or_recover(&agent.state).active != 0;
            if blocked {
                let _ = changed.changed().await;
                continue;
            }
            let write = Arc::clone(&agent.write).lock_owned().await;
            if lock_or_recover(&agent.state).active == 0 {
                ticket.release();
                return write;
            }
            drop(write);
            let _ = changed.changed().await;
        }
    }
}

/// Admission policy of one delivery in the shared injection layer.
///
/// Spec: PROTO-API-01, PROTO-API-06, AGT-API-04
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DeliveryPolicy {
    /// Ordinary live execution input: bounded, withdrawable, and deadline-aware.
    Ordinary,
    /// Mandatory durable owner-context report: never withdrawable, expirable, or dependent on a
    /// live execution target.
    MandatoryReport,
}

/// Completion authority for one mandatory durable report delivery.
///
/// `is_committed` is checked under the shared history fence before appending, and
/// `mark_committed` is called only after the exact append receipt confirms retention.
///
/// Spec: PROTO-API-01, PROTO-API-06, AGT-API-04
pub(crate) trait MandatoryReportCommit: Send + Sync + 'static {
    /// The exact validated terminal report this delivery commits.
    fn report(&self) -> &BgTaskReport;
    /// Whether this exact report is already durably committed in this session incarnation.
    fn is_committed(&self) -> bool;
    /// Marks the report committed while the shared history fence is held.
    fn mark_committed(&self, appended: bool);
    /// Whether this attempt appended a new durable report row.
    fn was_appended(&self) -> bool;
    /// Publishes the durably committed report outside all history/store locks.
    fn publish(self: Arc<Self>) -> Pin<Box<dyn Future<Output = ()> + Send>>;
}

/// Completion authority carried by one typed delivery envelope.
pub(crate) enum DeliveryCommit {
    /// Ordinary live injection committed by its queue guard.
    Ordinary(AppendCommitGuard),
    /// Mandatory durable background report.
    MandatoryReport(Arc<dyn MandatoryReportCommit>),
}

/// Typed delivery admission consumed by the shared retained commit path.
pub(crate) struct DeliveryEnvelope {
    pub(crate) policy: DeliveryPolicy,
    pub(crate) agent_id: AgentId,
    pub(crate) message: DialogMessage,
    pub(crate) commit: DeliveryCommit,
}

impl DeliveryEnvelope {
    pub(crate) fn ordinary(
        agent_id: AgentId,
        message: DialogMessage,
        guard: AppendCommitGuard,
    ) -> Self {
        Self {
            policy: DeliveryPolicy::Ordinary,
            agent_id,
            message,
            commit: DeliveryCommit::Ordinary(guard),
        }
    }

    pub(crate) fn mandatory_report(
        agent_id: AgentId,
        message: DialogMessage,
        commit: Arc<dyn MandatoryReportCommit>,
    ) -> Self {
        Self {
            policy: DeliveryPolicy::MandatoryReport,
            agent_id,
            message,
            commit: DeliveryCommit::MandatoryReport(commit),
        }
    }
}

/// Builds the retained ordered write future shared by ordinary live injections and mandatory
/// durable reports.
///
/// The caller retains this future in `SettlementRegistry`, so dropping the waiter never loses
/// the lease-owned write or its receipt resolution. Both policies take the same per-agent
/// history fence, append with `append_message_with_receipt`, and resolve their commit authority
/// only after the receipt reconciles. Mandatory report publication runs after the fence releases.
///
/// Spec: PROTO-API-01, PROTO-API-06, AGT-API-04
pub(crate) fn retained_delivery_future(
    scope: Scope,
    lease: Arc<dyn SessionLease>,
    fence: Option<Arc<HistoryWriteFence>>,
    delivery: DeliveryEnvelope,
    recovery: Option<crate::recovery::RecoveryExecution>,
) -> Pin<Box<dyn Future<Output = CoreResult<()>> + Send + 'static>> {
    Box::pin(async move {
        let DeliveryEnvelope {
            policy,
            agent_id,
            message,
            commit,
        } = delivery;
        let mut publication: Option<Arc<dyn MandatoryReportCommit>> = None;
        match (policy, commit) {
            (DeliveryPolicy::Ordinary, DeliveryCommit::Ordinary(guard)) => {
                let _fence = match fence.as_ref() {
                    Some(fence) => Some(fence.lock(&agent_id).await),
                    None => None,
                };
                live_delivery_under_fence(scope, lease, agent_id, message, guard, recovery)
                    .await?;
            }
            (DeliveryPolicy::MandatoryReport, DeliveryCommit::MandatoryReport(commit)) => {
                let _fence = match fence.as_ref() {
                    Some(fence) => Some(fence.lock_report_write(&agent_id).await),
                    None => None,
                };
                if report_delivery_under_fence(&lease, &agent_id, message, Arc::clone(&commit))
                    .await?
                {
                    publication = Some(commit);
                }
            }
            _ => {
                return Err(CoreError::Config(
                    "injection delivery policy does not match its commit authority".to_string(),
                ));
            }
        }
        if let Some(commit) = publication {
            commit.publish().await;
        }
        Ok(())
    })
}

pub(crate) async fn live_delivery_under_fence(
    scope: Scope,
    lease: Arc<dyn SessionLease>,
    agent_id: AgentId,
    message: DialogMessage,
    commit_guard: AppendCommitGuard,
    recovery: Option<crate::recovery::RecoveryExecution>,
) -> CoreResult<()> {
    let message = crate::runtime_state::assign_dialog_id(message);
    let injection_id = commit_guard.id().to_string();
    let committed_event = ordinary_injection_committed_event(&commit_guard, &message);
    let fallback_message = recovery.is_none().then(|| message.clone());
    let receipt = match lease
        .append_message_with_receipt(&agent_id, message)
        .await
    {
        Ok(receipt) => receipt,
        Err(error) => {
            commit_guard.finish(false);
            return Err(error);
        }
    };
    if let Some(recovery) = recovery {
        let outcome = match recovery
            .record_injection_append_receipt_outcome(&injection_id, receipt)
            .await
        {
            Ok(outcome) => outcome,
            Err(error) => {
                commit_guard.finish(false);
                return Err(error);
            }
        };
        if outcome == crate::recovery::InjectionAppendOutcome::Pruned {
            commit_guard.finish(false);
            return Err(injection_pruned_error());
        }
        let delivery = PendingInjectionDelivery::new(scope, commit_guard, committed_event);
        recovery
            .stage_injection_delivery(&injection_id, delivery)
            .await?;
        return Ok(());
    }
    if !receipt.removed_positions.is_empty() {
        let history = match lease.load_messages(&agent_id).await {
            Ok(history) => history,
            Err(error) => {
                commit_guard.finish(false);
                return Err(error);
            }
        };
        let retained = fallback_message
            .as_ref()
            .map(|message| {
                let marker = crate::recovery::message_injection_id(message);
                history.iter().any(|candidate| match marker {
                    Some(id) => crate::recovery::message_injection_id(candidate) == Some(id),
                    None => candidate == message,
                })
            })
            .unwrap_or(false);
        if !retained {
            commit_guard.finish(false);
            return Err(injection_pruned_error());
        }
    }
    if let Some(event) = committed_event {
        publish_ordinary_injection_committed(&scope, event).await;
    }
    commit_guard.finish(true);
    Ok(())
}

async fn report_delivery_under_fence(
    lease: &Arc<dyn SessionLease>,
    agent_id: &AgentId,
    message: DialogMessage,
    commit: Arc<dyn MandatoryReportCommit>,
) -> CoreResult<bool> {
    let message = crate::runtime_state::assign_dialog_id(message);
    if commit.is_committed() {
        return Ok(false);
    }
    let base_history = lease.load_messages(agent_id).await?;
    match crate::recovery::committed_report_state(&base_history, commit.report())? {
        crate::recovery::CommittedReportState::Present => {
            commit.mark_committed(false);
            return Ok(false);
        }
        crate::recovery::CommittedReportState::Absent => {}
    }
    let receipt = lease
        .append_message_with_receipt(agent_id, message.clone())
        .await?;
    let committed_history = lease.load_messages(agent_id).await?;
    crate::recovery::reconcile_report_append(
        &base_history,
        &message,
        &receipt,
        &committed_history,
    )?;
    commit.mark_committed(true);
    Ok(true)
}

fn injection_pruned_error() -> CoreError {
    CoreError::Config(
        "agent runtime: injection append retention removed an injected message".to_string(),
    )
}

/// One committed ordinary injection notification awaiting history-boundary verification.
///
/// User and ordinary system content publish on distinct Reliable topics only after the committed
/// history boundary verifies the complete claim. Mandatory report deliveries never construct this
/// notification.
pub(crate) enum OrdinaryInjectionCommitted {
    User(UserInjectionCommittedEvent),
    System(SystemInjectionCommittedEvent),
}

/// One committed injection notification retained until the committed history boundary verifies
/// the complete claim.
///
/// Dropping before `commit` fails the queue guard without publishing committed injection content.
pub(crate) struct PendingInjectionDelivery {
    scope: Scope,
    guard: Option<AppendCommitGuard>,
    committed_event: Option<OrdinaryInjectionCommitted>,
}

impl PendingInjectionDelivery {
    pub(crate) fn new(
        scope: Scope,
        guard: AppendCommitGuard,
        committed_event: Option<OrdinaryInjectionCommitted>,
    ) -> Self {
        Self {
            scope,
            guard: Some(guard),
            committed_event,
        }
    }

    pub(crate) async fn commit(mut self) {
        if let Some(event) = self.committed_event.take() {
            publish_ordinary_injection_committed(&self.scope, event).await;
        }
        if let Some(guard) = self.guard.take() {
            guard.finish(true);
        }
    }

    pub(crate) fn fail(mut self) {
        if let Some(guard) = self.guard.take() {
            guard.finish(false);
        }
    }
}

impl Drop for PendingInjectionDelivery {
    fn drop(&mut self) {
        if let Some(guard) = self.guard.take() {
            guard.finish(false);
        }
    }
}

fn ordinary_injection_committed_event(
    commit_guard: &AppendCommitGuard,
    message: &DialogMessage,
) -> Option<OrdinaryInjectionCommitted> {
    if !matches!(message.role, Role::User | Role::System) {
        return None;
    }
    let target = commit_guard.target().clone();
    let id = commit_guard.id().to_string();
    let source_id = commit_guard.source_id().to_string();
    let content = message.content.clone();
    Some(match message.role {
        Role::User => OrdinaryInjectionCommitted::User(UserInjectionCommittedEvent {
            target,
            id,
            source_id,
            content,
        }),
        Role::System => OrdinaryInjectionCommitted::System(SystemInjectionCommittedEvent {
            target,
            id,
            source_id,
            content,
        }),
        Role::Assistant | Role::Tool => return None,
    })
}

async fn publish_ordinary_injection_committed(scope: &Scope, event: OrdinaryInjectionCommitted) {
    match event {
        OrdinaryInjectionCommitted::User(event) => {
            crate::child_display::record_committed_injection(scope, Role::User, &event.content);
            if let Err(error) = scope
                .event_bus()
                .publish(
                    &topics::TURN_INJECTION_USER_COMMITTED,
                    scope,
                    crate::SOURCE,
                    None,
                    event,
                )
                .await
            {
                tracing::warn!(
                    error = %error.diagnostic(),
                    "failed to publish committed user injection"
                );
            }
        }
        OrdinaryInjectionCommitted::System(event) => {
            crate::child_display::record_committed_injection(scope, Role::System, &event.content);
            if let Err(error) = scope
                .event_bus()
                .publish(
                    &topics::TURN_INJECTION_SYSTEM_COMMITTED,
                    scope,
                    crate::SOURCE,
                    None,
                    event,
                )
                .await
            {
                tracing::warn!(
                    error = %error.diagnostic(),
                    "failed to publish committed system injection"
                );
            }
        }
    }
}

fn closed_error() -> CoreError {
    CoreError::Config("injection target is not live".to_string())
}

fn invalid_request_error(message: &str) -> CoreError {
    CoreError::Config(message.to_string())
}

fn entry_meta_event(
    target: &InjectionTarget,
    id: &str,
    source_id: &str,
    status: TurnInjectionStatus,
) -> TurnInjectionUpdatedEvent {
    TurnInjectionUpdatedEvent {
        target: target.clone(),
        id: Some(id.to_string()),
        source_id: Some(source_id.to_string()),
        status,
    }
}

fn entry_event(
    target: &InjectionTarget,
    entry: &PendingInjection,
    status: TurnInjectionStatus,
) -> TurnInjectionUpdatedEvent {
    entry_meta_event(target, &entry.id, &entry.source_id, status)
}

fn execution_event(
    target: &InjectionTarget,
    status: TurnInjectionStatus,
) -> TurnInjectionUpdatedEvent {
    TurnInjectionUpdatedEvent {
        target: target.clone(),
        id: None,
        source_id: None,
        status,
    }
}

/// Recomputes the earliest deadline among pending entries that have not already interrupted.
/// Callers invoke this after every mutation so waits observe a current monotonic deadline.
fn recompute_earliest_locked(state: &mut QueueState) {
    let mut earliest: Option<Instant> = None;
    for entry in state.system.iter().chain(state.user.iter()) {
        if entry.interrupting_emitted {
            continue;
        }
        let Some(deadline) = entry.deadline else {
            continue;
        };
        earliest = Some(match earliest {
            Some(current) => current.min(deadline),
            None => deadline,
        });
    }
    state.earliest_unfired_deadline = earliest;
}

/// Marks due, not-yet-interrupting entries in one FIFO and queues their `Interrupting` events.
fn mark_due(
    queue: &mut VecDeque<QueuedInjection>,
    target: &InjectionTarget,
    outbox: &mut VecDeque<TurnInjectionUpdatedEvent>,
    now: Instant,
) -> bool {
    let mut changed = false;
    for entry in queue.iter_mut() {
        if !entry.interrupting_emitted && entry.deadline.is_some_and(|deadline| deadline <= now) {
            entry.interrupting_emitted = true;
            outbox.push_back(entry_event(
                target,
                &entry.pending,
                TurnInjectionStatus::Interrupting,
            ));
            changed = true;
        }
    }
    changed
}

/// Resolves due still-pending entries for the current iteration race under the state lock.
/// Returns false when no due pending entry remains (for example because it was withdrawn first).
fn resolve_due_locked(target: &InjectionTarget, state: &mut QueueState, now: Instant) -> bool {
    let system = mark_due(&mut state.system, target, &mut state.outbox, now);
    let user = mark_due(&mut state.user, target, &mut state.outbox, now);
    let resolved = system || user;
    if resolved {
        recompute_earliest_locked(state);
    }
    resolved
}

/// Removes the newest entry of one FIFO.
fn remove_newest(
    queue: &mut VecDeque<QueuedInjection>,
    target: &InjectionTarget,
    outbox: &mut VecDeque<TurnInjectionUpdatedEvent>,
) -> Option<PendingInjection> {
    let entry = queue.pop_back()?;
    outbox.push_back(entry_event(
        target,
        &entry.pending,
        TurnInjectionStatus::Removed,
    ));
    Some(entry.pending)
}

/// Removes a pending entry matching `id`.
fn remove_matching(
    queue: &mut VecDeque<QueuedInjection>,
    target: &InjectionTarget,
    outbox: &mut VecDeque<TurnInjectionUpdatedEvent>,
    id: &str,
) -> Option<PendingInjection> {
    let index = queue.iter().position(|entry| entry.pending.id == id)?;
    let entry = queue.remove(index)?;
    outbox.push_back(entry_event(
        target,
        &entry.pending,
        TurnInjectionStatus::Removed,
    ));
    Some(entry.pending)
}

/// Seals admission, fails unstarted (pending and unowned claimed) entries in delivery order, and
/// publishes `Closed` only when no owned append guards remain. Returns false when already closed.
fn close_locked(target: &InjectionTarget, state: &mut QueueState) -> bool {
    if !state.open {
        return false;
    }
    state.open = false;
    let mut failed_in_flight = Vec::new();
    let mut kept_in_flight = VecDeque::with_capacity(state.in_flight.len());
    for entry in std::mem::take(&mut state.in_flight) {
        if entry.owned {
            kept_in_flight.push_back(entry);
        } else {
            failed_in_flight.push(entry);
        }
    }
    state.in_flight = kept_in_flight;
    let system = std::mem::take(&mut state.system);
    let user = std::mem::take(&mut state.user);
    for entry in failed_in_flight {
        state.outbox.push_back(entry_meta_event(
            target,
            &entry.id,
            &entry.source_id,
            TurnInjectionStatus::Failed,
        ));
    }
    for entry in system {
        state.outbox.push_back(entry_event(
            target,
            &entry.pending,
            TurnInjectionStatus::Failed,
        ));
    }
    for entry in user {
        state.outbox.push_back(entry_event(
            target,
            &entry.pending,
            TurnInjectionStatus::Failed,
        ));
    }
    state.earliest_unfired_deadline = None;
    if state.in_flight.is_empty() {
        state.closed_announced = true;
        state.outbox.push_back(execution_event(target, TurnInjectionStatus::Closed));
    }
    true
}

impl InjectionQueue {
    pub(crate) fn scope(&self) -> &Scope {
        &self.scope
    }

    /// Opens one execution's live injection queue and publishes `Opened` before returning.
    ///
    /// Callers must hold their registry write lock across `open` plus installation so discovery
    /// cannot observe the target before insert, and `Opened` precedes every mutation.
    pub(crate) fn open(target: InjectionTarget, scope: Scope) -> (Arc<Self>, InjectionCloseGuard) {
        Self::new(target, scope, INJECTION_QUEUE_CAPACITY)
    }

    fn new(
        target: InjectionTarget,
        scope: Scope,
        capacity: usize,
    ) -> (Arc<Self>, InjectionCloseGuard) {
        let (wakeup, _) = watch::channel(0u64);
        let queue = Arc::new(Self {
            target,
            scope,
            state: Mutex::new(QueueState {
                open: true,
                closed_announced: false,
                next_sequence: 0,
                system: VecDeque::new(),
                user: VecDeque::new(),
                in_flight: VecDeque::new(),
                capacity,
                earliest_unfired_deadline: None,
                outbox: VecDeque::new(),
            }),
            wakeup,
            publish_order: Mutex::new(()),
        });
        queue.publish_event(execution_event(
            &queue.target,
            TurnInjectionStatus::Opened,
        ));
        let guard = InjectionCloseGuard {
            queue: Arc::clone(&queue),
        };
        (queue, guard)
    }

    #[cfg(test)]
    fn open_with_capacity(
        target: InjectionTarget,
        scope: Scope,
        capacity: usize,
    ) -> (Arc<Self>, InjectionCloseGuard) {
        Self::new(target, scope, capacity)
    }

    /// Exact live execution target this queue belongs to; registry lookups must match it exactly.
    pub(crate) fn target(&self) -> &InjectionTarget {
        &self.target
    }

    /// Whether admission is still open for this target (false once closing starts).
    pub(crate) fn is_open(&self) -> bool {
        lock_or_recover(&self.state).open
    }

    /// Earliest monotonic deadline still eligible to interrupt, recalculated on every mutation.
    #[cfg(test)]
    pub(crate) fn earliest_deadline(&self) -> Option<Instant> {
        lock_or_recover(&self.state).earliest_unfired_deadline
    }

    fn signal_changed(&self) {
        self.wakeup
            .send_modify(|version| *version = version.wrapping_add(1));
    }

    /// Publishes one lifecycle hint under the execution scope. `TURN_INJECTION_UPDATED` is a
    /// `Broadcast` topic, so publication completes inline; there is no spawned fallback, which
    /// would break transition order. `drain_outbox` serializes calls in transition order.
    fn publish_event(&self, event: TurnInjectionUpdatedEvent) {
        let scope = self.scope.clone();
        let bus = scope.event_bus().clone();
        let mut future = Box::pin(async move {
            bus.publish(
                &topics::TURN_INJECTION_UPDATED,
                &scope,
                SOURCE,
                None,
                event,
            )
            .await
        });
        match future.as_mut().now_or_never() {
            Some(Ok(_)) => {}
            Some(Err(error)) => {
                tracing::warn!(
                    topic = topics::TURN_INJECTION_UPDATED.name(),
                    error = %error.diagnostic(),
                    "failed to publish turn injection lifecycle event"
                );
            }
            None => {
                tracing::warn!(
                    topic = topics::TURN_INJECTION_UPDATED.name(),
                    "broadcast turn injection lifecycle event did not complete inline"
                );
            }
        }
    }

    /// Publishes queued events strictly in state-transition order without holding the state lock
    /// during event-bus interaction. The caller waits until its events have been published.
    fn drain_outbox(&self) {
        let _order = lock_or_recover(&self.publish_order);
        loop {
            let event = {
                let mut state = lock_or_recover(&self.state);
                state.outbox.pop_front()
            };
            match event {
                Some(event) => self.publish_event(event),
                None => break,
            }
        }
    }

    /// Admits one entry atomically.
    pub(crate) fn enqueue(
        &self,
        request: InjectionRequest,
        source_id: String,
    ) -> CoreResult<PendingInjection> {
        let mut receipts = self.enqueue_batch(vec![request], source_id)?;
        receipts
            .pop()
            .ok_or_else(|| invalid_request_error("injection batch produced no entry"))
    }

    /// Atomically admits a nonempty batch and returns receipts in request order.
    ///
    /// Validation, capacity, sequence, and representable-deadline checks complete under the state
    /// lock before any queue mutation. Overflow rejects the whole batch without eviction or
    /// partial admission and consumes no sequence; an unrepresentable monotonic deadline rejects
    /// the whole batch rather than degrading to no timeout.
    pub(crate) fn enqueue_batch(
        &self,
        requests: Vec<InjectionRequest>,
        source_id: String,
    ) -> CoreResult<Vec<PendingInjection>> {
        if requests.is_empty() {
            return Err(invalid_request_error("injection batch must not be empty"));
        }
        if requests
            .iter()
            .any(|request| request.content.trim().is_empty())
        {
            return Err(invalid_request_error("injection content must not be blank"));
        }
        let mut guard = lock_or_recover(&self.state);
        let state = &mut *guard;
        if !state.open || self.scope.cancellation().is_cancelled() {
            return Err(closed_error());
        }
        let count = u64::try_from(requests.len()).map_err(|_| CoreError::LimitExceeded {
            resource: "injection_sequence".to_string(),
            limit: usize::MAX,
        })?;
        let mut system_added = 0usize;
        let mut user_added = 0usize;
        for request in &requests {
            match request.role {
                InjectionRole::System => system_added += 1,
                InjectionRole::User => user_added += 1,
            }
        }
        if state.system.len().saturating_add(system_added) > state.capacity {
            return Err(CoreError::LimitExceeded {
                resource: "pending_system_injections".to_string(),
                limit: state.capacity,
            });
        }
        if state.user.len().saturating_add(user_added) > state.capacity {
            return Err(CoreError::LimitExceeded {
                resource: "pending_user_injections".to_string(),
                limit: state.capacity,
            });
        }
        let Some(next_sequence) = state.next_sequence.checked_add(count) else {
            return Err(CoreError::LimitExceeded {
                resource: "injection_sequence".to_string(),
                limit: usize::MAX,
            });
        };
        // Sample admission time and validate every deadline under the same lock before mutating.
        let admitted_at = Instant::now();
        let created_at_ms = now_ms();
        let mut deadlines = Vec::with_capacity(requests.len());
        for request in &requests {
            let deadline = match request.timeout_ms {
                Some(timeout_ms) => Some(
                    admitted_at
                        .checked_add(Duration::from_millis(timeout_ms))
                        .ok_or_else(|| {
                            invalid_request_error("injection timeout is out of range")
                        })?,
                ),
                None => None,
            };
            deadlines.push(deadline);
        }
        let mut receipts = Vec::with_capacity(requests.len());
        let mut sequence = state.next_sequence;
        for (request, deadline) in requests.into_iter().zip(deadlines) {
            sequence += 1;
            let timeout_ms = request.timeout_ms;
            let pending = PendingInjection {
                id: format!("injection-{}", Uuid::new_v4()),
                sequence,
                role: request.role,
                content: request.content,
                timeout_ms,
                created_at_ms,
                source_id: source_id.clone(),
            };
            state.outbox.push_back(entry_event(
                &self.target,
                &pending,
                TurnInjectionStatus::Queued,
            ));
            let queued = QueuedInjection {
                pending: pending.clone(),
                deadline,
                interrupting_emitted: false,
            };
            match pending.role {
                InjectionRole::System => state.system.push_back(queued),
                InjectionRole::User => state.user.push_back(queued),
            }
            receipts.push(pending);
        }
        state.next_sequence = next_sequence;
        recompute_earliest_locked(state);
        drop(guard);
        self.signal_changed();
        self.drain_outbox();
        Ok(receipts)
    }

    /// Lists pending entries only, in delivery order (system FIFO then user FIFO).
    pub(crate) fn list_pending(&self) -> CoreResult<Vec<PendingInjection>> {
        let state = lock_or_recover(&self.state);
        if !state.open {
            return Err(closed_error());
        }
        let mut entries = Vec::with_capacity(state.system.len() + state.user.len());
        entries.extend(state.system.iter().map(|entry| entry.pending.clone()));
        entries.extend(state.user.iter().map(|entry| entry.pending.clone()));
        Ok(entries)
    }

    /// Withdraws the newest pending entry of `role`, or returns `None`.
    ///
    /// Withdrawal before a race resolves a deadline cancels that trigger; recomputation moves
    /// waiting races to the next earliest deadline.
    pub(crate) fn pop(&self, role: InjectionRole) -> CoreResult<Option<PendingInjection>> {
        let mut guard = lock_or_recover(&self.state);
        let state = &mut *guard;
        if !state.open {
            return Err(closed_error());
        }
        let removed = match role {
            InjectionRole::System => {
                remove_newest(&mut state.system, &self.target, &mut state.outbox)
            }
            InjectionRole::User => remove_newest(&mut state.user, &self.target, &mut state.outbox),
        };
        let Some(entry) = removed else {
            return Ok(None);
        };
        recompute_earliest_locked(state);
        drop(guard);
        self.signal_changed();
        self.drain_outbox();
        Ok(Some(entry))
    }

    /// Withdraws the matching pending entry, or returns `None`. Claimed entries cannot be
    /// withdrawn because they are not pending.
    pub(crate) fn remove(&self, id: &str) -> CoreResult<Option<PendingInjection>> {
        let mut guard = lock_or_recover(&self.state);
        let state = &mut *guard;
        if !state.open {
            return Err(closed_error());
        }
        let from_system = remove_matching(
            &mut state.system,
            &self.target,
            &mut state.outbox,
            id,
        );
        let removed = match from_system {
            Some(found) => Some(found),
            None => remove_matching(&mut state.user, &self.target, &mut state.outbox, id),
        };
        let Some(entry) = removed else {
            return Ok(None);
        };
        recompute_earliest_locked(state);
        drop(guard);
        self.signal_changed();
        self.drain_outbox();
        Ok(Some(entry))
    }

    /// Atomically claims both queues in delivery order (system FIFO then user FIFO) and marks each
    /// claimed entry `Inserting` with a metadata-only in-flight ledger entry; or, on a final
    /// response with nothing pending, seals admission under the same lock. Claims remove pending
    /// entries so no resolved deadline can cross the iteration boundary.
    pub(crate) fn claim_or_close(&self, final_response: bool) -> CoreResult<ClaimOutcome> {
        let mut guard = lock_or_recover(&self.state);
        let state = &mut *guard;
        if !state.open {
            return Ok(ClaimOutcome::Closed);
        }
        if !state.has_pending() {
            if !final_response {
                return Ok(ClaimOutcome::Claimed(Vec::new()));
            }
            close_locked(&self.target, state);
            drop(guard);
            self.signal_changed();
            self.drain_outbox();
            return Ok(ClaimOutcome::Closed);
        }
        let system = std::mem::take(&mut state.system);
        let user = std::mem::take(&mut state.user);
        let mut claimed = Vec::with_capacity(system.len() + user.len());
        for entry in system.into_iter().chain(user.into_iter()) {
            state.outbox.push_back(entry_event(
                &self.target,
                &entry.pending,
                TurnInjectionStatus::Inserting,
            ));
            state.in_flight.push_back(InFlightInjection {
                id: entry.pending.id.clone(),
                source_id: entry.pending.source_id.clone(),
                owned: false,
            });
            claimed.push(entry.pending);
        }
        state.earliest_unfired_deadline = None;
        drop(guard);
        self.signal_changed();
        self.drain_outbox();
        Ok(ClaimOutcome::Claimed(claimed))
    }

    /// Starts the owned append for one claimed entry and returns its commit guard.
    ///
    /// The guard is transferred into the retained append future. Finishing it reports `Inserted`
    /// or `Failed` from the actual write result; dropping it reports `Failed`. Closing admission
    /// fails claimed entries without a guard and defers `Closed` while owned guards remain.
    pub(crate) fn begin_append(self: &Arc<Self>, id: &str) -> CoreResult<AppendCommitGuard> {
        let mut guard = lock_or_recover(&self.state);
        let state = &mut *guard;
        if !state.open || self.scope.cancellation().is_cancelled() {
            return Err(closed_error());
        }
        let Some(index) = state.in_flight.iter().position(|entry| entry.id == id) else {
            return Err(invalid_request_error(
                "injection append is not awaiting start",
            ));
        };
        let Some(entry) = state.in_flight.get_mut(index) else {
            return Err(invalid_request_error(
                "injection append is not awaiting start",
            ));
        };
        if entry.owned {
            return Err(invalid_request_error("injection append already started"));
        }
        entry.owned = true;
        let source_id = entry.source_id.clone();
        drop(guard);
        Ok(AppendCommitGuard {
            queue: Some(Arc::clone(self)),
            target: self.target.clone(),
            id: id.to_string(),
            source_id,
        })
    }

    fn resolve_append(&self, id: &str, success: bool) {
        let mut guard = lock_or_recover(&self.state);
        let state = &mut *guard;
        let Some(index) = state
            .in_flight
            .iter()
            .position(|entry| entry.id == id && entry.owned)
        else {
            return;
        };
        let Some(entry) = state.in_flight.remove(index) else {
            return;
        };
        let status = if success {
            TurnInjectionStatus::Inserted
        } else {
            TurnInjectionStatus::Failed
        };
        state.outbox.push_back(entry_meta_event(
            &self.target,
            &entry.id,
            &entry.source_id,
            status,
        ));
        if !state.open && !state.closed_announced && state.in_flight.is_empty() {
            state.closed_announced = true;
            state.outbox.push_back(execution_event(
                &self.target,
                TurnInjectionStatus::Closed,
            ));
        }
        drop(guard);
        self.drain_outbox();
    }

    /// Closes admission idempotently. Fails pending and unowned claimed entries in delivery
    /// order, but defers `Closed` until every owned append guard resolves.
    pub(crate) fn close(&self) {
        let mut guard = lock_or_recover(&self.state);
        let state = &mut *guard;
        let changed = close_locked(&self.target, state);
        drop(guard);
        if changed {
            self.signal_changed();
            self.drain_outbox();
        }
    }

    /// Races one iteration future against pending deadlines.
    ///
    /// Pass the iteration's own child scope (never the root). Each step resolves conditions in a
    /// deterministic order before polling fresh work: explicit cancellation of `scope`, then
    /// queue closure, then due still-pending deadlines under the queue lock. A due deadline
    /// resolves at most once for this race and returns `Interrupted` without polling `future`
    /// (so `0ms` cannot dispatch fresh tools); withdrawing a due item before resolution cancels
    /// that trigger. While waiting, the branch order is cancellation, queue wakeup/deadline,
    /// then `future`; a wakeup or deadline returns to the pre-poll checks rather than polling
    /// fresh work. Only after those checks pass is `future` polled, and a completion it produces
    /// is preserved as legitimately observed output. `Interrupted` cancels only the supplied
    /// iteration scope and never the root. No state lock is held across `.await`.
    pub(crate) async fn race_iteration<F>(
        &self,
        scope: &Scope,
        future: F,
    ) -> IterationRace<F::Output>
    where
        F: Future,
    {
        enum PrePoll {
            Cancelled,
            Closed,
            Interrupted,
            Wait(Option<Instant>),
        }

        let mut wakeup = self.wakeup.subscribe();
        tokio::pin!(future);
        loop {
            // Resolve cancellation, closure, and already-due deadlines under the state lock
            // before giving `future` another poll. The lock is released before draining events.
            let decision = {
                let mut guard = lock_or_recover(&self.state);
                let state = &mut *guard;
                if scope.cancellation().is_cancelled() {
                    PrePoll::Cancelled
                } else if !state.open {
                    PrePoll::Closed
                } else {
                    let now = Instant::now();
                    if resolve_due_locked(&self.target, state, now) {
                        PrePoll::Interrupted
                    } else {
                        PrePoll::Wait(state.earliest_unfired_deadline)
                    }
                }
            };
            let deadline = match decision {
                PrePoll::Cancelled => return IterationRace::Cancelled,
                PrePoll::Closed => {
                    scope.cancel();
                    return IterationRace::Closed;
                }
                PrePoll::Interrupted => {
                    self.drain_outbox();
                    scope.cancel();
                    return IterationRace::Interrupted;
                }
                PrePoll::Wait(deadline) => deadline,
            };
            let wait = async {
                match deadline {
                    Some(deadline) => {
                        tokio::select! {
                            biased;
                            changed = wakeup.changed() => {
                                let _ = changed;
                            }
                            _ = tokio::time::sleep_until(deadline) => {}
                        }
                    }
                    None => {
                        let _ = wakeup.changed().await;
                    }
                }
            };
            tokio::select! {
                biased;
                _ = scope.cancellation().cancelled() => return IterationRace::Cancelled,
                _ = wait => {}
                output = &mut future => return IterationRace::Completed(output),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use futures_util::FutureExt;
    use rcode_core::{ConfigDocument, EventReceiver, ScopeFilter};
    use rcode_protocol::{
        AgentId, BgTaskId, BgTaskOrigin, BgTaskPolicy, BgTaskReport, BgTaskStatus, SessionId,
        ToolCallRequest, ToolCallResult, TurnId, BGTASK_RECORD_VERSION,
    };
    use std::future;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    fn test_scope() -> Scope {
        Scope::new_root(ConfigDocument::new())
    }

    fn test_target() -> InjectionTarget {
        InjectionTarget {
            session_id: SessionId::new("session-injection"),
            agent_id: AgentId::new("agent-injection"),
            execution_id: "execution-injection-1".to_string(),
        }
    }

    fn request(role: InjectionRole, content: &str, timeout_ms: Option<u64>) -> InjectionRequest {
        InjectionRequest {
            role,
            content: content.to_string(),
            timeout_ms,
        }
    }

    fn subscribe(scope: &Scope) -> EventReceiver<TurnInjectionUpdatedEvent> {
        scope
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_UPDATED, ScopeFilter::All)
            .expect("subscribe to injection updates")
    }

    #[derive(Debug, PartialEq, Eq)]
    struct SeenEvent {
        target: InjectionTarget,
        id: Option<String>,
        source_id: Option<String>,
        status: TurnInjectionStatus,
    }

    fn entry(
        id: &str,
        source_id: &str,
        status: TurnInjectionStatus,
        target: &InjectionTarget,
    ) -> SeenEvent {
        SeenEvent {
            target: target.clone(),
            id: Some(id.to_string()),
            source_id: Some(source_id.to_string()),
            status,
        }
    }

    fn execution(status: TurnInjectionStatus, target: &InjectionTarget) -> SeenEvent {
        SeenEvent {
            target: target.clone(),
            id: None,
            source_id: None,
            status,
        }
    }

    fn drain(receiver: &mut EventReceiver<TurnInjectionUpdatedEvent>) -> Vec<SeenEvent> {
        receiver
            .drain_observer_snapshot()
            .expect("broadcast receiver drains snapshots")
            .into_iter()
            .map(|envelope| {
                let event = envelope.payload.as_ref();
                SeenEvent {
                    target: event.target.clone(),
                    id: event.id.clone(),
                    source_id: event.source_id.clone(),
                    status: event.status,
                }
            })
            .collect()
    }

    fn statuses(events: &[SeenEvent]) -> Vec<TurnInjectionStatus> {
        events.iter().map(|event| event.status).collect()
    }

    #[test]
    fn admission_is_atomic_bounded_and_recalculates_earliest_deadline() {
        let scope = test_scope();
        let target = test_target();
        let mut receiver = subscribe(&scope);
        let (queue, guard) = InjectionQueue::open_with_capacity(target.clone(), scope, 2);

        assert_eq!(
            drain(&mut receiver),
            vec![execution(TurnInjectionStatus::Opened, &target)]
        );
        assert_eq!(queue.target(), &target);
        assert!(queue.is_open());
        assert_eq!(queue.earliest_deadline(), None);

        let first = queue
            .enqueue(
                request(InjectionRole::User, "first", Some(60_000)),
                "tui:1".to_string(),
            )
            .expect("admit first user entry");
        assert_eq!(first.sequence, 1);
        assert_eq!(first.timeout_ms, Some(60_000));
        let baseline = queue.earliest_deadline().expect("user deadline");
        let notice = queue
            .enqueue(
                request(InjectionRole::System, "notice", Some(30_000)),
                "tui:1".to_string(),
            )
            .expect("admit system entry");
        assert_eq!(notice.sequence, 2);
        let earlier = queue
            .earliest_deadline()
            .expect("earlier system deadline");
        assert!(earlier < baseline);
        let second = queue
            .enqueue(
                request(InjectionRole::User, "second", None),
                "rpc:2".to_string(),
            )
            .expect("admit second user entry");
        assert_eq!(second.sequence, 3);

        let listed = queue.list_pending().expect("list pending");
        let listed_ids: Vec<_> = listed.iter().map(|entry| entry.id.as_str()).collect();
        assert_eq!(
            listed_ids,
            vec![notice.id.as_str(), first.id.as_str(), second.id.as_str()],
            "delivery order is system FIFO then user FIFO"
        );

        assert_eq!(
            drain(&mut receiver),
            vec![
                entry(&first.id, "tui:1", TurnInjectionStatus::Queued, &target),
                entry(
                    &notice.id,
                    "tui:1",
                    TurnInjectionStatus::Queued,
                    &target
                ),
                entry(
                    &second.id,
                    "rpc:2",
                    TurnInjectionStatus::Queued,
                    &target
                ),
            ]
        );

        let overflow = queue.enqueue_batch(
            vec![
                request(InjectionRole::User, "overflow-user", None),
                request(InjectionRole::System, "overflow-system", None),
            ],
            "tui:1".to_string(),
        );
        assert!(matches!(
            overflow,
            Err(CoreError::LimitExceeded { ref resource, limit: 2 })
                if resource.as_str() == "pending_user_injections"
        ));
        assert_eq!(queue.list_pending().expect("list pending").len(), 3);
        assert!(drain(&mut receiver).is_empty());

        let invalid = queue.enqueue_batch(
            vec![
                request(InjectionRole::User, "ok", None),
                request(InjectionRole::System, "   ", None),
            ],
            "tui:1".to_string(),
        );
        assert!(matches!(invalid, Err(CoreError::Config(_))));
        assert_eq!(queue.list_pending().expect("list pending").len(), 3);
        assert!(drain(&mut receiver).is_empty());

        let popped_user = queue
            .pop(InjectionRole::User)
            .expect("pop newest user")
            .expect("pending user");
        assert_eq!(popped_user.id, second.id);
        assert_eq!(queue.earliest_deadline(), Some(earlier));
        let popped_system = queue
            .pop(InjectionRole::System)
            .expect("pop newest system")
            .expect("pending system");
        assert_eq!(popped_system.id, notice.id);
        assert_eq!(
            queue.earliest_deadline(),
            Some(baseline),
            "withdrawing the earliest entry recalculates the next earliest deadline"
        );
        let removed = queue
            .remove(&first.id)
            .expect("remove pending")
            .expect("found pending");
        assert_eq!(removed.id, first.id);
        assert_eq!(queue.remove(&first.id).expect("remove missing"), None);
        assert_eq!(queue.earliest_deadline(), None);
        let events = drain(&mut receiver);
        assert_eq!(
            events,
            vec![
                entry(&second.id, "rpc:2", TurnInjectionStatus::Removed, &target),
                entry(&notice.id, "tui:1", TurnInjectionStatus::Removed, &target),
                entry(&first.id, "tui:1", TurnInjectionStatus::Removed, &target),
            ]
        );

        let fourth = queue
            .enqueue(
                request(InjectionRole::User, "fourth", None),
                "tui:1".to_string(),
            )
            .expect("admit after rejected batches");
        assert_eq!(
            fourth.sequence, 4,
            "rejected batches consume no admission sequence"
        );
        assert_eq!(
            drain(&mut receiver),
            vec![entry(
                &fourth.id,
                "tui:1",
                TurnInjectionStatus::Queued,
                &target
            )]
        );

        drop(guard);
        assert_eq!(
            drain(&mut receiver),
            vec![
                entry(&fourth.id, "tui:1", TurnInjectionStatus::Failed, &target),
                execution(TurnInjectionStatus::Closed, &target),
            ]
        );
    }

    #[test]
    fn unrepresentable_deadline_rejects_the_whole_batch_atomically() {
        let base = Instant::now();
        let mut low = 0u64;
        let mut high = u64::MAX;
        if base
            .checked_add(Duration::from_millis(high))
            .is_some()
        {
            // This platform represents every u64 millisecond offset; nothing is unrepresentable.
            return;
        }
        while low + 1 < high {
            let middle = low + (high - low) / 2;
            if base
                .checked_add(Duration::from_millis(middle))
                .is_some()
            {
                low = middle;
            } else {
                high = middle;
            }
        }

        let scope = test_scope();
        let target = test_target();
        let mut receiver = subscribe(&scope);
        let (queue, guard) = InjectionQueue::open_with_capacity(target.clone(), scope, 4);
        let _ = drain(&mut receiver);

        let rejected = queue.enqueue_batch(
            vec![
                request(InjectionRole::User, "ok", None),
                request(InjectionRole::System, "too far", Some(high)),
            ],
            "tui:1".to_string(),
        );
        assert!(matches!(rejected, Err(CoreError::Config(_))));
        assert!(queue.list_pending().expect("list pending").is_empty());
        assert!(drain(&mut receiver).is_empty());
        let first = queue
            .enqueue(
                request(InjectionRole::User, "first", None),
                "tui:1".to_string(),
            )
            .expect("admit after rejected batch");
        assert_eq!(first.sequence, 1);
        drop(guard);
    }

    #[test]
    fn claim_close_and_owned_append_guards_are_ordered() {
        let scope = test_scope();
        let target = test_target();
        let mut receiver = subscribe(&scope);
        let (queue, guard) = InjectionQueue::open_with_capacity(target.clone(), scope, 4);
        assert_eq!(
            drain(&mut receiver),
            vec![execution(TurnInjectionStatus::Opened, &target)]
        );

        let system_one = queue
            .enqueue(
                request(InjectionRole::System, "s1", None),
                "tui:1".to_string(),
            )
            .expect("admit s1");
        let user_one = queue
            .enqueue(
                request(InjectionRole::User, "u1", None),
                "tui:1".to_string(),
            )
            .expect("admit u1");
        let system_two = queue
            .enqueue(
                request(InjectionRole::System, "s2", None),
                "rpc:2".to_string(),
            )
            .expect("admit s2");
        let user_two = queue
            .enqueue(
                request(InjectionRole::User, "u2", None),
                "rpc:2".to_string(),
            )
            .expect("admit u2");
        let _ = drain(&mut receiver);

        let ClaimOutcome::Claimed(claimed) =
            queue.claim_or_close(true).expect("claim pending entries")
        else {
            panic!("pending entries must be claimed even after a final response");
        };
        let claimed_ids: Vec<_> = claimed.iter().map(|entry| entry.id.as_str()).collect();
        assert_eq!(
            claimed_ids,
            vec![
                system_one.id.as_str(),
                system_two.id.as_str(),
                user_one.id.as_str(),
                user_two.id.as_str(),
            ]
        );
        assert!(queue.list_pending().expect("list pending").is_empty());
        assert!(queue
            .pop(InjectionRole::User)
            .expect("pop claimed")
            .is_none());
        assert!(queue
            .remove(&system_one.id)
            .expect("remove claimed")
            .is_none());
        assert_eq!(
            drain(&mut receiver),
            vec![
                entry(
                    &system_one.id,
                    "tui:1",
                    TurnInjectionStatus::Inserting,
                    &target
                ),
                entry(
                    &system_two.id,
                    "rpc:2",
                    TurnInjectionStatus::Inserting,
                    &target
                ),
                entry(
                    &user_one.id,
                    "tui:1",
                    TurnInjectionStatus::Inserting,
                    &target
                ),
                entry(
                    &user_two.id,
                    "rpc:2",
                    TurnInjectionStatus::Inserting,
                    &target
                ),
            ]
        );

        let guard_one = queue
            .begin_append(&system_one.id)
            .expect("start s1 append");
        assert!(queue.begin_append(&system_one.id).is_err());
        guard_one.finish(true);
        let guard_user_one = queue
            .begin_append(&user_one.id)
            .expect("start u1 append");
        guard_user_one.finish(false);
        let guard_system_two = queue
            .begin_append(&system_two.id)
            .expect("start s2 append");
        drop(guard_system_two);
        let guard_user_two = queue
            .begin_append(&user_two.id)
            .expect("start u2 append");
        guard_user_two.finish(true);
        assert_eq!(
            drain(&mut receiver),
            vec![
                entry(
                    &system_one.id,
                    "tui:1",
                    TurnInjectionStatus::Inserted,
                    &target
                ),
                entry(
                    &user_one.id,
                    "tui:1",
                    TurnInjectionStatus::Failed,
                    &target
                ),
                entry(
                    &system_two.id,
                    "rpc:2",
                    TurnInjectionStatus::Failed,
                    &target
                ),
                entry(
                    &user_two.id,
                    "rpc:2",
                    TurnInjectionStatus::Inserted,
                    &target
                ),
            ],
            "finish reports the write result and dropping an append guard fails"
        );

        assert!(matches!(
            queue.claim_or_close(false).expect("empty non-final claim"),
            ClaimOutcome::Claimed(entries) if entries.is_empty()
        ));
        assert!(queue.is_open());

        let user_three = queue
            .enqueue(
                request(InjectionRole::User, "u3", None),
                "tui:1".to_string(),
            )
            .expect("admit u3");
        let _ = drain(&mut receiver);
        let ClaimOutcome::Claimed(claimed) =
            queue.claim_or_close(true).expect("claim pending after final answer")
        else {
            panic!("pending entry must be claimed, not closed");
        };
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].id, user_three.id);
        let _ = drain(&mut receiver);
        let guard_user_three = queue
            .begin_append(&user_three.id)
            .expect("start u3 append");
        guard_user_three.finish(true);
        assert_eq!(
            drain(&mut receiver),
            vec![entry(
                &user_three.id,
                "tui:1",
                TurnInjectionStatus::Inserted,
                &target
            )]
        );

        assert!(matches!(
            queue.claim_or_close(true).expect("atomic final close"),
            ClaimOutcome::Closed
        ));
        assert_eq!(
            drain(&mut receiver),
            vec![execution(TurnInjectionStatus::Closed, &target)]
        );
        assert!(!queue.is_open());
        assert!(matches!(
            queue.enqueue(
                request(InjectionRole::User, "late", None),
                "tui:1".to_string()
            ),
            Err(CoreError::Config(_))
        ));
        assert!(queue.list_pending().is_err());
        assert!(queue.pop(InjectionRole::User).is_err());
        assert!(matches!(
            queue.claim_or_close(true).expect("repeated final close"),
            ClaimOutcome::Closed
        ));
        queue.close();
        drop(guard);
        assert!(drain(&mut receiver).is_empty());
    }

    #[test]
    fn closing_admission_fails_unstarted_entries_and_defers_closed_for_owned_appends() {
        let scope = test_scope();
        let target = test_target();
        let mut receiver = subscribe(&scope);
        let (queue, guard) = InjectionQueue::open_with_capacity(target.clone(), scope, 4);
        let _ = drain(&mut receiver);

        let started = queue
            .enqueue(
                request(InjectionRole::System, "started", None),
                "tui:1".to_string(),
            )
            .expect("admit started entry");
        let unstarted = queue
            .enqueue(
                request(InjectionRole::User, "unstarted", None),
                "tui:1".to_string(),
            )
            .expect("admit unstarted entry");
        let pending = queue
            .enqueue(
                request(InjectionRole::System, "pending", None),
                "tui:1".to_string(),
            )
            .expect("admit pending entry");
        let _ = drain(&mut receiver);

        let ClaimOutcome::Claimed(claimed) =
            queue.claim_or_close(false).expect("claim all entries")
        else {
            panic!("pending entries must be claimed");
        };
        assert_eq!(claimed.len(), 3);
        let append_guard = queue
            .begin_append(&started.id)
            .expect("owned append for first entry");
        let _ = drain(&mut receiver);

        queue.close();
        assert!(!queue.is_open());
        assert_eq!(
            drain(&mut receiver),
            vec![
                entry(
                    &pending.id,
                    "tui:1",
                    TurnInjectionStatus::Failed,
                    &target
                ),
                entry(
                    &unstarted.id,
                    "tui:1",
                    TurnInjectionStatus::Failed,
                    &target
                ),
            ],
            "close fails unstarted and pending entries without failing owned appends or announcing Closed"
        );
        assert!(queue.begin_append(&unstarted.id).is_err());

        append_guard.finish(true);
        assert_eq!(
            drain(&mut receiver),
            vec![
                entry(
                    &started.id,
                    "tui:1",
                    TurnInjectionStatus::Inserted,
                    &target
                ),
                execution(TurnInjectionStatus::Closed, &target),
            ],
            "the retained append reports its real outcome before deferred Closed"
        );

        queue.close();
        drop(guard);
        assert!(drain(&mut receiver).is_empty());
    }

    #[tokio::test]
    async fn dropped_execution_future_defers_closed_for_retained_append_guard() {
        let scope = test_scope();
        let target = test_target();
        let mut receiver = subscribe(&scope);
        let (queue, guard) = InjectionQueue::open_with_capacity(target.clone(), scope.clone(), 4);
        let _ = drain(&mut receiver);

        let claimed = queue
            .enqueue(
                request(InjectionRole::System, "retained", None),
                "tui:1".to_string(),
            )
            .expect("admit claimed entry");
        assert!(matches!(
            queue.claim_or_close(false).expect("claim one entry"),
            ClaimOutcome::Claimed(entries) if entries.len() == 1
        ));
        let append_guard = queue
            .begin_append(&claimed.id)
            .expect("transfer append guard into retained future");
        let pending_system = queue
            .enqueue(
                request(InjectionRole::System, "pending-system", None),
                "tui:1".to_string(),
            )
            .expect("admit pending system entry");
        let pending_user = queue
            .enqueue(
                request(InjectionRole::User, "pending-user", None),
                "tui:1".to_string(),
            )
            .expect("admit pending user entry");
        assert_eq!(
            statuses(&drain(&mut receiver)),
            vec![
                TurnInjectionStatus::Queued,
                TurnInjectionStatus::Inserting,
                TurnInjectionStatus::Queued,
                TurnInjectionStatus::Queued,
            ]
        );

        let mut task = Box::pin(async move {
            let guard = guard;
            future::pending::<()>().await;
            drop(guard);
        });
        assert!(task.as_mut().now_or_never().is_none());
        assert!(queue.is_open());

        drop(task);
        assert!(!queue.is_open());
        assert_eq!(
            drain(&mut receiver),
            vec![
                entry(
                    &pending_system.id,
                    "tui:1",
                    TurnInjectionStatus::Failed,
                    &target
                ),
                entry(
                    &pending_user.id,
                    "tui:1",
                    TurnInjectionStatus::Failed,
                    &target
                ),
            ],
            "dropping the execution guard fails unstarted entries and defers Closed"
        );

        append_guard.finish(true);
        assert_eq!(
            drain(&mut receiver),
            vec![
                entry(
                    &claimed.id,
                    "tui:1",
                    TurnInjectionStatus::Inserted,
                    &target
                ),
                execution(TurnInjectionStatus::Closed, &target),
            ]
        );
    }

    #[tokio::test]
    async fn dropped_append_guard_after_close_fails_then_closes() {
        let scope = test_scope();
        let target = test_target();
        let mut receiver = subscribe(&scope);
        let (queue, guard) = InjectionQueue::open_with_capacity(target.clone(), scope, 4);
        let _ = drain(&mut receiver);

        let claimed = queue
            .enqueue(
                request(InjectionRole::User, "delayed", None),
                "tui:1".to_string(),
            )
            .expect("admit claimed entry");
        assert!(matches!(
            queue.claim_or_close(false).expect("claim entry"),
            ClaimOutcome::Claimed(entries) if entries.len() == 1
        ));
        let append_guard = queue
            .begin_append(&claimed.id)
            .expect("start append");
        let _ = drain(&mut receiver);

        queue.close();
        assert!(drain(&mut receiver).is_empty());
        drop(append_guard);
        assert_eq!(
            drain(&mut receiver),
            vec![
                entry(
                    &claimed.id,
                    "tui:1",
                    TurnInjectionStatus::Failed,
                    &target
                ),
                execution(TurnInjectionStatus::Closed, &target),
            ]
        );
        drop(guard);
    }

    #[tokio::test]
    async fn deadline_race_interrupts_only_iteration_and_completion_wins() {
        let root = test_scope();
        let target = test_target();
        let mut receiver = subscribe(&root);
        let (queue, guard) = InjectionQueue::open_with_capacity(target.clone(), root.clone(), 4);
        let _ = drain(&mut receiver);

        let pending = queue
            .enqueue(
                request(InjectionRole::User, "soon", Some(20)),
                "tui:1".to_string(),
            )
            .expect("admit timed entry");
        let _ = drain(&mut receiver);

        let iteration_scope = root.fork();
        let outcome = tokio::time::timeout(
            Duration::from_secs(2),
            queue.race_iteration(&iteration_scope, future::pending::<()>()),
        )
        .await
        .expect("deadline race did not complete");
        assert!(matches!(outcome, IterationRace::Interrupted));
        assert!(iteration_scope.cancellation().is_cancelled());
        assert!(
            !root.cancellation().is_cancelled(),
            "deadline interruption must not cancel the root"
        );
        assert_eq!(
            drain(&mut receiver),
            vec![entry(
                &pending.id,
                "tui:1",
                TurnInjectionStatus::Interrupting,
                &target
            )]
        );
        assert_eq!(
            queue.list_pending().expect("triggering entry remains pending").len(),
            1
        );

        let next_iteration = root.fork();
        let second = queue
            .race_iteration(&next_iteration, future::ready(7u8))
            .await;
        assert!(matches!(second, IterationRace::Completed(7)));
        assert!(!next_iteration.cancellation().is_cancelled());
        assert!(
            drain(&mut receiver).is_empty(),
            "resolved interruption must not repeat or cross the iteration boundary"
        );

        // A due 0ms deadline is resolved before fresh work is polled, even if the future is ready.
        let immediate = queue
            .enqueue(
                request(InjectionRole::User, "immediate", Some(0)),
                "tui:1".to_string(),
            )
            .expect("admit immediate timeout");
        let _ = drain(&mut receiver);
        let polled = Arc::new(AtomicBool::new(false));
        let polled_from_future = Arc::clone(&polled);
        let immediate_scope = root.fork();
        let immediate_outcome = queue
            .race_iteration(
                &immediate_scope,
                future::poll_fn(move |_| {
                    polled_from_future.store(true, Ordering::SeqCst);
                    std::task::Poll::Ready(5u8)
                }),
            )
            .await;
        assert!(matches!(immediate_outcome, IterationRace::Interrupted));
        assert!(immediate_scope.cancellation().is_cancelled());
        assert!(
            !polled.load(Ordering::SeqCst),
            "0ms deadline must be checked before polling fresh work"
        );
        assert_eq!(
            drain(&mut receiver),
            vec![entry(
                &immediate.id,
                "tui:1",
                TurnInjectionStatus::Interrupting,
                &target
            )],
            "due deadline emits Interrupting once without polling the future"
        );

        // Explicit cancellation wins even when the future is already ready, without polling it.
        let polled = Arc::new(AtomicBool::new(false));
        let polled_from_future = Arc::clone(&polled);
        let cancelled_scope = root.fork();
        cancelled_scope.cancel();
        let cancelled = queue
            .race_iteration(
                &cancelled_scope,
                future::poll_fn(move |_| {
                    polled_from_future.store(true, Ordering::SeqCst);
                    std::task::Poll::Ready(6u8)
                }),
            )
            .await;
        assert!(matches!(cancelled, IterationRace::Cancelled));
        assert!(!polled.load(Ordering::SeqCst));
        assert!(drain(&mut receiver).is_empty());

        drop(guard);
        assert_eq!(
            statuses(&drain(&mut receiver)),
            vec![
                TurnInjectionStatus::Failed,
                TurnInjectionStatus::Failed,
                TurnInjectionStatus::Closed,
            ]
        );
    }

    #[tokio::test]
    async fn observed_completion_is_preserved_when_scope_cancels_during_poll() {
        let root = test_scope();
        let target = test_target();
        let mut receiver = subscribe(&root);
        let (queue, guard) =
            InjectionQueue::open_with_capacity(target.clone(), root.clone(), 4);
        let _ = drain(&mut receiver);

        let iteration_scope = root.fork();
        let cancel_from_future = iteration_scope.clone();
        let outcome = queue
            .race_iteration(
                &iteration_scope,
                future::poll_fn(move |_| {
                    cancel_from_future.cancel();
                    std::task::Poll::Ready(42u8)
                }),
            )
            .await;
        assert!(
            matches!(outcome, IterationRace::Completed(42)),
            "a completion legitimately observed while polling is preserved"
        );
        assert!(iteration_scope.cancellation().is_cancelled());
        assert!(drain(&mut receiver).is_empty());
        drop(guard);
        assert_eq!(
            drain(&mut receiver),
            vec![execution(TurnInjectionStatus::Closed, &target)]
        );
    }

    #[test]
    fn execution_scope_cancellation_fences_admission_and_unstarted_appends() {
        let scope = test_scope();
        let target = test_target();
        let mut receiver = subscribe(&scope);
        let (queue, guard) = InjectionQueue::open_with_capacity(target.clone(), scope.clone(), 4);
        let _ = drain(&mut receiver);

        let owned_entry = queue
            .enqueue(
                request(InjectionRole::System, "owned", None),
                "tui:1".to_string(),
            )
            .expect("admit owned entry");
        let unstarted_entry = queue
            .enqueue(
                request(InjectionRole::User, "unstarted", None),
                "tui:1".to_string(),
            )
            .expect("admit unstarted entry");
        let _ = drain(&mut receiver);
        let ClaimOutcome::Claimed(claimed) =
            queue.claim_or_close(false).expect("claim entries")
        else {
            panic!("pending entries must be claimed");
        };
        assert_eq!(claimed.len(), 2);
        let _ = drain(&mut receiver);
        let owned_guard = queue
            .begin_append(&owned_entry.id)
            .expect("start first append before cancellation");
        assert_eq!(owned_guard.target(), &target);
        assert_eq!(owned_guard.id(), owned_entry.id);
        assert_eq!(owned_guard.source_id(), "tui:1");

        scope.cancel();
        assert!(matches!(
            queue.enqueue(
                request(InjectionRole::User, "late", None),
                "tui:1".to_string()
            ),
            Err(CoreError::Config(_))
        ));
        assert!(
            queue.begin_append(&unstarted_entry.id).is_err(),
            "cancelled execution fences unstarted appends"
        );
        assert!(
            drain(&mut receiver).is_empty(),
            "rejected admission and unstarted append emit no lifecycle events"
        );

        owned_guard.finish(true);
        assert_eq!(
            drain(&mut receiver),
            vec![entry(
                &owned_entry.id,
                "tui:1",
                TurnInjectionStatus::Inserted,
                &target
            )],
            "an append already owned before cancellation still resolves its committed result"
        );

        queue.close();
        assert_eq!(
            drain(&mut receiver),
            vec![
                entry(
                    &unstarted_entry.id,
                    "tui:1",
                    TurnInjectionStatus::Failed,
                    &target
                ),
                execution(TurnInjectionStatus::Closed, &target),
            ]
        );
        drop(guard);
        assert!(drain(&mut receiver).is_empty());
    }

    #[tokio::test]
    async fn withdrawn_before_resolution_cancels_and_claimed_entries_do_not_interrupt() {
        let root = test_scope();
        let target = test_target();
        let mut receiver = subscribe(&root);
        let (queue, guard) = InjectionQueue::open_with_capacity(target.clone(), root.clone(), 4);
        let _ = drain(&mut receiver);

        let immediate = queue
            .enqueue(
                request(InjectionRole::User, "immediate", Some(0)),
                "tui:1".to_string(),
            )
            .expect("admit immediate timeout");
        assert_eq!(
            drain(&mut receiver),
            vec![entry(
                &immediate.id,
                "tui:1",
                TurnInjectionStatus::Queued,
                &target
            )],
            "admission alone does not resolve a deadline interruption"
        );
        let removed = queue
            .remove(&immediate.id)
            .expect("remove immediate")
            .expect("found immediate");
        assert_eq!(removed.id, immediate.id);
        assert_eq!(
            drain(&mut receiver),
            vec![entry(
                &immediate.id,
                "tui:1",
                TurnInjectionStatus::Removed,
                &target
            )]
        );
        let iteration_scope = root.fork();
        let outcome = queue
            .race_iteration(&iteration_scope, future::ready(9u8))
            .await;
        assert!(matches!(outcome, IterationRace::Completed(9)));
        assert!(!iteration_scope.cancellation().is_cancelled());
        assert!(drain(&mut receiver).is_empty());

        // A claimed due entry is cleared at the safe boundary and never interrupts the next race.
        let claimed = queue
            .enqueue(
                request(InjectionRole::System, "claimed", Some(0)),
                "tui:1".to_string(),
            )
            .expect("admit claimed timeout");
        let _ = drain(&mut receiver);
        let ClaimOutcome::Claimed(claimed_entries) =
            queue.claim_or_close(false).expect("claim due entry")
        else {
            panic!("pending entry must be claimed");
        };
        assert_eq!(claimed_entries.len(), 1);
        assert_eq!(claimed_entries[0].id, claimed.id);
        assert_eq!(
            drain(&mut receiver),
            vec![entry(
                &claimed.id,
                "tui:1",
                TurnInjectionStatus::Inserting,
                &target
            )]
        );
        let next_iteration = root.fork();
        let outcome = queue
            .race_iteration(&next_iteration, future::ready(8u8))
            .await;
        assert!(matches!(outcome, IterationRace::Completed(8)));
        assert!(!next_iteration.cancellation().is_cancelled());
        let append_guard = queue
            .begin_append(&claimed.id)
            .expect("start claimed append");
        append_guard.finish(true);
        let _ = drain(&mut receiver);

        // A resolved interruption survives a later withdrawal exactly once.
        let resolved = queue
            .enqueue(
                request(InjectionRole::User, "resolved", Some(0)),
                "tui:1".to_string(),
            )
            .expect("admit resolved timeout");
        let _ = drain(&mut receiver);
        let race_scope = root.fork();
        let outcome = queue
            .race_iteration(&race_scope, future::pending::<()>())
            .await;
        assert!(matches!(outcome, IterationRace::Interrupted));
        assert!(race_scope.cancellation().is_cancelled());
        assert_eq!(
            drain(&mut receiver),
            vec![entry(
                &resolved.id,
                "tui:1",
                TurnInjectionStatus::Interrupting,
                &target
            )]
        );
        let removed = queue
            .remove(&resolved.id)
            .expect("remove after resolution")
            .expect("found resolved");
        assert_eq!(removed.id, resolved.id);
        assert_eq!(
            drain(&mut receiver),
            vec![entry(
                &resolved.id,
                "tui:1",
                TurnInjectionStatus::Removed,
                &target
            )]
        );
        let after_scope = root.fork();
        let outcome = queue
            .race_iteration(&after_scope, future::ready(4u8))
            .await;
        assert!(matches!(outcome, IterationRace::Completed(4)));
        assert!(!after_scope.cancellation().is_cancelled());
        assert!(drain(&mut receiver).is_empty());

        drop(guard);
        assert_eq!(
            drain(&mut receiver),
            vec![execution(TurnInjectionStatus::Closed, &target)]
        );
    }

    #[tokio::test]
    async fn enqueue_during_async_race_wakes_without_holding_the_state_lock() {
        let root = test_scope();
        let target = test_target();
        let mut receiver = subscribe(&root);
        let (queue, guard) = InjectionQueue::open_with_capacity(target.clone(), root.clone(), 4);
        let _ = drain(&mut receiver);

        let iteration_scope = root.fork();
        let racing_queue = Arc::clone(&queue);
        let racing_scope = iteration_scope.clone();
        let racing = tokio::spawn(async move {
            racing_queue
                .race_iteration(&racing_scope, future::pending::<()>())
                .await
        });
        tokio::task::yield_now().await;

        let admitted = queue
            .enqueue(
                request(InjectionRole::System, "interrupt now", Some(0)),
                "rpc:7".to_string(),
            )
            .expect("enqueue must not wait for the pending race lock");
        let outcome = tokio::time::timeout(Duration::from_secs(1), racing)
            .await
            .expect("race did not wake")
            .expect("race task panicked");
        assert!(matches!(outcome, IterationRace::Interrupted));
        assert!(iteration_scope.cancellation().is_cancelled());
        assert_eq!(
            drain(&mut receiver),
            vec![
                entry(
                    &admitted.id,
                    "rpc:7",
                    TurnInjectionStatus::Queued,
                    &target
                ),
                entry(
                    &admitted.id,
                    "rpc:7",
                    TurnInjectionStatus::Interrupting,
                    &target
                ),
            ]
        );

        drop(guard);
    }

    struct TestDeliveryLease {
        session_id: SessionId,
        messages: Mutex<Vec<DialogMessage>>,
        prune_new: bool,
        append_entered: Option<Arc<tokio::sync::Notify>>,
        append_release: Option<Arc<tokio::sync::Notify>>,
    }

    impl TestDeliveryLease {
        fn new(session_id: SessionId, prune_new: bool) -> Self {
            Self {
                session_id,
                messages: Mutex::new(Vec::new()),
                prune_new,
                append_entered: None,
                append_release: None,
            }
        }

        fn blocking(session_id: SessionId) -> Self {
            Self {
                session_id,
                messages: Mutex::new(Vec::new()),
                prune_new: false,
                append_entered: Some(Arc::new(tokio::sync::Notify::new())),
                append_release: Some(Arc::new(tokio::sync::Notify::new())),
            }
        }
    }

    #[async_trait]
    impl SessionLease for TestDeliveryLease {
        fn session_id(&self) -> &SessionId {
            &self.session_id
        }

        async fn append_message(
            &self,
            _agent_id: &AgentId,
            message: DialogMessage,
        ) -> CoreResult<()> {
            lock_or_recover(&self.messages).push(message);
            Ok(())
        }

        async fn append_message_with_receipt(
            &self,
            _agent_id: &AgentId,
            message: DialogMessage,
        ) -> CoreResult<rcode_protocol::MessageAppendReceipt> {
            if let Some(entered) = self.append_entered.as_ref() {
                entered.notify_one();
            }
            if let Some(release) = self.append_release.as_ref() {
                release.notified().await;
            }
            let removed_positions = if self.prune_new {
                vec![0]
            } else {
                lock_or_recover(&self.messages).push(message);
                Vec::new()
            };
            Ok(rcode_protocol::MessageAppendReceipt { removed_positions })
        }

        async fn load_messages(&self, _agent_id: &AgentId) -> CoreResult<Vec<DialogMessage>> {
            Ok(lock_or_recover(&self.messages).clone())
        }

        async fn fork_messages(
            &self,
            _source_agent: &AgentId,
            _target_agent: &AgentId,
        ) -> CoreResult<()> {
            Ok(())
        }

        async fn release(&self) -> CoreResult<()> {
            Ok(())
        }
    }

    struct TestReportCommit {
        report: BgTaskReport,
        committed: AtomicBool,
        appended: AtomicBool,
        publishes: AtomicUsize,
    }

    impl TestReportCommit {
        fn new(report: BgTaskReport) -> Self {
            Self {
                report,
                committed: AtomicBool::new(false),
                appended: AtomicBool::new(false),
                publishes: AtomicUsize::new(0),
            }
        }
    }

    impl MandatoryReportCommit for TestReportCommit {
        fn report(&self) -> &BgTaskReport {
            &self.report
        }

        fn is_committed(&self) -> bool {
            self.committed.load(Ordering::Acquire)
        }

        fn mark_committed(&self, appended: bool) {
            self.committed.store(true, Ordering::Release);
            if appended {
                self.appended.store(true, Ordering::Release);
            }
        }

        fn was_appended(&self) -> bool {
            self.appended.load(Ordering::Acquire)
        }

        fn publish(self: Arc<Self>) -> Pin<Box<dyn Future<Output = ()> + Send>> {
            Box::pin(async move {
                self.publishes.fetch_add(1, Ordering::Release);
            })
        }
    }

    fn test_report(task_id: &str, status: BgTaskStatus) -> BgTaskReport {
        let target = test_target();
        let report = BgTaskReport {
            version: BGTASK_RECORD_VERSION,
            task_id: BgTaskId::new(task_id),
            description: "run lookup".to_string(),
            target: None,
            policy: BgTaskPolicy::Always,
            status,
            origin: BgTaskOrigin {
                session_id: target.session_id,
                agent_id: target.agent_id,
                turn_id: TurnId::new("turn-1"),
                execution_id: "exec-1".to_string(),
                call_id: "call-1".to_string(),
                tool_name: "lookup".to_string(),
                is_root: true,
                parent_execution_id: None,
            },
            request: ToolCallRequest {
                id: "call-1".to_string(),
                name: "lookup".to_string(),
                arguments: serde_json::Map::new(),
            },
            result: (status == BgTaskStatus::Succeeded).then(|| ToolCallResult { call_id: "call-1".to_string(),
            name: "lookup".to_string(),
            output: "done".to_string(),
            is_error: false, truncated: false, images: Vec::new(),  }),
            provider_extra: None,
            display_eligible: false,
            display_id: None,
            hook_rewritten: false,
            duration_ms: Some(12),
        };
        report.validate().expect("valid test report");
        report
    }

    #[tokio::test]
    async fn shared_fence_orders_ordinary_and_mandatory_report_deliveries() {
        let scope = test_scope();
        let target = test_target();
        let agent = target.agent_id.clone();
        let mut system_committed = scope
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_SYSTEM_COMMITTED, ScopeFilter::All)
            .expect("subscribe system committed");
        let mut user_committed = scope
            .event_bus()
            .subscribe(&topics::TURN_INJECTION_USER_COMMITTED, ScopeFilter::All)
            .expect("subscribe user committed");
        let fence = Arc::new(HistoryWriteFence::default());
        let lease: Arc<dyn SessionLease> = Arc::new(TestDeliveryLease::new(
            target.session_id.clone(),
            false,
        ));
        let report = test_report("job-shared", BgTaskStatus::Succeeded);
        let message = crate::background_store::report_message(&report).expect("report message");
        let commit = Arc::new(TestReportCommit::new(report));

        let (queue, close_guard) = InjectionQueue::open(target.clone(), scope.clone());
        let admitted = queue
            .enqueue(
                request(InjectionRole::System, "ordinary notice", None),
                "cli:1".to_string(),
            )
            .expect("enqueue ordinary");
        match queue.claim_or_close(false).expect("claim ordinary") {
            ClaimOutcome::Claimed(entries) => assert_eq!(entries.len(), 1),
            ClaimOutcome::Closed => panic!("ordinary queue must stay open"),
        }
        let guard = queue.begin_append(&admitted.id).expect("begin append");

        let held = fence.lock(&agent).await;
        let report_task = tokio::spawn({
            let scope = scope.clone();
            let lease = Arc::clone(&lease);
            let fence = Arc::clone(&fence);
            let agent = agent.clone();
            let message = message.clone();
            let commit = Arc::clone(&commit);
            async move {
                retained_delivery_future(
                    scope,
                    lease,
                    Some(fence),
                    DeliveryEnvelope::mandatory_report(agent, message, commit),
                    None,
                )
                .await
            }
        });
        let ordinary_task = tokio::spawn({
            let scope = scope.clone();
            let lease = Arc::clone(&lease);
            let fence = Arc::clone(&fence);
            let agent = agent.clone();
            async move {
                retained_delivery_future(
                    scope,
                    lease,
                    Some(fence),
                    DeliveryEnvelope::ordinary(
                        agent,
                        DialogMessage::system("ordinary notice", 1),
                        guard,
                    ),
                    None,
                )
                .await
            }
        });
        tokio::task::yield_now().await;
        assert!(
            lease.load_messages(&agent).await.unwrap().is_empty(),
            "both policies must wait on the same history fence"
        );
        drop(held);
        tokio::time::timeout(Duration::from_secs(1), report_task)
            .await
            .expect("report did not finish")
            .expect("report task")
            .expect("report delivery");
        tokio::time::timeout(Duration::from_secs(1), ordinary_task)
            .await
            .expect("ordinary did not finish")
            .expect("ordinary task")
            .expect("ordinary delivery");
        let history = lease.load_messages(&agent).await.unwrap();
        assert_eq!(history.len(), 2);
        assert!(history.iter().any(|candidate| {
            let mut expected = message.clone();
            expected.id = candidate.id.clone();
            candidate.id.as_ref().is_some_and(|id| !id.is_empty()) && candidate == &expected
        }));
        assert!(commit.was_appended());
        assert!(commit.is_committed());
        assert_eq!(commit.publishes.load(Ordering::Acquire), 1);
        let committed = system_committed
            .recv()
            .now_or_never()
            .expect("ordinary system injection published its committed event")
            .expect("system committed receiver remains open");
        assert_eq!(committed.payload.target, target);
        assert_eq!(committed.payload.id, admitted.id);
        assert_eq!(committed.payload.source_id, "cli:1");
        assert_eq!(committed.payload.content, "ordinary notice");
        assert!(
            system_committed.recv().now_or_never().is_none(),
            "mandatory report delivery must not publish a system injection committed event"
        );
        assert!(
            user_committed.recv().now_or_never().is_none(),
            "ordinary system content must never publish a user injection committed event"
        );

        retained_delivery_future(
            scope.clone(),
            Arc::clone(&lease),
            Some(Arc::clone(&fence)),
            DeliveryEnvelope::mandatory_report(agent.clone(), message, commit.clone()),
            None,
        )
        .await
        .expect("duplicate report delivery must skip");
        assert_eq!(lease.load_messages(&agent).await.unwrap().len(), 2);
        assert_eq!(commit.publishes.load(Ordering::Acquire), 1);
        assert!(
            system_committed.recv().now_or_never().is_none(),
            "duplicate mandatory report delivery must not publish a second committed event"
        );
        assert!(user_committed.recv().now_or_never().is_none());
        drop(close_guard);
    }

    #[tokio::test]
    async fn mandatory_report_receipt_pruning_fails_closed_without_commit() {
        let scope = test_scope();
        let target = test_target();
        let agent = target.agent_id.clone();
        let lease: Arc<dyn SessionLease> = Arc::new(TestDeliveryLease::new(
            target.session_id.clone(),
            true,
        ));
        let report = test_report("job-pruned", BgTaskStatus::Succeeded);
        let message = crate::background_store::report_message(&report).expect("report message");
        let commit = Arc::new(TestReportCommit::new(report));

        let result = retained_delivery_future(
            scope,
            Arc::clone(&lease),
            Some(Arc::new(HistoryWriteFence::default())),
            DeliveryEnvelope::mandatory_report(agent.clone(), message, commit.clone()),
            None,
        )
        .await;
        assert!(result.is_err());
        assert!(!commit.is_committed());
        assert!(!commit.was_appended());
        assert_eq!(commit.publishes.load(Ordering::Acquire), 0);
        assert!(lease.load_messages(&agent).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn mandatory_report_stages_for_boundary_and_wins_next_boundary_priority() {
        let scope = test_scope();
        let target = test_target();
        let agent = target.agent_id.clone();
        let fence = Arc::new(HistoryWriteFence::default());
        let lease: Arc<dyn SessionLease> = Arc::new(TestDeliveryLease::new(
            target.session_id.clone(),
            false,
        ));
        let report = test_report("job-staged", BgTaskStatus::Succeeded);
        let message = crate::background_store::report_message(&report).expect("report message");
        let commit = Arc::new(TestReportCommit::new(report));

        let boundary = fence.begin_boundary(&agent).await;
        let mut report_future = Box::pin(retained_delivery_future(
            scope.clone(),
            Arc::clone(&lease),
            Some(Arc::clone(&fence)),
            DeliveryEnvelope::mandatory_report(agent.clone(), message.clone(), commit.clone()),
            None,
        ));
        assert!(
            report_future.as_mut().now_or_never().is_none(),
            "mandatory report must stage while a native-request boundary is active"
        );
        assert!(lease.load_messages(&agent).await.unwrap().is_empty());
        assert!(!commit.is_committed());
        assert_eq!(commit.publishes.load(Ordering::Acquire), 0);

        drop(boundary);
        let mut next_boundary = Box::pin(fence.begin_boundary(&agent));
        assert!(
            next_boundary.as_mut().now_or_never().is_none(),
            "a waiting mandatory report must take priority over the next boundary"
        );
        report_future.await.expect("staged report commits after boundary exit");
        let _next_guard = next_boundary.await;
        let history = lease.load_messages(&agent).await.unwrap();
        assert_eq!(history.len(), 1);
        assert!(history[0].id.as_ref().is_some_and(|id| !id.is_empty()));
        assert_eq!(history[0], {
            let mut expected = message.clone();
            expected.id = history[0].id.clone();
            expected
        });
        assert!(commit.was_appended());
        assert!(commit.is_committed());
        assert_eq!(commit.publishes.load(Ordering::Acquire), 1);
    }

    #[tokio::test]
    async fn report_write_fence_excludes_standalone_history_append() {
        let scope = test_scope();
        let target = test_target();
        let agent = target.agent_id.clone();
        let fence = Arc::new(HistoryWriteFence::default());
        let lease_impl = Arc::new(TestDeliveryLease::blocking(target.session_id.clone()));
        let lease: Arc<dyn SessionLease> = lease_impl.clone();
        let report = test_report("job-fence", BgTaskStatus::Succeeded);
        let message = crate::background_store::report_message(&report).expect("report message");
        let commit = Arc::new(TestReportCommit::new(report));

        let mut report_future = Box::pin(retained_delivery_future(
            scope.clone(),
            Arc::clone(&lease),
            Some(Arc::clone(&fence)),
            DeliveryEnvelope::mandatory_report(agent.clone(), message.clone(), commit.clone()),
            None,
        ));
        assert!(
            report_future.as_mut().now_or_never().is_none(),
            "report must block on its gated append receipt while holding the write fence"
        );
        let standalone_message = DialogMessage::system("standalone assistant", 2);
        let mut standalone = Box::pin({
            let fence = Arc::clone(&fence);
            let lease = Arc::clone(&lease);
            let agent = agent.clone();
            let message = standalone_message.clone();
            async move {
                let _fence = fence.lock(&agent).await;
                lease.append_message(&agent, message).await
            }
        });
        assert!(
            standalone.as_mut().now_or_never().is_none(),
            "standalone assistant append must wait for the report's write fence"
        );
        lease_impl
            .append_release
            .as_ref()
            .expect("blocking lease release")
            .notify_one();
        report_future.await.expect("report receipt reconcile succeeds");
        standalone.await.expect("standalone append commits after report");
        let history = lease.load_messages(&agent).await.unwrap();
        assert_eq!(history.len(), 2);
        assert!(history[0].id.as_ref().is_some_and(|id| !id.is_empty()));
        assert_eq!(history[0], {
            let mut expected = message.clone();
            expected.id = history[0].id.clone();
            expected
        });
        assert_eq!(history[1], standalone_message);
        assert!(commit.is_committed());
    }
}
