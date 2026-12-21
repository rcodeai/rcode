//! Private per-execution live turn-injection queue state.
//!
//! One live execution target owns two independent bounded FIFOs (system before user on delivery),
//! monotonic per-entry deadlines, value-free lifecycle events, and RAII cleanup. Controller lookup
//! and loop wiring are owned by later phases; this module owns atomic admission, inspection,
//! withdrawal, claim, append ownership, close, deadline interruption, and ordered event
//! publication.
//!
//! Spec: PROTO-API-03, PROTO-API-06, AGT-API-04

use crate::util::{lock_or_recover, now_ms};
use crate::SOURCE;
use futures_util::FutureExt;
use rcode_core::{CoreError, CoreResult, Scope};
use rcode_protocol::topics;
use rcode_protocol::{
    InjectionRequest, InjectionRole, InjectionTarget, PendingInjection, TurnInjectionStatus,
    TurnInjectionUpdatedEvent,
};
use std::collections::VecDeque;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::watch;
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
                    %error,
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
    use futures_util::FutureExt;
    use rcode_core::{ConfigDocument, EventReceiver, ScopeFilter};
    use rcode_protocol::{AgentId, SessionId};
    use std::future;
    use std::sync::atomic::{AtomicBool, Ordering};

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
}
