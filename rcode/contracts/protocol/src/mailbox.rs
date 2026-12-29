//! Bounded per-agent inbox fed by `agent.mailbox.message` events.
//!
//! Spec: PROTO-API-02, CTR-API-03 key `agent.mailbox`

use crate::{
    AgentMailboxMessage, AgentMailboxSnapshot, DataExpectation, DataMutationOutcome, MessageId,
    SessionDataMutation,
};
use rcode_core::{CoreError, CoreResult};
use serde::{Deserialize, Serialize};
use std::collections::{HashSet, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Mutex, PoisonError};
use std::task::{Context, Poll, Waker};

const MAILBOX_ENTRY_VERSION: u32 = 1;
/// Private reserved namespace key holding the next unallocated sequence as a JSON `u64`.
const SEQUENCE_COUNTER_KEY: &str = "meta-next";

#[derive(Debug, Default)]
struct MailboxState {
    queue: VecDeque<AgentMailboxMessage>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct StoredMailboxEntry {
    version: u32,
    sequence: u64,
    message: AgentMailboxMessage,
}

#[derive(Debug, Clone)]
struct DurableSlot {
    slot: String,
    revision: u64,
    sequence: u64,
    message: AgentMailboxMessage,
}

/// Outcome of one durable mailbox push.
///
/// Spec: PROTO-API-02
#[derive(Debug)]
pub struct MailboxPushOutcome {
    pub overflowed: bool,
    pub evicted: Option<MessageId>,
    pub mutation: DataMutationOutcome,
}

fn mailbox_codec_error() -> CoreError {
    CoreError::External {
        extension: "rcode-protocol".to_string(),
        message: "failed to encode or decode durable mailbox entry".to_string(),
    }
}

fn mailbox_capacity_error() -> CoreError {
    CoreError::External {
        extension: "rcode-protocol".to_string(),
        message: "stored mailbox exceeds its capacity".to_string(),
    }
}

fn sequence_limit_error() -> CoreError {
    CoreError::LimitExceeded {
        resource: "mailbox sequence".to_string(),
        limit: usize::MAX,
    }
}

fn counter_outcome_error() -> CoreError {
    CoreError::External {
        extension: "rcode-protocol".to_string(),
        message: "mailbox sequence counter allocation did not apply".to_string(),
    }
}

fn validate_message_id(message_id: &MessageId) -> CoreResult<()> {
    if message_id.is_empty()
        || message_id.len() > 512
        || message_id.as_bytes().contains(&0)
    {
        return Err(CoreError::Config(
            "invalid mailbox message id".to_string(),
        ));
    }
    Ok(())
}

fn slot_key(index: usize) -> String {
    format!("slot-{index}")
}

/// Yields one poll turn on conflict retries without requiring a runtime dependency.
async fn yield_once() {
    let mut yielded = false;
    std::future::poll_fn(move |cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

/// Reads non-metadata durable slots in ascending stored sequence order.
async fn read_durable_slots(
    mutation: &dyn SessionDataMutation,
    max_capacity: usize,
) -> CoreResult<Vec<DurableSlot>> {
    let mut keys = mutation.keys().await?;
    keys.retain(|key| key != SEQUENCE_COUNTER_KEY);
    keys.sort();
    let mut slots = Vec::with_capacity(keys.len());
    for key in keys {
        let Some(entry) = mutation.get(&key).await? else {
            continue;
        };
        let stored: StoredMailboxEntry =
            serde_json::from_value(entry.value).map_err(|_| mailbox_codec_error())?;
        if stored.version != MAILBOX_ENTRY_VERSION {
            return Err(mailbox_codec_error());
        }
        validate_message_id(&stored.message.message_id)?;
        slots.push(DurableSlot {
            slot: key,
            revision: entry.revision,
            sequence: stored.sequence,
            message: stored.message,
        });
    }
    slots.sort_by_key(|entry| entry.sequence);
    for pair in slots.windows(2) {
        if pair[0].sequence == pair[1].sequence {
            return Err(mailbox_codec_error());
        }
    }
    let mut identities = HashSet::with_capacity(slots.len());
    for entry in &slots {
        if !identities.insert(&entry.message.message_id) {
            return Err(mailbox_codec_error());
        }
    }
    if slots.len() > max_capacity {
        return Err(mailbox_capacity_error());
    }
    Ok(slots)
}

/// Allocates one unique gap-tolerant sequence via CAS on the reserved durable counter key.
async fn allocate_sequence(
    mutation: &dyn SessionDataMutation,
    slots: &[DurableSlot],
) -> CoreResult<u64> {
    let min_next = match slots.last() {
        Some(last) => last.sequence.checked_add(1).ok_or_else(sequence_limit_error)?,
        None => 0,
    };
    loop {
        let (expectation, allocated) = match mutation.get(SEQUENCE_COUNTER_KEY).await? {
            None => (DataExpectation::Absent, min_next),
            Some(entry) => {
                let current = entry
                    .value
                    .as_u64()
                    .ok_or_else(mailbox_codec_error)?;
                if current < min_next {
                    return Err(mailbox_codec_error());
                }
                (DataExpectation::Revision(entry.revision), current)
            }
        };
        let stored_next = allocated.checked_add(1).ok_or_else(sequence_limit_error)?;
        match mutation
            .set(SEQUENCE_COUNTER_KEY, expectation, serde_json::Value::from(stored_next))
            .await?
        {
            DataMutationOutcome::Applied(_) => return Ok(allocated),
            DataMutationOutcome::Conflict { .. } => yield_once().await,
            _ => return Err(counter_outcome_error()),
        }
    }
}

/// Std-only FIFO async mutex serializing one mailbox handle's local commit updates across `.await`
/// without holding a blocking `MutexGuard` while awaiting storage.
/// Cross-handle consistency is guaranteed by durable counter/slot CAS, not by this gate.
struct CommitGate {
    state: Mutex<CommitGateState>,
}

struct CommitGateState {
    locked: bool,
    next_ticket: u64,
    waiters: VecDeque<(u64, Waker)>,
}

struct CommitGateFuture<'a> {
    gate: &'a CommitGate,
    ticket: Option<u64>,
}

struct CommitGateGuard<'a> {
    gate: &'a CommitGate,
}

impl CommitGate {
    fn new() -> Self {
        Self {
            state: Mutex::new(CommitGateState {
                locked: false,
                next_ticket: 0,
                waiters: VecDeque::new(),
            }),
        }
    }

    fn lock(&self) -> CommitGateFuture<'_> {
        CommitGateFuture {
            gate: self,
            ticket: None,
        }
    }
}

impl<'a> Future for CommitGateFuture<'a> {
    type Output = CommitGateGuard<'a>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let gate = self.gate;
        let mut state = gate.state.lock().unwrap_or_else(PoisonError::into_inner);
        let is_front = match self.ticket {
            Some(ticket) => state
                .waiters
                .front()
                .is_some_and(|(front, _)| *front == ticket),
            None => state.waiters.is_empty(),
        };
        if !state.locked && is_front {
            if self.ticket.is_some() {
                state.waiters.pop_front();
            }
            state.locked = true;
            self.ticket = None;
            return Poll::Ready(CommitGateGuard { gate });
        }
        match self.ticket {
            Some(ticket) => {
                if let Some((_, waker)) = state
                    .waiters
                    .iter_mut()
                    .find(|(candidate, _)| *candidate == ticket)
                {
                    if !waker.will_wake(cx.waker()) {
                        *waker = cx.waker().clone();
                    }
                }
            }
            None => {
                let ticket = state.next_ticket;
                state.next_ticket = ticket.wrapping_add(1);
                state.waiters.push_back((ticket, cx.waker().clone()));
                self.ticket = Some(ticket);
            }
        }
        Poll::Pending
    }
}

impl Drop for CommitGateFuture<'_> {
    fn drop(&mut self) {
        if let Some(ticket) = self.ticket.take() {
            let next_waker = {
                let gate = self.gate;
                let mut state = gate.state.lock().unwrap_or_else(PoisonError::into_inner);
                let removed_front = state
                    .waiters
                    .front()
                    .is_some_and(|(front, _)| *front == ticket);
                state.waiters.retain(|(candidate, _)| *candidate != ticket);
                if removed_front {
                    state.waiters.front().map(|(_, waker)| waker.clone())
                } else {
                    None
                }
            };
            if let Some(waker) = next_waker {
                waker.wake();
            }
        }
    }
}

impl Drop for CommitGateGuard<'_> {
    fn drop(&mut self) {
        let next_waker = {
            let mut state = self
                .gate
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            state.locked = false;
            state.waiters.front().map(|(_, waker)| waker.clone())
        };
        if let Some(waker) = next_waker {
            waker.wake();
        }
    }
}

/// Thread-safe bounded FIFO inbox stored per `AgentContext Scope`.
///
/// Spec: PROTO-API-02
pub struct AgentMailbox {
    max_capacity: usize,
    commit_gate: CommitGate,
    state: Mutex<MailboxState>,
}

impl AgentMailbox {
    /// Creates an inbox holding at most `max_capacity` pending messages.
    pub fn new(max_capacity: usize) -> Self {
        Self {
            max_capacity,
            commit_gate: CommitGate::new(),
            state: Mutex::new(MailboxState::default()),
        }
    }

    fn sync_live_queue(&self, slots: &[DurableSlot]) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        state.queue = slots.iter().map(|entry| entry.message.clone()).collect();
    }

    /// Durably appends a message. Success requires the durable mutation outcome to be `Applied`.
    /// Sequences are allocated by CAS on the reserved durable counter key (gap-tolerant; overflow
    /// fails cleanly). Live entries occupy bounded fixed slot keys `slot-0..slot-<capacity-1>`: a
    /// non-full push CAS-creates a free slot with `Absent`, and a full push overwrites the oldest
    /// sequence's slot via CAS `Revision` (oldest atomically replaced, never an extra slot). Each CAS
    /// attempt reconciles durable slots and syncs the live queue; slot `Conflict` retries the whole
    /// allocation, and storage cancellation errors propagate immediately.
    pub async fn push(
        &self,
        mutation: &dyn SessionDataMutation,
        message: AgentMailboxMessage,
    ) -> CoreResult<MailboxPushOutcome> {
        validate_message_id(&message.message_id)?;
        if self.max_capacity == 0 {
            return Ok(MailboxPushOutcome {
                overflowed: true,
                evicted: None,
                mutation: DataMutationOutcome::Unchanged,
            });
        }

        let _operation = self.commit_gate.lock().await;

        loop {
            let slots = read_durable_slots(mutation, self.max_capacity).await?;
            self.sync_live_queue(&slots);

            if slots
                .iter()
                .any(|entry| entry.message.message_id == message.message_id)
            {
                return Ok(MailboxPushOutcome {
                    overflowed: slots.len() >= self.max_capacity,
                    evicted: None,
                    mutation: DataMutationOutcome::Conflict { current: None },
                });
            }

            let overflowed = slots.len() >= self.max_capacity;
            let (target_slot, expectation, evicted) = if overflowed {
                let oldest = slots.first().expect("a full mailbox has an oldest entry");
                (
                    oldest.slot.clone(),
                    DataExpectation::Revision(oldest.revision),
                    Some(oldest.message.message_id.clone()),
                )
            } else {
                let free_slot = (0..self.max_capacity)
                    .map(slot_key)
                    .find(|candidate| !slots.iter().any(|entry| &entry.slot == candidate));
                match free_slot {
                    Some(slot) => (slot, DataExpectation::Absent, None),
                    None => {
                        let oldest = slots.first().expect("non-full mailbox has no empty fixed slot");
                        (
                            oldest.slot.clone(),
                            DataExpectation::Revision(oldest.revision),
                            None,
                        )
                    }
                }
            };

            let sequence = allocate_sequence(mutation, &slots).await?;
            let stored = StoredMailboxEntry {
                version: MAILBOX_ENTRY_VERSION,
                sequence,
                message: message.clone(),
            };
            let value = serde_json::to_value(&stored).map_err(|_| mailbox_codec_error())?;
            let outcome = mutation.set(&target_slot, expectation, value).await?;
            match &outcome {
                DataMutationOutcome::Conflict { .. } => {
                    yield_once().await;
                }
                DataMutationOutcome::Applied(_)
                | DataMutationOutcome::CommittedDurabilityFailure { .. } => {
                    let refreshed = read_durable_slots(mutation, self.max_capacity).await?;
                    self.sync_live_queue(&refreshed);
                    return Ok(MailboxPushOutcome {
                        overflowed,
                        evicted,
                        mutation: outcome,
                    });
                }
                _ => {
                    self.sync_live_queue(&slots);
                    return Ok(MailboxPushOutcome {
                        overflowed,
                        evicted: None,
                        mutation: outcome,
                    });
                }
            }
        }
    }

    /// Removes one consumed message after its notice has been committed to history.
    /// Locates the durable slot by stable `message_id` (works across independent handles), removes
    /// via CAS `Revision` with retry on `Conflict`, and syncs the handle's live queue from durable
    /// state. If the stable ID is not present in durable slots, syncs the live queue and returns
    /// `Unchanged`. Live queue updates apply after `Applied`, `Unchanged`, or
    /// `CommittedDurabilityFailure`.
    pub async fn acknowledge_consumed(
        &self,
        mutation: &dyn SessionDataMutation,
        message_id: &MessageId,
    ) -> CoreResult<DataMutationOutcome> {
        let _operation = self.commit_gate.lock().await;

        loop {
            let slots = read_durable_slots(mutation, self.max_capacity).await?;
            let target = slots
                .iter()
                .find(|entry| entry.message.message_id == *message_id);
            let Some(target) = target else {
                self.sync_live_queue(&slots);
                return Ok(DataMutationOutcome::Unchanged);
            };
            let slot = target.slot.clone();
            let revision = target.revision;
            let outcome = mutation
                .remove(&slot, DataExpectation::Revision(revision))
                .await?;
            match &outcome {
                DataMutationOutcome::Conflict { .. } => {
                    yield_once().await;
                }
                DataMutationOutcome::Applied(_)
                | DataMutationOutcome::Unchanged
                | DataMutationOutcome::CommittedDurabilityFailure { .. } => {
                    let refreshed = read_durable_slots(mutation, self.max_capacity).await?;
                    self.sync_live_queue(&refreshed);
                    return Ok(outcome);
                }
            }
        }
    }

    /// Reconstructs an inbox from durable per-slot session records in stored sequence order.
    /// Ignores the private sequence-counter metadata key after validating it is a well-formed,
    /// non-regressed `u64` counter. Fails closed on malformed/unknown version, identity mismatch,
    /// duplicate identity/sequence, or stored count exceeding `max_capacity`.
    pub async fn load(
        mutation: &dyn SessionDataMutation,
        max_capacity: usize,
    ) -> CoreResult<Self> {
        let mut keys = mutation.keys().await?;
        let counter_next = if keys.iter().any(|key| key == SEQUENCE_COUNTER_KEY) {
            let entry = mutation
                .get(SEQUENCE_COUNTER_KEY)
                .await?
                .ok_or_else(mailbox_codec_error)?;
            Some(entry.value.as_u64().ok_or_else(mailbox_codec_error)?)
        } else {
            None
        };
        keys.retain(|key| key != SEQUENCE_COUNTER_KEY);
        keys.sort();

        let mut stored_entries = Vec::with_capacity(keys.len());
        let mut identities = HashSet::with_capacity(keys.len());
        for key in keys {
            let entry = mutation
                .get(&key)
                .await?
                .ok_or_else(mailbox_codec_error)?;
            let stored: StoredMailboxEntry =
                serde_json::from_value(entry.value).map_err(|_| mailbox_codec_error())?;
            validate_message_id(&stored.message.message_id)?;
            if stored.version != MAILBOX_ENTRY_VERSION
                || !identities.insert(stored.message.message_id.clone())
            {
                return Err(mailbox_codec_error());
            }
            stored_entries.push((key, stored));
        }
        stored_entries.sort_by_key(|(_, stored)| stored.sequence);
        for pair in stored_entries.windows(2) {
            if pair[0].1.sequence == pair[1].1.sequence {
                return Err(mailbox_codec_error());
            }
        }
        if stored_entries.len() > max_capacity {
            return Err(mailbox_capacity_error());
        }
        if let (Some(next), Some((_, last))) = (counter_next, stored_entries.last()) {
            if next <= last.sequence {
                return Err(mailbox_codec_error());
            }
        }

        let mut queue = VecDeque::with_capacity(stored_entries.len());
        for (_, stored) in stored_entries {
            queue.push_back(stored.message);
        }
        Ok(Self {
            max_capacity,
            commit_gate: CommitGate::new(),
            state: Mutex::new(MailboxState { queue }),
        })
    }

    /// Non-destructive copy of currently queued messages in FIFO order.
    pub fn unread(&self) -> Vec<AgentMailboxMessage> {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .queue
            .iter()
            .cloned()
            .collect()
    }

    /// Number of currently queued messages.
    pub fn len(&self) -> usize {
        self.state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .queue
            .len()
    }

    /// Whether no messages are currently queued.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Creation capacity retained for deterministic recovery capture.
    pub fn capacity(&self) -> usize {
        self.max_capacity
    }

    /// Non-destructive snapshot of the unread queue and creation capacity.
    pub fn snapshot(&self) -> AgentMailboxSnapshot {
        let state = self
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        AgentMailboxSnapshot {
            capacity: self.max_capacity,
            unread: state.queue.iter().cloned().collect(),
        }
    }

    /// Rebuilds a non-durable in-memory inbox from a validated snapshot, preserving FIFO order and
    /// capacity. Never publishes durable mutations and never tracks durable counter allocation;
    /// handles that must continue mutating durable mailbox entries must be built with
    /// [`AgentMailbox::load`].
    pub fn from_snapshot(snapshot: &AgentMailboxSnapshot) -> CoreResult<Self> {
        snapshot.validate()?;
        Ok(Self {
            max_capacity: snapshot.capacity,
            commit_gate: CommitGate::new(),
            state: Mutex::new(MailboxState {
                queue: snapshot.unread.iter().cloned().collect(),
            }),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AgentId, DataApplied, DataCommit, DataEntry, DataExpectation, SessionId};
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{mpsc, Arc};
    use std::task::Wake;
    use std::time::Duration;

    struct NoopWake;

    impl Wake for NoopWake {
        fn wake(self: Arc<Self>) {}
    }

    fn noop_waker() -> Waker {
        Waker::from(Arc::new(NoopWake))
    }

    struct ThreadWake(std::thread::Thread);

    impl Wake for ThreadWake {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.unpark();
        }
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        let waker = Waker::from(Arc::new(ThreadWake(std::thread::current())));
        let mut cx = Context::from_waker(&waker);
        let mut pinned = Box::pin(future);
        loop {
            match pinned.as_mut().poll(&mut cx) {
                Poll::Ready(out) => return out,
                Poll::Pending => std::thread::park_timeout(Duration::from_millis(50)),
            }
        }
    }

    fn drive_all<T>(mut pending: Vec<Pin<Box<dyn Future<Output = T> + '_>>>) -> Vec<T> {
        let total = pending.len();
        let mut out: Vec<Option<T>> = Vec::with_capacity(total);
        out.resize_with(total, || None);
        let mut done = 0usize;
        for _round in 0..200_000 {
            if done == total {
                return out.into_iter().map(Option::unwrap).collect();
            }
            for (index, slot) in pending.iter_mut().enumerate() {
                if out[index].is_some() {
                    continue;
                }
                let waker = noop_waker();
                let mut cx = Context::from_waker(&waker);
                if let Poll::Ready(value) = slot.as_mut().poll(&mut cx) {
                    out[index] = Some(value);
                    done += 1;
                }
            }
            std::thread::yield_now();
        }
        panic!("futures did not complete within budget");
    }

    struct TestMutation {
        session_id: SessionId,
        entries: Mutex<BTreeMap<String, DataEntry>>,
        max_capacity: usize,
        max_slot_keys_observed: AtomicUsize,
        ops: AtomicUsize,
    }

    impl TestMutation {
        fn new(max_capacity: usize) -> Self {
            Self {
                session_id: SessionId::new("session-mailbox-test"),
                entries: Mutex::new(BTreeMap::new()),
                max_capacity,
                max_slot_keys_observed: AtomicUsize::new(0),
                ops: AtomicUsize::new(0),
            }
        }

        fn lock_map(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, DataEntry>> {
            self.entries.lock().unwrap_or_else(PoisonError::into_inner)
        }

        fn insert_raw(&self, key: &str, value: serde_json::Value) {
            let mut map = self.lock_map();
            let revision = map.get(key).map(|entry| entry.revision).unwrap_or(0) + 1;
            map.insert(key.to_string(), DataEntry { value, revision });
        }

        fn slot_key_count(map: &BTreeMap<String, DataEntry>) -> usize {
            map.keys().filter(|key| key.as_str() != SEQUENCE_COUNTER_KEY).count()
        }

        fn slot_key_count_now(&self) -> usize {
            Self::slot_key_count(&self.lock_map())
        }

        fn has_counter_key(&self) -> bool {
            self.lock_map().contains_key(SEQUENCE_COUNTER_KEY)
        }

        fn note_op(&self) {
            self.ops.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[async_trait::async_trait]
    impl SessionDataMutation for TestMutation {
        fn session_id(&self) -> &SessionId {
            &self.session_id
        }

        async fn get(&self, key: &str) -> CoreResult<Option<DataEntry>> {
            self.note_op();
            Ok(self.lock_map().get(key).cloned())
        }

        async fn contains(&self, key: &str) -> CoreResult<bool> {
            self.note_op();
            Ok(self.lock_map().contains_key(key))
        }

        async fn keys(&self) -> CoreResult<Vec<String>> {
            self.note_op();
            Ok(self.lock_map().keys().cloned().collect())
        }

        async fn set(
            &self,
            key: &str,
            expectation: DataExpectation,
            value: serde_json::Value,
        ) -> CoreResult<DataMutationOutcome> {
            self.note_op();
            let mut map = self.lock_map();
            let current = map.get(key).cloned();
            let allowed = match expectation {
                DataExpectation::Any => true,
                DataExpectation::Absent => current.is_none(),
                DataExpectation::Revision(revision) => {
                    current.as_ref().map(|entry| entry.revision) == Some(revision)
                }
            };
            if !allowed {
                return Ok(DataMutationOutcome::Conflict { current });
            }
            let revision = current.map(|entry| entry.revision).unwrap_or(0) + 1;
            let entry = DataEntry { value, revision };
            map.insert(key.to_string(), entry.clone());
            if key != SEQUENCE_COUNTER_KEY {
                let slot_count = Self::slot_key_count(&map);
                self.max_slot_keys_observed.fetch_max(slot_count, Ordering::SeqCst);
                assert!(
                    slot_count <= self.max_capacity,
                    "durable slot count {slot_count} exceeded capacity {}",
                    self.max_capacity
                );
            }
            Ok(DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Set(entry),
            }))
        }

        async fn remove(
            &self,
            key: &str,
            expectation: DataExpectation,
        ) -> CoreResult<DataMutationOutcome> {
            self.note_op();
            let mut map = self.lock_map();
            let current = map.get(key).cloned();
            let allowed = match expectation {
                DataExpectation::Any => true,
                DataExpectation::Absent => current.is_none(),
                DataExpectation::Revision(revision) => {
                    current.as_ref().map(|entry| entry.revision) == Some(revision)
                }
            };
            if !allowed {
                return Ok(DataMutationOutcome::Conflict { current });
            }
            match map.remove(key) {
                Some(_) => Ok(DataMutationOutcome::Applied(DataCommit {
                    applied: DataApplied::Removed,
                })),
                None => Ok(DataMutationOutcome::Unchanged),
            }
        }

        async fn clear(&self) -> CoreResult<DataMutationOutcome> {
            self.note_op();
            let removed = self.lock_map().len();
            self.lock_map().clear();
            Ok(DataMutationOutcome::Applied(DataCommit {
                applied: DataApplied::Cleared { removed },
            }))
        }
    }

    fn test_message(id: &str) -> AgentMailboxMessage {
        AgentMailboxMessage {
            message_id: MessageId::new(id.to_string()),
            session_id: SessionId::new("session-mailbox-test"),
            from: AgentId::new("agent-peer"),
            to: AgentId::new("agent-root"),
            kind: "note".to_string(),
            body: format!("body-{id}"),
        }
    }

    fn is_applied(outcome: &DataMutationOutcome) -> bool {
        matches!(outcome, DataMutationOutcome::Applied(_))
    }

    #[test]
    fn independent_loaded_handles_interleaved_push_and_ack_stay_consistent() {
        let capacity = 4usize;
        let mutation = TestMutation::new(capacity);
        let seed = block_on(AgentMailbox::load(&mutation, capacity)).expect("initial load");
        for id in ["seed-a", "seed-b", "seed-c"] {
            let out = block_on(seed.push(&mutation, test_message(id))).expect("seed push");
            assert!(is_applied(&out.mutation));
        }

        // Two independently load()ed handles do not share CommitGate or local sequence state.
        let handle_a = block_on(AgentMailbox::load(&mutation, capacity)).expect("load a");
        let handle_b = block_on(AgentMailbox::load(&mutation, capacity)).expect("load b");

        // Batch 1: 40 concurrent distinct pushes across two handles on capacity 4.
        let mut pushes: Vec<Pin<Box<dyn Future<Output = CoreResult<MailboxPushOutcome>> + '_>>> =
            Vec::new();
        for index in 0..40 {
            let msg = test_message(&format!("m{index}"));
            if index % 2 == 0 {
                pushes.push(Box::pin(handle_a.push(&mutation, msg)));
            } else {
                pushes.push(Box::pin(handle_b.push(&mutation, msg)));
            }
        }
        let mut evicted_ids = HashSet::new();
        let mut overflowed_count = 0usize;
        for result in drive_all(pushes) {
            let outcome = result.expect("concurrent push ok");
            assert!(is_applied(&outcome.mutation), "got {:?}", outcome.mutation);
            if outcome.overflowed {
                overflowed_count += 1;
                assert!(
                    evicted_ids.insert(outcome.evicted.expect("evicted id")),
                    "one durable message ID is evicted at most once"
                );
            } else {
                assert!(outcome.evicted.is_none());
            }
        }
        assert_eq!(overflowed_count, 39, "43 distinct IDs on capacity 4 leave 4 unread");
        assert_eq!(evicted_ids.len(), overflowed_count);

        // Reload must succeed: unique sequences, count <= capacity, counter key ignored.
        let loaded = block_on(AgentMailbox::load(&mutation, capacity)).expect("load after pushes");
        assert_eq!(loaded.len(), 4);
        assert!(mutation.has_counter_key(), "counter key persisted and ignored by load");
        assert!(mutation.max_slot_keys_observed.load(Ordering::SeqCst) <= capacity);

        let mut all_ids = evicted_ids;
        for msg in loaded.unread() {
            assert!(all_ids.insert(msg.message_id), "evicted and unread IDs disjoint");
        }
        assert_eq!(all_ids.len(), 43, "no message lost or duplicated");

        // Cross-handle ack: handle_b pushes a fresh message, handle_a acknowledges by durable ID.
        let extra = block_on(handle_b.push(&mutation, test_message("cross-ack"))).expect("push extra");
        assert!(is_applied(&extra.mutation));
        let acked = block_on(
            handle_a.acknowledge_consumed(&mutation, &MessageId::new("cross-ack")),
        )
        .expect("cross-handle ack");
        assert!(matches!(acked, DataMutationOutcome::Applied(_)));

        // Concurrent duplicate acknowledgements across independent handles never surface Conflict.
        let present = block_on(AgentMailbox::load(&mutation, capacity)).expect("load present");
        for msg in present.unread() {
            let outcomes = drive_all(vec![
                Box::pin(handle_a.acknowledge_consumed(&mutation, &msg.message_id)),
                Box::pin(handle_b.acknowledge_consumed(&mutation, &msg.message_id)),
            ]);
            for result in outcomes {
                let outcome = result.expect("ack ok");
                assert!(
                    matches!(
                        outcome,
                        DataMutationOutcome::Applied(_) | DataMutationOutcome::Unchanged
                    ),
                    "ack never surfaces Conflict after internal retry: {outcome:?}"
                );
            }
        }
        let final_loaded = block_on(AgentMailbox::load(&mutation, capacity)).expect("final load");
        assert!(final_loaded.is_empty());
        assert_eq!(mutation.slot_key_count_now(), 0);
        assert!(mutation.max_slot_keys_observed.load(Ordering::SeqCst) <= capacity);
    }

    #[test]
    fn threaded_independent_loaded_handles_keep_bounded_slots_and_loadable_state() {
        let capacity = 6usize;
        let mutation = Arc::new(TestMutation::new(capacity));
        std::thread::scope(|scope| {
            let mut threads = Vec::new();
            for thread_index in 0..4 {
                let mutation = Arc::clone(&mutation);
                threads.push(scope.spawn(move || {
                    let handle = block_on(AgentMailbox::load(mutation.as_ref(), capacity))
                        .expect("per-thread load");
                    for step in 0..20 {
                        let id = format!("t{thread_index}-m{step}");
                        let pushed = block_on(
                            handle.push(mutation.as_ref(), test_message(&id)),
                        )
                        .expect("thread push");
                        assert!(matches!(pushed.mutation, DataMutationOutcome::Applied(_)));
                        if step % 3 == 2 {
                            block_on(handle.acknowledge_consumed(
                                mutation.as_ref(),
                                &MessageId::new(&id),
                            ))
                            .expect("thread ack");
                        }
                    }
                }));
            }
            for thread in threads {
                thread.join().expect("thread join");
            }
        });
        let loaded = block_on(AgentMailbox::load(mutation.as_ref(), capacity))
            .expect("load after threaded run");
        assert!(loaded.len() <= capacity);
        assert!(mutation.max_slot_keys_observed.load(Ordering::SeqCst) <= capacity);
    }

    #[test]
    fn counter_key_ignored_by_load_and_malformed_or_overflowing_counter_fails_clean() {
        let mutation = TestMutation::new(3);
        let mailbox = block_on(AgentMailbox::load(&mutation, 3)).expect("empty load");
        block_on(mailbox.push(&mutation, test_message("one"))).expect("push one");
        assert!(mutation.has_counter_key());
        let reloaded = block_on(AgentMailbox::load(&mutation, 3)).expect("load with counter");
        assert_eq!(reloaded.len(), 1);
        assert_eq!(reloaded.unread()[0].message_id, MessageId::new("one"));

        // Malformed counter value rejects load and fails push without changing slots or live queue.
        mutation.insert_raw(SEQUENCE_COUNTER_KEY, serde_json::json!("not-a-number"));
        assert!(block_on(AgentMailbox::load(&mutation, 3)).is_err());
        assert!(block_on(mailbox.push(&mutation, test_message("two"))).is_err());
        assert_eq!(mailbox.unread().len(), 1);
        assert_eq!(mutation.slot_key_count_now(), 1);

        // Counter overflow (next-to-allocate == u64::MAX) fails clean with LimitExceeded.
        let overflow_counter = TestMutation::new(3);
        overflow_counter.insert_raw(SEQUENCE_COUNTER_KEY, serde_json::json!(u64::MAX));
        let handle = block_on(AgentMailbox::load(&overflow_counter, 3)).expect("load u64 max");
        let err = block_on(handle.push(&overflow_counter, test_message("never"))).unwrap_err();
        assert!(matches!(err, CoreError::LimitExceeded { .. }), "got {err:?}");
        assert!(handle.is_empty());
        assert_eq!(overflow_counter.slot_key_count_now(), 0);
    }

    #[test]
    fn reentrant_waker_on_guard_drop_and_future_drop_runs_outside_mutex_without_deadlock() {
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            struct ReentrantWaker {
                gate: Arc<CommitGate>,
                lock_free: Arc<AtomicBool>,
                polled: Arc<AtomicBool>,
            }

            impl ReentrantWaker {
                fn on_wake(&self) {
                    let free = self.gate.state.try_lock().is_ok();
                    self.lock_free.store(free, Ordering::SeqCst);
                    // Synchronously poll a fresh future on the same gate inside `wake`.
                    let mut probe = Box::pin(self.gate.lock());
                    let waker = noop_waker();
                    let mut cx = Context::from_waker(&waker);
                    let _ = probe.as_mut().poll(&mut cx);
                    drop(probe);
                    self.polled.store(true, Ordering::SeqCst);
                }
            }

            impl Wake for ReentrantWaker {
                fn wake(self: Arc<Self>) {
                    self.on_wake();
                }
                fn wake_by_ref(self: &Arc<Self>) {
                    self.on_wake();
                }
            }

            let gate = Arc::new(CommitGate::new());
            // 1) Guard Drop wake with reentrant poller.
            let guard1 = block_on(gate.lock());
            let lock_free1 = Arc::new(AtomicBool::new(false));
            let polled1 = Arc::new(AtomicBool::new(false));
            let waker1 = Waker::from(Arc::new(ReentrantWaker {
                gate: Arc::clone(&gate),
                lock_free: Arc::clone(&lock_free1),
                polled: Arc::clone(&polled1),
            }));
            let mut f2 = Box::pin(gate.lock());
            {
                let mut cx = Context::from_waker(&waker1);
                assert!(f2.as_mut().poll(&mut cx).is_pending());
            }
            drop(guard1);
            assert!(lock_free1.load(Ordering::SeqCst), "lock released before guard Drop wake");
            assert!(polled1.load(Ordering::SeqCst), "reentrant wake polled gate");
            let guard2 = block_on(f2);
            drop(guard2);

            // 2) Pending front future Drop wake of a reentrant next waiter.
            let held = block_on(gate.lock());
            let mut front = Box::pin(gate.lock());
            {
                let waker = noop_waker();
                let mut cx = Context::from_waker(&waker);
                assert!(front.as_mut().poll(&mut cx).is_pending());
            }
            let lock_free2 = Arc::new(AtomicBool::new(false));
            let polled2 = Arc::new(AtomicBool::new(false));
            let waker2 = Waker::from(Arc::new(ReentrantWaker {
                gate: Arc::clone(&gate),
                lock_free: Arc::clone(&lock_free2),
                polled: Arc::clone(&polled2),
            }));
            let mut next = Box::pin(gate.lock());
            {
                let mut cx = Context::from_waker(&waker2);
                assert!(next.as_mut().poll(&mut cx).is_pending());
            }
            drop(front);
            assert!(lock_free2.load(Ordering::SeqCst), "lock released before future Drop wake");
            assert!(polled2.load(Ordering::SeqCst), "future Drop reentrant poll ran");
            drop(next);
            drop(held);
            tx.send(()).unwrap();
        });

        rx.recv_timeout(Duration::from_secs(5))
            .expect("reentrant gate wake must never deadlock");
    }
}
