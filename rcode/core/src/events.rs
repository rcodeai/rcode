//! Dual-semantic, scope-aware async event bus.
//!
//! Spec: CORE-API-06, CTR-EVT-01, CORE-ACC-04
use crate::error::{CoreError, CoreResult};
use crate::keys::{DeliveryMode, EventEnvelope, EventTopic};
use crate::scope::{Scope, ScopeId};
use crate::util::{lock_or_recover, now_ms};
use std::any::{type_name, Any};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::{broadcast, mpsc};
/// Per-subscriber bounded buffer for `Reliable` delivery. Private implementation detail:
/// no public API exposes it; `publish` awaits capacity instead of dropping.
const RELIABLE_CHANNEL_CAPACITY: usize = 256;
/// Per-topic ring kept for non-blocking observation (`Broadcast` and `subscribe_observer`).
/// Private implementation detail; overflow only surfaces through `lagged_count`.
const OBSERVER_RING_CAPACITY: usize = 64;
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScopeFilter {
    All,
    Exact(ScopeId),
    Subtree(ScopeId),
}
impl ScopeFilter {
    fn matches(self, scope_id: ScopeId, lineage: &[ScopeId]) -> bool {
        match self {
            ScopeFilter::All => true,
            ScopeFilter::Exact(id) => scope_id == id,
            ScopeFilter::Subtree(id) => lineage.contains(&id),
        }
    }
}
struct ReliableSub<T: Send + Sync + 'static> {
    id: u64,
    filter: ScopeFilter,
    sender: mpsc::Sender<EventEnvelope<T>>,
}
struct TopicChannels<T: Send + Sync + 'static> {
    reliable: Mutex<Vec<ReliableSub<T>>>,
    observers: broadcast::Sender<EventEnvelope<T>>,
}
impl<T: Send + Sync + 'static> TopicChannels<T> {
    fn new() -> Self {
        let (observers, _) = broadcast::channel(OBSERVER_RING_CAPACITY);
        Self { reliable: Mutex::new(Vec::new()), observers }
    }
}
struct TopicEntry {
    name: &'static str,
    type_name: &'static str,
    delivery: DeliveryMode,
    channels: Arc<dyn Any + Send + Sync>,
}
impl TopicEntry {
    fn typed<T: Send + Sync + 'static>(&self) -> CoreResult<Arc<TopicChannels<T>>> {
        Arc::clone(&self.channels).downcast::<TopicChannels<T>>().map_err(|_| {
            CoreError::EventTypeMismatch { topic: self.name.to_string(), expected: self.type_name }
        })
    }
}
struct EventBusInner {
    topics: Mutex<HashMap<&'static str, Arc<TopicEntry>>>,
    next_event_id: AtomicU64,
    next_subscription_id: AtomicU64,
}
/// Scope-aware typed pub/sub bus shared by a scope tree (`CORE-API-06`).
#[derive(Clone)]
pub struct EventBus {
    inner: Arc<EventBusInner>,
}
impl EventBus {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(EventBusInner {
                topics: Mutex::new(HashMap::new()),
                next_event_id: AtomicU64::new(1),
                next_subscription_id: AtomicU64::new(1),
            }),
        }
    }
    fn topic_entry<T: Send + Sync + 'static>(&self, topic: &EventTopic<T>) -> CoreResult<Arc<TopicEntry>> {
        let mut topics = lock_or_recover(&self.inner.topics);
        if let Some(entry) = topics.get(topic.name()) {
            return Ok(Arc::clone(entry));
        }
        let entry = Arc::new(TopicEntry {
            name: topic.name(),
            type_name: type_name::<T>(),
            delivery: topic.delivery(),
            channels: Arc::new(TopicChannels::<T>::new()),
        });
        topics.insert(topic.name(), Arc::clone(&entry));
        Ok(entry)
    }
    /// Publishes one typed event, returning its generated monotonic event ID even with zero
    /// subscribers. `Reliable` subscribers exert bounded backpressure without message loss;
    /// observers receive shared `Arc<T>` payloads without blocking the publisher.
    pub async fn publish<T: Send + Sync + 'static>(
        &self,
        topic: &EventTopic<T>,
        scope: &Scope,
        source: impl Into<String>,
        correlation_id: Option<String>,
        payload: T,
    ) -> CoreResult<u64> {
        let channels = self.topic_entry(topic)?.typed::<T>()?;
        let id = self.inner.next_event_id.fetch_add(1, Ordering::Relaxed);
        let envelope = EventEnvelope {
            id,
            correlation_id,
            scope_id: scope.id(),
            scope_lineage: scope.lineage(),
            topic: topic.name(),
            source: source.into(),
            timestamp_ms: now_ms(),
            payload: Arc::new(payload),
        };
        let targets = {
            let subscriptions = lock_or_recover(&channels.reliable);
            subscriptions.iter().map(|sub| (sub.id, sub.filter, sub.sender.clone())).collect::<Vec<_>>()
        };
        let mut closed = Vec::new();
        for (subscription, filter, sender) in targets {
            if filter.matches(envelope.scope_id, &envelope.scope_lineage)
                && sender.send(envelope.clone()).await.is_err()
            {
                closed.push(subscription);
            }
        }
        if !closed.is_empty() {
            lock_or_recover(&channels.reliable).retain(|sub| !closed.contains(&sub.id));
        }
        // `Broadcast`/observer receivers are lossy by design; no receivers is not an error.
        let _ = channels.observers.send(envelope);
        Ok(id)
    }
    /// Subscribes with the topic's declared delivery semantics.
    pub fn subscribe<T: Send + Sync + 'static>(
        &self,
        topic: &EventTopic<T>,
        filter: ScopeFilter,
    ) -> CoreResult<EventReceiver<T>> {
        let entry = self.topic_entry(topic)?;
        let channels = entry.typed::<T>()?;
        match entry.delivery {
            DeliveryMode::Broadcast => Ok(EventReceiver {
                filter,
                lagged: 0,
                inner: ReceiverKind::Observers(channels.observers.subscribe()),
            }),
            DeliveryMode::Reliable => {
                let (sender, receiver) = mpsc::channel(RELIABLE_CHANNEL_CAPACITY);
                let id = self.inner.next_subscription_id.fetch_add(1, Ordering::Relaxed);
                lock_or_recover(&channels.reliable).push(ReliableSub { id, filter, sender });
                Ok(EventReceiver { filter, lagged: 0, inner: ReceiverKind::Reliable(receiver) })
            }
        }
    }
    /// Read-only, lag-tracking subscription that never backpressures producers (`CTR-DEC-09`).
    pub fn subscribe_observer<T: Send + Sync + 'static>(
        &self,
        topic: &EventTopic<T>,
        filter: ScopeFilter,
    ) -> CoreResult<EventReceiver<T>> {
        let channels = self.topic_entry(topic)?.typed::<T>()?;
        let inner = ReceiverKind::Observers(channels.observers.subscribe());
        Ok(EventReceiver { filter, lagged: 0, inner })
    }
}
enum ReceiverKind<T: Send + Sync + 'static> {
    Reliable(mpsc::Receiver<EventEnvelope<T>>),
    Observers(broadcast::Receiver<EventEnvelope<T>>),
}
pub struct EventReceiver<T: Send + Sync + 'static> {
    filter: ScopeFilter,
    lagged: u64,
    inner: ReceiverKind<T>,
}
impl<T: Send + Sync + 'static> EventReceiver<T> {
    pub async fn recv(&mut self) -> Option<EventEnvelope<T>> {
        let filter = self.filter;
        match &mut self.inner {
            ReceiverKind::Reliable(receiver) => receiver.recv().await,
            ReceiverKind::Observers(receiver) => loop {
                match receiver.recv().await {
                    Ok(envelope) => {
                        if filter.matches(envelope.scope_id, &envelope.scope_lineage) {
                            return Some(envelope);
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        self.lagged = self.lagged.saturating_add(skipped);
                    }
                    Err(broadcast::error::RecvError::Closed) => return None,
                }
            },
        }
    }
    pub fn lagged_count(&self) -> u64 { self.lagged }

    /// Drains a bounded snapshot of pending observer events without waiting.
    /// Returns `None` for `Reliable` receivers without consuming anything, and `Some(events)`
    /// for observers, including an empty vector when no positions are pending.
    pub fn drain_observer_snapshot(&mut self) -> Option<Vec<EventEnvelope<T>>> {
        let filter = self.filter;
        match &mut self.inner {
            ReceiverKind::Reliable(_) => None,
            ReceiverKind::Observers(receiver) => Some(drain_observer_positions(
                receiver,
                filter,
                &mut self.lagged,
                || {},
            )),
        }
    }
}

fn drain_observer_positions<T, F>(
    receiver: &mut broadcast::Receiver<EventEnvelope<T>>,
    filter: ScopeFilter,
    lagged: &mut u64,
    mut after_receive: F,
) -> Vec<EventEnvelope<T>>
where
    T: Send + Sync + 'static,
    F: FnMut(),
{
    let mut remaining = receiver.len();
    let mut events = Vec::new();
    while remaining > 0 {
        match receiver.try_recv() {
            Ok(envelope) => {
                remaining -= 1;
                if filter.matches(envelope.scope_id, &envelope.scope_lineage) {
                    events.push(envelope);
                }
                after_receive();
            }
            Err(broadcast::error::TryRecvError::Lagged(skipped)) => {
                *lagged = lagged.saturating_add(skipped);
                remaining =
                    remaining.saturating_sub(usize::try_from(skipped).unwrap_or(usize::MAX));
            }
            Err(
                broadcast::error::TryRecvError::Empty | broadcast::error::TryRecvError::Closed,
            ) => break,
        }
    }
    events
}

#[cfg(test)]
mod tests {
    use super::{drain_observer_positions, ScopeFilter, OBSERVER_RING_CAPACITY};
    use crate::keys::EventEnvelope;
    use crate::scope::Scope;
    use std::sync::Arc;
    use tokio::sync::broadcast;

    fn snapshot_envelope(id: u64, scope: &Scope) -> EventEnvelope<u64> {
        EventEnvelope {
            id,
            correlation_id: None,
            scope_id: scope.id(),
            scope_lineage: scope.lineage(),
            topic: "snapshot.test",
            source: "test".to_string(),
            timestamp_ms: 0,
            payload: Arc::new(id),
        }
    }

    #[tokio::test]
    async fn observer_snapshot_stops_at_capture_after_crossing_lag() {
        let target = Scope::new_root(Default::default());
        let other = Scope::new_root(Default::default());
        let (sender, mut receiver) = broadcast::channel(OBSERVER_RING_CAPACITY);
        for (id, scope) in [(1, &other), (2, &other), (3, &target), (4, &target)] {
            assert!(sender.send(snapshot_envelope(id, scope)).is_ok());
        }

        let mut lagged = 0;
        let mut consumed = 0;
        let events = drain_observer_positions(
            &mut receiver,
            ScopeFilter::Exact(target.id()),
            &mut lagged,
            || {
                consumed += 1;
                if consumed == 2 {
                    for id in 5..(OBSERVER_RING_CAPACITY as u64 + 6) {
                        assert!(sender.send(snapshot_envelope(id, &target)).is_ok());
                    }
                }
            },
        );

        assert_eq!(consumed, 2);
        assert!(events.is_empty());
        assert_eq!(lagged, 3);
        assert_eq!(receiver.try_recv().unwrap().id, 6);
    }
}
