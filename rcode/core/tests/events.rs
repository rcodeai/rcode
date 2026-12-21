//! `CORE-ACC-04`: reliable backpressure, broadcast sharing and lag, non-blocking observers,
//! subscriber pruning, scope filtering, event IDs, and type-mismatch rejection.
//!
//! CTR-INV-07: every test owns its own bus/scope; async synchronization uses channels only.

use rcode_core::{
    ConfigDocument, CoreError, DeliveryMode, EventBus, EventOwner, EventTopic, Scope, ScopeFilter,
    ScopeId,
};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;

const RELIABLE: EventTopic<u64> = EventTopic::new("test.reliable", DeliveryMode::Reliable);
const BROADCAST: EventTopic<u64> = EventTopic::new("test.broadcast", DeliveryMode::Broadcast);
const NAMES: EventTopic<String> = EventTopic::new("test.types", DeliveryMode::Reliable);
const NUMBERS: EventTopic<u32> = EventTopic::new("test.types", DeliveryMode::Broadcast);

struct CaptureProbe {
    calls: AtomicUsize,
    marker: AtomicU64,
}

#[derive(Debug, PartialEq, Eq)]
struct CapturedOwner {
    scope_id: ScopeId,
    marker: u64,
}

fn capture_probe(scope: &Scope) -> Option<EventOwner> {
    let probe = scope.service::<CaptureProbe>()?;
    probe.calls.fetch_add(1, Ordering::SeqCst);
    Some(Arc::new(CapturedOwner {
        scope_id: scope.id(),
        marker: probe.marker.load(Ordering::SeqCst),
    }) as EventOwner)
}

const OWNED: EventTopic<u64> = EventTopic::new("test.owner.snapshot", DeliveryMode::Reliable)
    .with_owner_capture(capture_probe);
const UNMARKED: EventTopic<u64> = EventTopic::new("test.owner.unmarked", DeliveryMode::Broadcast);
const CONFLICT_MARKED: EventTopic<u64> =
    EventTopic::new("test.owner.conflict", DeliveryMode::Broadcast).with_owner_capture(capture_probe);
// Same name, payload, delivery, and callback address, but a distinct declaration site.
const CONFLICT_MARKED_OTHER: EventTopic<u64> =
    EventTopic::new("test.owner.conflict", DeliveryMode::Broadcast).with_owner_capture(capture_probe);
const CONFLICT_UNMARKED: EventTopic<u64> =
    EventTopic::new("test.owner.conflict", DeliveryMode::Broadcast);
const CONFLICT_DELIVERY: EventTopic<u64> =
    EventTopic::new("test.owner.conflict", DeliveryMode::Reliable);

fn scope() -> Scope {
    Scope::new_root(ConfigDocument::new())
}

fn bus() -> EventBus {
    EventBus::new()
}

#[tokio::test]
async fn publish_without_subscribers_returns_monotonic_event_ids() {
    let bus = bus();
    let scope = scope();
    let first = bus
        .publish(&RELIABLE, &scope, "test", None, 1u64)
        .await
        .unwrap();
    let second = bus
        .publish(&RELIABLE, &scope, "test", None, 2u64)
        .await
        .unwrap();
    let third = bus
        .publish(&BROADCAST, &scope, "test", None, 3u64)
        .await
        .unwrap();
    assert!(first < second && second < third, "ids must be monotonic");
}

#[tokio::test]
async fn reliable_delivery_never_drops_under_backpressure() {
    const TOTAL: u64 = 512;
    let bus = bus();
    let scope = scope();
    let mut receiver = bus.subscribe(&RELIABLE, ScopeFilter::All).unwrap();
    let publisher = {
        let bus = bus.clone();
        let scope = scope.clone();
        tokio::spawn(async move {
            for value in 0..TOTAL {
                bus.publish(&RELIABLE, &scope, "publisher", None, value)
                    .await
                    .unwrap();
            }
        })
    };

    let mut received = Vec::new();
    for _ in 0..TOTAL {
        let envelope = timeout(Duration::from_secs(5), receiver.recv())
            .await
            .expect("reliable delivery stalled")
            .expect("reliable channel closed");
        received.push(*envelope.payload);
    }
    publisher.await.unwrap();

    assert_eq!(received, (0..TOTAL).collect::<Vec<_>>());
    assert_eq!(receiver.lagged_count(), 0);
}

#[tokio::test]
async fn broadcast_shares_arc_payloads_with_every_subscriber() {
    let bus = bus();
    let root = scope();
    let child = root.fork();
    let mut first = bus.subscribe(&BROADCAST, ScopeFilter::All).unwrap();
    let mut second = bus.subscribe(&BROADCAST, ScopeFilter::All).unwrap();
    let id = bus
        .publish(&BROADCAST, &child, "source.ext", Some("corr-1".into()), 7u64)
        .await
        .unwrap();

    let left = first.recv().await.unwrap();
    let right = second.recv().await.unwrap();
    assert_eq!(left.id, id);
    assert_eq!(right.id, id);
    assert!(Arc::ptr_eq(&left.payload, &right.payload));
    assert_eq!(*left.payload, 7);
    assert_eq!(left.topic, "test.broadcast");
    assert_eq!(left.source, "source.ext");
    assert_eq!(left.correlation_id.as_deref(), Some("corr-1"));
    assert_eq!(left.scope_id, child.id());
    assert_eq!(left.scope_lineage.as_ref(), child.lineage().as_ref());
    assert!(left.timestamp_ms > 0);
}

#[tokio::test]
async fn broadcast_lag_is_counted() {
    const TOTAL: u64 = 1_000;
    let bus = bus();
    let scope = scope();
    let mut receiver = bus.subscribe(&BROADCAST, ScopeFilter::All).unwrap();
    for value in 0..TOTAL {
        bus.publish(&BROADCAST, &scope, "test", None, value)
            .await
            .unwrap();
    }

    let envelope = receiver.recv().await.unwrap();
    assert!(receiver.lagged_count() > 0);
    assert!(*envelope.payload > 0, "lag must skip the oldest events");
}

#[tokio::test]
async fn observer_subscription_never_backpressures_reliable_producers() {
    const TOTAL: u64 = 2_048;
    let bus = bus();
    let scope = scope();
    let mut observer = bus.subscribe_observer(&RELIABLE, ScopeFilter::All).unwrap();
    let publisher = {
        let bus = bus.clone();
        let scope = scope.clone();
        tokio::spawn(async move {
            for value in 0..TOTAL {
                bus.publish(&RELIABLE, &scope, "test", None, value)
                    .await
                    .unwrap();
            }
        })
    };
    timeout(Duration::from_secs(5), publisher)
        .await
        .expect("observers must never backpressure Reliable publishers")
        .unwrap();

    let envelope = observer.recv().await.unwrap();
    assert!(observer.lagged_count() > 0);
    assert!(*envelope.payload > 0);
}

#[tokio::test]
async fn owner_is_snapshotted_once_at_publish_and_shared_across_deliveries() {
    let bus = bus();
    let root = scope();
    let child = root.fork();
    let probe = Arc::new(CaptureProbe {
        calls: AtomicUsize::new(0),
        marker: AtomicU64::new(7),
    });
    root.register_service(Arc::clone(&probe)).unwrap();
    let mut subscriber = bus.subscribe(&OWNED, ScopeFilter::All).unwrap();
    let mut observer = bus.subscribe_observer(&OWNED, ScopeFilter::All).unwrap();

    let id = bus.publish(&OWNED, &child, "test", None, 1u64).await.unwrap();
    assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
    probe.marker.store(99, Ordering::SeqCst);

    let delivered = subscriber.recv().await.unwrap();
    let observed = observer.recv().await.unwrap();
    assert_eq!(delivered.id, id);
    assert_eq!(observed.id, id);
    for envelope in [&delivered, &observed] {
        let owner = envelope.owner.as_ref().expect("owner marker must be captured");
        assert_eq!(
            owner.downcast_ref::<CapturedOwner>(),
            Some(&CapturedOwner { scope_id: child.id(), marker: 7 })
        );
    }
    let delivered_owner = delivered.owner.as_ref().unwrap();
    let observed_owner = observed.owner.as_ref().unwrap();
    assert!(Arc::ptr_eq(delivered_owner, observed_owner));
    let cloned = delivered.clone();
    assert!(Arc::ptr_eq(cloned.owner.as_ref().unwrap(), delivered_owner));
    assert_eq!(*cloned.payload, 1);
}

#[tokio::test]
async fn unmarked_topic_carries_no_owner() {
    let bus = bus();
    let scope = scope();
    let mut receiver = bus.subscribe(&UNMARKED, ScopeFilter::All).unwrap();
    bus.publish(&UNMARKED, &scope, "test", None, 5u64).await.unwrap();
    let envelope = receiver.recv().await.unwrap();
    assert_eq!(*envelope.payload, 5);
    assert!(envelope.owner.is_none());
}

#[tokio::test]
async fn conflicting_topic_policies_are_rejected() {
    let bus = bus();
    let scope = scope();
    bus.publish(&CONFLICT_UNMARKED, &scope, "test", None, 1u64).await.unwrap();
    assert!(matches!(
        bus.publish(&CONFLICT_MARKED, &scope, "test", None, 2u64).await,
        Err(CoreError::EventPublishFailed { .. })
    ));
    assert!(matches!(
        bus.subscribe(&CONFLICT_MARKED, ScopeFilter::All),
        Err(CoreError::EventPublishFailed { .. })
    ));
    assert!(matches!(
        bus.subscribe_observer(&CONFLICT_DELIVERY, ScopeFilter::All),
        Err(CoreError::EventPublishFailed { .. })
    ));
    bus.publish(&CONFLICT_UNMARKED, &scope, "test", None, 3u64).await.unwrap();

    let reverse = EventBus::new();
    reverse.publish(&CONFLICT_MARKED, &scope, "test", None, 1u64).await.unwrap();
    assert!(matches!(
        reverse.subscribe_observer(&CONFLICT_UNMARKED, ScopeFilter::All),
        Err(CoreError::EventPublishFailed { .. })
    ));
    assert!(matches!(
        reverse.publish(&CONFLICT_UNMARKED, &scope, "test", None, 2u64).await,
        Err(CoreError::EventPublishFailed { .. })
    ));

    let marked = EventBus::new();
    marked.publish(&CONFLICT_MARKED, &scope, "test", None, 1u64).await.unwrap();
    assert!(matches!(
        marked.publish(&CONFLICT_MARKED_OTHER, &scope, "test", None, 2u64).await,
        Err(CoreError::EventPublishFailed { .. })
    ));
    assert!(matches!(
        marked.subscribe(&CONFLICT_MARKED_OTHER, ScopeFilter::All),
        Err(CoreError::EventPublishFailed { .. })
    ));
    marked.publish(&CONFLICT_MARKED, &scope, "test", None, 3u64).await.unwrap();
}

#[tokio::test]
async fn reliable_topic_delivers_to_subscribers_and_observers() {
    let bus = bus();
    let scope = scope();
    let mut subscriber = bus.subscribe(&RELIABLE, ScopeFilter::All).unwrap();
    let mut observer = bus.subscribe_observer(&RELIABLE, ScopeFilter::All).unwrap();
    for value in 0..3u64 {
        bus.publish(&RELIABLE, &scope, "test", None, value)
            .await
            .unwrap();
    }
    for value in 0..3u64 {
        assert_eq!(*subscriber.recv().await.unwrap().payload, value);
        assert_eq!(*observer.recv().await.unwrap().payload, value);
    }
    assert_eq!(subscriber.lagged_count(), 0);
    assert_eq!(observer.lagged_count(), 0);
}

#[tokio::test]
async fn scope_filters_route_exactly_and_by_subtree() {
    let bus = bus();
    let root = scope();
    let child_a = root.fork();
    let child_b = root.fork();
    let grandchild = child_a.fork();
    let mut all = bus.subscribe_observer(&BROADCAST, ScopeFilter::All).unwrap();
    let mut exact_a = bus
        .subscribe_observer(&BROADCAST, ScopeFilter::Exact(child_a.id()))
        .unwrap();
    let mut exact_b = bus
        .subscribe_observer(&BROADCAST, ScopeFilter::Exact(child_b.id()))
        .unwrap();
    let mut subtree_root = bus
        .subscribe_observer(&BROADCAST, ScopeFilter::Subtree(root.id()))
        .unwrap();
    let mut subtree_a = bus
        .subscribe_observer(&BROADCAST, ScopeFilter::Subtree(child_a.id()))
        .unwrap();

    bus.publish(&BROADCAST, &grandchild, "test", None, 1u64)
        .await
        .unwrap();
    bus.publish(&BROADCAST, &child_b, "test", None, 2u64)
        .await
        .unwrap();
    bus.publish(&BROADCAST, &child_a, "test", None, 3u64)
        .await
        .unwrap();

    for expected in [1u64, 2, 3] {
        assert_eq!(*all.recv().await.unwrap().payload, expected);
    }
    assert_eq!(*exact_a.recv().await.unwrap().payload, 3);
    assert_eq!(*exact_b.recv().await.unwrap().payload, 2);
    for expected in [1u64, 2, 3] {
        assert_eq!(*subtree_root.recv().await.unwrap().payload, expected);
    }
    for expected in [1u64, 3] {
        assert_eq!(*subtree_a.recv().await.unwrap().payload, expected);
    }
}

#[tokio::test]
async fn event_type_mismatch_is_rejected() {
    let bus = bus();
    let scope = scope();
    bus.subscribe(&NAMES, ScopeFilter::All).unwrap();
    let mismatch = bus.subscribe(&NUMBERS, ScopeFilter::All);
    assert!(matches!(mismatch, Err(CoreError::EventTypeMismatch { .. })));

    match bus.publish(&NUMBERS, &scope, "test", None, 7u32).await {
        Err(CoreError::EventTypeMismatch { topic, expected }) => {
            assert_eq!(topic, "test.types");
            assert_eq!(expected, std::any::type_name::<String>());
        }
        other => panic!("expected EventTypeMismatch, got {other:?}"),
    }
}

#[tokio::test]
async fn closed_receivers_are_pruned_and_live_subscribers_unaffected() {
    let bus = bus();
    let scope = scope();
    let mut live = bus.subscribe(&RELIABLE, ScopeFilter::All).unwrap();
    drop(bus.subscribe(&RELIABLE, ScopeFilter::All).unwrap());

    for value in 0..4u64 {
        bus.publish(&RELIABLE, &scope, "test", None, value)
            .await
            .unwrap();
    }
    let mut replacement = bus.subscribe(&RELIABLE, ScopeFilter::All).unwrap();
    bus.publish(&RELIABLE, &scope, "test", None, 99u64)
        .await
        .unwrap();

    for value in 0..4u64 {
        assert_eq!(*live.recv().await.unwrap().payload, value);
    }
    assert_eq!(*live.recv().await.unwrap().payload, 99);
    assert_eq!(*replacement.recv().await.unwrap().payload, 99);
}

#[tokio::test]
async fn reliable_subscribers_each_receive_every_event() {
    let bus = bus();
    let scope = scope();
    let mut first = bus.subscribe(&RELIABLE, ScopeFilter::All).unwrap();
    let mut second = bus.subscribe(&RELIABLE, ScopeFilter::All).unwrap();
    for value in 0..3u64 {
        bus.publish(&RELIABLE, &scope, "test", None, value)
            .await
            .unwrap();
    }
    for value in 0..3u64 {
        assert_eq!(*first.recv().await.unwrap().payload, value);
        assert_eq!(*second.recv().await.unwrap().payload, value);
    }
}

#[tokio::test]
async fn reliable_snapshot_drain_does_not_consume_events() {
    let bus = bus();
    let scope = scope();
    let mut receiver = bus.subscribe(&RELIABLE, ScopeFilter::All).unwrap();
    let event_id = bus
        .publish(&RELIABLE, &scope, "test", None, 42)
        .await
        .unwrap();

    assert!(receiver.drain_observer_snapshot().is_none());
    let event = receiver.recv().await.unwrap();
    assert_eq!(event.id, event_id);
    assert_eq!(*event.payload, 42);
    assert_eq!(receiver.lagged_count(), 0);
}

#[tokio::test]
async fn observer_snapshot_filters_pending_positions_and_bounds_reads() {
    let bus = bus();
    let parent = scope();
    let selected = parent.fork();
    let excluded = parent.fork();
    let mut receiver = bus
        .subscribe_observer(&RELIABLE, ScopeFilter::Exact(selected.id()))
        .unwrap();

    assert!(receiver.drain_observer_snapshot().unwrap().is_empty());
    bus.publish(&RELIABLE, &excluded, "test", None, 0)
        .await
        .unwrap();
    let first = bus
        .publish(&RELIABLE, &selected, "test", None, 1)
        .await
        .unwrap();
    bus.publish(&RELIABLE, &excluded, "test", None, 0)
        .await
        .unwrap();
    let second = bus
        .publish(&RELIABLE, &selected, "test", None, 2)
        .await
        .unwrap();

    let snapshot = receiver.drain_observer_snapshot().unwrap();
    assert_eq!(
        snapshot.iter().map(|event| event.id).collect::<Vec<_>>(),
        vec![first, second]
    );
    assert_eq!(
        snapshot
            .iter()
            .map(|event| *event.payload)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(receiver.lagged_count(), 0);
    assert!(receiver.drain_observer_snapshot().unwrap().is_empty());

    let after_snapshot = bus
        .publish(&RELIABLE, &selected, "test", None, 3)
        .await
        .unwrap();
    let later = receiver.drain_observer_snapshot().unwrap();
    assert_eq!(
        later.iter().map(|event| event.id).collect::<Vec<_>>(),
        vec![after_snapshot]
    );
}

#[tokio::test]
async fn observer_snapshot_accounts_for_every_skipped_position() {
    const TOTAL: u64 = 512;
    let bus = bus();
    let scope = scope();
    let mut receiver = bus.subscribe(&BROADCAST, ScopeFilter::All).unwrap();
    for value in 0..TOTAL {
        bus.publish(&BROADCAST, &scope, "test", None, value)
            .await
            .unwrap();
    }

    let snapshot = receiver.drain_observer_snapshot().unwrap();
    let skipped = receiver.lagged_count();
    assert!(skipped > 0);
    assert_eq!(snapshot.len() as u64 + skipped, TOTAL);
    for (offset, event) in snapshot.iter().enumerate() {
        assert_eq!(*event.payload, skipped + offset as u64);
    }
    assert!(receiver.drain_observer_snapshot().unwrap().is_empty());
}
