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
        owner: None,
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
