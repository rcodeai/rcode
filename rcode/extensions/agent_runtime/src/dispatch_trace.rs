//! Memory-only per-agent dispatch diagnostics (`PROTO-API-14`, `AGT-API-04`).

mod counts;

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use rcode_protocol::{
    AgentId, ContextDecision, ContextDispatchTrace, ContextRequestCounts, ModelSpec,
    TokenMeasurements, TurnId,
};
use crate::util::lock_or_recover;

pub(crate) use counts::request_counts;

/// Process-wide snapshot version source so generations never collide across live handles.
static NEXT_GENERATION: AtomicU64 = AtomicU64::new(1);

fn next_generation() -> u64 {
    NEXT_GENERATION.fetch_add(1, Ordering::Relaxed)
}

struct TraceEntry {
    turn_id: TurnId,
    snapshot: Arc<ContextDispatchTrace>,
}

/// Per-live-session, per-agent store of the last actual provider invocation.
///
/// Only counts and staged diagnostics are retained; no request body or private payload is
/// stored. The store retires with its live `SessionHandle` and is never inherited.
#[derive(Default)]
pub(crate) struct DispatchTraces {
    agents: Mutex<HashMap<AgentId, TraceEntry>>,
}

impl DispatchTraces {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// Publishes one actual provider invocation as the agent's current snapshot.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn publish(
        &self,
        agent: AgentId,
        turn_id: TurnId,
        call_id: u64,
        target: ModelSpec,
        window: Option<u64>,
        counts: ContextRequestCounts,
        decisions: Vec<ContextDecision>,
    ) -> Arc<ContextDispatchTrace> {
        let snapshot = Arc::new(ContextDispatchTrace {
            generation: next_generation(),
            call_id,
            target,
            window,
            counts,
            measurements: None,
            decisions,
        });
        let mut agents = lock_or_recover(&self.agents);
        agents.insert(agent, TraceEntry {
            turn_id,
            snapshot: Arc::clone(&snapshot),
        });
        snapshot
    }

    /// Attaches original provider measurements once to the matching agent, turn, and call.
    pub(crate) fn attach_measurements(
        &self,
        agent: &AgentId,
        turn_id: &TurnId,
        call_id: u64,
        measurements: TokenMeasurements,
    ) -> bool {
        let mut agents = lock_or_recover(&self.agents);
        let Some(entry) = agents.get_mut(agent) else {
            return false;
        };
        if entry.turn_id != *turn_id
            || entry.snapshot.call_id != call_id
            || entry.snapshot.measurements.is_some()
        {
            return false;
        }
        let mut updated = (*entry.snapshot).clone();
        updated.generation = next_generation();
        updated.measurements = Some(measurements);
        entry.snapshot = Arc::new(updated);
        true
    }

    pub(crate) fn get(&self, agent: &AgentId) -> Option<Arc<ContextDispatchTrace>> {
        lock_or_recover(&self.agents)
            .get(agent)
            .map(|entry| Arc::clone(&entry.snapshot))
    }
}

/// Shared per-iteration staging slot for projection decisions.
///
/// Decisions are consumed only by the provider invocation of the exact projection and are
/// never exposed through published snapshots or the dispatch-trace bridge.
#[derive(Default)]
pub(crate) struct PendingDecisions {
    decisions: Mutex<Option<Vec<ContextDecision>>>,
}

impl PendingDecisions {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    pub(crate) fn clear(&self) {
        *lock_or_recover(&self.decisions) = None;
    }

    pub(crate) fn stage(&self, decisions: Vec<ContextDecision>) {
        *lock_or_recover(&self.decisions) = Some(decisions);
    }

    pub(crate) fn take(&self) -> Vec<ContextDecision> {
        lock_or_recover(&self.decisions).take().unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcode_protocol::{ContextDecisionAction, ContextDecisionReason};

    fn target(provider: &str, model: &str) -> ModelSpec {
        ModelSpec {
            provider: provider.to_string(),
            model: model.to_string(),
            thinking_level: None,
        }
    }

    fn counts(messages: u64) -> ContextRequestCounts {
        ContextRequestCounts {
            messages,
            ..ContextRequestCounts::default()
        }
    }

    fn decision(reference: &str) -> ContextDecision {
        ContextDecision {
            refs: vec![reference.to_string()],
            action: ContextDecisionAction::Included,
            reason: ContextDecisionReason::Retained,
            token_delta: None,
        }
    }

    #[test]
    fn generation_is_unique_across_live_handles() {
        let first = DispatchTraces::new();
        let second = DispatchTraces::new();
        let agent = AgentId::new("a");
        let one = first.publish(
            agent.clone(),
            TurnId::new("t1"),
            0,
            target("p", "m"),
            Some(100),
            counts(1),
            Vec::new(),
        );
        let two = second.publish(
            agent.clone(),
            TurnId::new("t1"),
            0,
            target("p", "m"),
            Some(100),
            counts(1),
            Vec::new(),
        );
        assert_ne!(one.generation, two.generation);
        assert!(two.generation > one.generation);
        let three = first.publish(
            agent,
            TurnId::new("t1"),
            1,
            target("p", "m"),
            None,
            counts(2),
            Vec::new(),
        );
        assert!(three.generation > two.generation);
    }

    #[test]
    fn snapshots_are_isolated_per_agent_and_preserve_physical_target() {
        let store = DispatchTraces::new();
        let root = AgentId::new("s.agent-0");
        let child = AgentId::new("s.agent-1");
        let root_target = target("p", "m1");
        let child_target = target("q", "m2");
        let root_decisions = vec![decision("context://history/m1")];
        store.publish(
            root.clone(),
            TurnId::new("t1"),
            3,
            root_target.clone(),
            Some(4096),
            counts(5),
            root_decisions.clone(),
        );
        let root_snapshot = store.get(&root).expect("root trace is published");
        assert_eq!(root_snapshot.target, root_target);
        assert_eq!(root_snapshot.window, Some(4096));
        assert_eq!(root_snapshot.counts, counts(5));
        assert_eq!(root_snapshot.decisions, root_decisions);
        assert_eq!(root_snapshot.call_id, 3);
        assert!(store.get(&child).is_none());

        store.publish(
            child.clone(),
            TurnId::new("t1"),
            0,
            child_target.clone(),
            None,
            counts(1),
            Vec::new(),
        );
        let root_after = store.get(&root).expect("root trace stays published");
        let child_snapshot = store.get(&child).expect("child trace is published");
        assert_eq!(root_after.target, root_target);
        assert_eq!(child_snapshot.target, child_target);
        assert_eq!(child_snapshot.window, None);
        assert_eq!(root_after.counts, counts(5));
        assert_eq!(child_snapshot.counts, counts(1));
        assert_eq!(root_after.decisions, root_decisions);
    }

    #[test]
    fn measurements_attach_once_to_matching_agent_turn_and_call() {
        let store = DispatchTraces::new();
        let root = AgentId::new("s.agent-0");
        let child = AgentId::new("s.agent-1");
        let turn = TurnId::new("turn-1");
        let root_snapshot = store.publish(
            root.clone(),
            turn.clone(),
            4,
            target("p", "m"),
            Some(100),
            counts(2),
            vec![decision("ref")],
        );
        let child_snapshot = store.publish(
            child.clone(),
            turn.clone(),
            4,
            target("q", "n"),
            None,
            counts(1),
            Vec::new(),
        );
        assert!(root_snapshot.measurements.is_none());

        let measured = TokenMeasurements {
            input_tokens: Some(10),
            output_tokens: Some(4),
            cache_read_input_tokens: Some(0),
            cache_write_input_tokens: None,
        };
        assert!(!store.attach_measurements(&root, &TurnId::new("other"), 4, measured));
        assert!(!store.attach_measurements(&root, &turn, 5, measured));
        assert!(!store.attach_measurements(&AgentId::new("absent"), &turn, 4, measured));
        assert!(store.get(&root).unwrap().measurements.is_none());
        assert!(store.get(&child).unwrap().measurements.is_none());

        assert!(store.attach_measurements(&root, &turn, 4, measured));
        let updated = store.get(&root).unwrap();
        assert_eq!(updated.measurements, Some(measured));
        assert_eq!(updated.counts, counts(2));
        assert_eq!(updated.decisions, vec![decision("ref")]);
        assert!(updated.generation > root_snapshot.generation);
        assert!(!store.attach_measurements(
            &root,
            &turn,
            4,
            TokenMeasurements {
                input_tokens: Some(99),
                ..TokenMeasurements::default()
            },
        ));
        assert_eq!(store.get(&root).unwrap().measurements, Some(measured));
        let child_after = store.get(&child).unwrap();
        assert_eq!(child_after.measurements, None);
        assert_eq!(child_after.generation, child_snapshot.generation);

        let newer = store.publish(
            root.clone(),
            turn.clone(),
            6,
            target("p", "m"),
            Some(100),
            counts(7),
            Vec::new(),
        );
        assert!(!store.attach_measurements(
            &root,
            &turn,
            4,
            TokenMeasurements {
                input_tokens: Some(55),
                ..TokenMeasurements::default()
            },
        ));
        let current = store.get(&root).unwrap();
        assert_eq!(current.generation, newer.generation);
        assert!(current.measurements.is_none());

        let newer_measured = TokenMeasurements {
            input_tokens: Some(0),
            output_tokens: Some(0),
            ..TokenMeasurements::default()
        };
        assert!(store.attach_measurements(&root, &turn, 6, newer_measured));
        assert_eq!(store.get(&root).unwrap().measurements, Some(newer_measured));
    }

    #[test]
    fn pending_decisions_clear_stage_and_take_once() {
        let pending = PendingDecisions::new();
        let first = vec![decision("a")];
        let recovered = vec![decision("b")];
        pending.stage(first.clone());
        pending.clear();
        assert!(
            pending.take().is_empty(),
            "a fresh projection must not inherit stale decisions"
        );
        pending.stage(recovered.clone());
        assert_eq!(pending.take(), recovered, "recovered decisions remain pending");
        assert!(
            pending.take().is_empty(),
            "take must not repeat consumed decisions"
        );
        pending.stage(recovered.clone());
        pending.stage(first.clone());
        assert_eq!(pending.take(), first, "the latest staged decisions win");
    }
}
