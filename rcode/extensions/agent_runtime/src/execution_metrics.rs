use crate::util::{lock_or_recover, now_ms};
use rcode_core::StateKey;
use rcode_protocol::{
    AgentId, TokenMeasurements, ToolCallResult, TurnCompletionStatus, TurnId, TurnMetricsRecord,
    TurnMetricsTotals,
};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use uuid::Uuid;

/// Execution identity and exclusive observations carried only within runtime-created scopes.
pub(crate) const EXECUTION_METRICS: StateKey<ExecutionMetrics> =
    StateKey::new("agent_runtime.execution_metrics");

#[derive(Clone)]
pub(crate) struct ExecutionMetrics {
    record_id: String,
    parent_record_id: Option<String>,
    agent_id: AgentId,
    turn_id: TurnId,
    started_at: Instant,
    totals: Arc<Mutex<TurnMetricsTotals>>,
    recordable: bool,
}

impl ExecutionMetrics {
    pub(crate) fn root(agent_id: AgentId, turn_id: TurnId) -> Self {
        Self::new(agent_id, turn_id, None, true)
    }

    pub(crate) fn child(
        agent_id: AgentId,
        turn_id: TurnId,
        parent: Option<&Self>,
    ) -> Self {
        let parent = parent.filter(|parent| parent.recordable);
        Self::new(
            agent_id,
            turn_id,
            parent.map(|parent| parent.record_id.clone()),
            parent.is_some(),
        )
    }

    fn new(
        agent_id: AgentId,
        turn_id: TurnId,
        parent_record_id: Option<String>,
        recordable: bool,
    ) -> Self {
        Self {
            record_id: Uuid::new_v4().to_string(),
            parent_record_id,
            agent_id,
            turn_id,
            started_at: Instant::now(),
            totals: Arc::new(Mutex::new(TurnMetricsTotals::default())),
            recordable,
        }
    }


    pub(crate) fn record(&self, status: TurnCompletionStatus) -> Option<TurnMetricsRecord> {
        self.recordable.then(|| TurnMetricsRecord {
            record_id: self.record_id.clone(),
            parent_record_id: self.parent_record_id.clone(),
            agent_id: self.agent_id.clone(),
            turn_id: self.turn_id.clone(),
            status,
            completed_at_ms: now_ms(),
            duration_ms: u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX),
            totals: lock_or_recover(&self.totals).clone(),
        })
    }

    pub(crate) fn observe_provider(&self, measurements: TokenMeasurements) {
        lock_or_recover(&self.totals).observe_provider(measurements);
    }

    pub(crate) fn observe_tools(&self, results: &[ToolCallResult]) {
        let mut totals = lock_or_recover(&self.totals);
        for result in results {
            if result.is_error {
                totals.tool_failures = totals.tool_failures.saturating_add(1);
            } else {
                totals.tool_successes = totals.tool_successes.saturating_add(1);
            }
        }
    }
}
