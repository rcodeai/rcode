use crate::util::{lock_or_recover, now_ms};
use rcode_core::{CoreError, CoreResult, StateKey};
use rcode_protocol::{
    AgentId, SessionId, TokenMeasurements, ToolCallResult, TurnCompletionStatus,
    TurnDisplayAnchor, TurnDisplayAnchorKind, TurnId, TurnMetricsRecord, TurnMetricsTotals,
};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicU64, Ordering};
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
    root_record_id: Option<String>,
    parent_agent_id: Option<AgentId>,
    root_reply_ordinals: Option<Arc<AtomicU64>>,
    agent_id: AgentId,
    turn_id: TurnId,
    started_at: Instant,
    totals: Arc<Mutex<TurnMetricsTotals>>,
    recordable: bool,
}

impl ExecutionMetrics {
    /// Fresh per-execution identity retained even when metrics persistence is disabled.
    pub(crate) fn execution_record_id(&self) -> &str {
        &self.record_id
    }

    pub(crate) fn root(agent_id: AgentId, turn_id: TurnId) -> Self {
        let record_id = Uuid::new_v4().to_string();
        Self {
            root_record_id: Some(record_id.clone()),
            root_reply_ordinals: Some(Arc::new(AtomicU64::new(0))),
            record_id,
            parent_record_id: None,
            parent_agent_id: None,
            agent_id,
            turn_id,
            started_at: Instant::now(),
            totals: Arc::new(Mutex::new(TurnMetricsTotals::default())),
            recordable: true,
        }
    }

    pub(crate) fn child(
        agent_id: AgentId,
        turn_id: TurnId,
        parent: Option<&Self>,
    ) -> Self {
        let parent = parent.filter(|parent| parent.recordable);
        Self {
            record_id: Uuid::new_v4().to_string(),
            parent_record_id: parent.map(|parent| parent.record_id.clone()),
            root_record_id: parent.and_then(|parent| parent.root_record_id.clone()),
            parent_agent_id: parent.map(|parent| parent.agent_id.clone()),
            root_reply_ordinals: parent.and_then(|parent| parent.root_reply_ordinals.clone()),
            agent_id,
            turn_id,
            started_at: Instant::now(),
            totals: Arc::new(Mutex::new(TurnMetricsTotals::default())),
            recordable: parent.is_some(),
        }
    }

    pub(crate) fn execution_input_anchor(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<TurnDisplayAnchor> {
        self.display_anchor(session_id, TurnDisplayAnchorKind::ExecutionInput, None)
    }

    pub(crate) fn final_reply_anchor(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<TurnDisplayAnchor> {
        let ordinal = if self.parent_record_id.is_some() {
            Some(self.next_root_reply_ordinal()?)
        } else {
            None
        };
        self.display_anchor(session_id, TurnDisplayAnchorKind::FinalReply, ordinal)
    }

    fn display_anchor(
        &self,
        session_id: &SessionId,
        kind: TurnDisplayAnchorKind,
        root_reply_ordinal: Option<u64>,
    ) -> CoreResult<TurnDisplayAnchor> {
        let root_record_id = self.root_record_id.clone().ok_or_else(|| {
            CoreError::Config("turn display anchor ancestry is unavailable".to_string())
        })?;
        let (parent_record_id, parent_agent_id) =
            match (&self.parent_record_id, &self.parent_agent_id) {
                (Some(record_id), Some(agent_id)) => {
                    (Some(record_id.clone()), Some(agent_id.clone()))
                }
                (None, None) => (None, None),
                _ => {
                    return Err(CoreError::Config(
                        "turn display anchor parent identity is incomplete".to_string(),
                    ))
                }
            };
        let is_child = parent_record_id.is_some();
        if root_reply_ordinal.map_or(false, |ordinal| ordinal == 0)
            || (kind == TurnDisplayAnchorKind::FinalReply && is_child)
                != root_reply_ordinal.is_some()
        {
            return Err(CoreError::Config(
                "turn display anchor reply ordinal is invalid".to_string(),
            ));
        }
        if !is_child && root_record_id != self.record_id {
            return Err(CoreError::Config(
                "root turn display anchor has inconsistent execution identity".to_string(),
            ));
        }
        Ok(TurnDisplayAnchor {
            session_id: session_id.clone(),
            agent_id: self.agent_id.clone(),
            turn_id: self.turn_id.clone(),
            record_id: self.record_id.clone(),
            root_record_id,
            parent_record_id,
            parent_agent_id,
            kind,
            root_reply_ordinal,
        })
    }

    fn next_root_reply_ordinal(&self) -> CoreResult<u64> {
        let ordinals = self.root_reply_ordinals.as_ref().ok_or_else(|| {
            CoreError::Config("turn display anchor reply sequence is unavailable".to_string())
        })?;
        ordinals
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |last| last.checked_add(1))
            .ok()
            .and_then(|last| last.checked_add(1))
            .ok_or_else(|| CoreError::LimitExceeded {
                resource: "root_reply_ordinal".to_string(),
                limit: usize::MAX,
            })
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

    pub(crate) fn observe_provider_with_request_output(
        &self,
        measurements: TokenMeasurements,
        request_output_duration_ns: Option<NonZeroU64>,
    ) {
        lock_or_recover(&self.totals)
            .observe_provider_with_request_output(measurements, request_output_duration_ns);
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
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn root_reply_ordinal_exhaustion_does_not_wrap() {
        let session_id = SessionId::new("session");
        let root = ExecutionMetrics::root(AgentId::new("root"), TurnId::new("root-turn"));
        let child = ExecutionMetrics::child(
            AgentId::new("child"),
            TurnId::new("child-turn"),
            Some(&root),
        );

        root.root_reply_ordinals
            .as_ref()
            .expect("root reply sequence")
            .store(u64::MAX - 1, Ordering::Relaxed);
        let last = child
            .final_reply_anchor(&session_id)
            .expect("maximum nonwrapping ordinal");
        assert_eq!(last.root_reply_ordinal, Some(u64::MAX));
        assert!(matches!(
            child.final_reply_anchor(&session_id),
            Err(CoreError::LimitExceeded { .. })
        ));
        assert_eq!(
            root.root_reply_ordinals
                .as_ref()
                .expect("root reply sequence")
                .load(Ordering::Relaxed),
            u64::MAX
        );
    }
}
