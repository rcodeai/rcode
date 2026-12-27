use crate::util::{lock_or_recover, now_ms};
use rcode_core::{CoreError, CoreResult, StateKey};
use rcode_protocol::{
    AgentId, SessionId, TokenMeasurements, ToolCallResult, TurnCompletionStatus,
    TurnDisplayAnchor, TurnDisplayAnchorKind, TurnId, TurnInterval, TurnMetricsRecord,
    TurnMetricsTotals, TurnMetricsView,
};
use std::collections::{HashMap, HashSet};
use std::num::NonZeroU64;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;
use uuid::Uuid;

/// Execution identity and exclusive observations carried only within runtime-created scopes.
pub(crate) const EXECUTION_METRICS: StateKey<ExecutionMetrics> =
    StateKey::new("agent_runtime.execution_metrics");

struct ActiveTurnSnapshot {
    agent_id: AgentId,
    turn_id: TurnId,
    parent_record_id: Option<String>,
    intervals: Vec<TurnInterval>,
    totals: TurnMetricsTotals,
    duration_ms: u64,
    completed_at_ms: u64,
}

/// Session-scoped frozen interval snapshots for active `load_turn_status` and child view reads.
///
/// Entries are keyed by exact session and execution record identity so identical record IDs in
/// different sessions never mix, and are retired after the terminal journal append attempt.
#[derive(Clone, Default)]
pub(crate) struct ActiveTurnIntervals {
    entries: Arc<Mutex<HashMap<SessionId, HashMap<String, ActiveTurnSnapshot>>>>,
}

impl ActiveTurnIntervals {
    #[cfg(test)]
    fn publish(
        &self,
        session_id: &SessionId,
        record_id: &str,
        agent_id: &AgentId,
        turn_id: &TurnId,
        parent_record_id: Option<&str>,
        intervals: &[TurnInterval],
    ) {
        let last = intervals.last();
        self.publish_snapshot(
            session_id,
            record_id,
            agent_id,
            turn_id,
            parent_record_id,
            intervals,
            last.map(|interval| interval.totals).unwrap_or_default(),
            last.map_or(0, |interval| interval.duration_ms),
            last.map_or(0, |interval| interval.completed_at_ms),
        );
    }

    #[allow(clippy::too_many_arguments)]
    fn publish_snapshot(
        &self,
        session_id: &SessionId,
        record_id: &str,
        agent_id: &AgentId,
        turn_id: &TurnId,
        parent_record_id: Option<&str>,
        intervals: &[TurnInterval],
        totals: TurnMetricsTotals,
        duration_ms: u64,
        completed_at_ms: u64,
    ) {
        let snapshot = ActiveTurnSnapshot {
            agent_id: agent_id.clone(),
            turn_id: turn_id.clone(),
            parent_record_id: parent_record_id.map(str::to_string),
            intervals: intervals.to_vec(),
            totals,
            duration_ms,
            completed_at_ms,
        };
        lock_or_recover(&self.entries)
            .entry(session_id.clone())
            .or_default()
            .insert(record_id.to_string(), snapshot);
    }

    /// Takes one bounded session-scoped snapshot of full record views for exact requested record
    /// IDs. Entries are cloned only for those IDs, preserve frozen intervals, and are omitted if
    /// their interval identity is malformed.
    pub(crate) fn scoped_record_views(
        &self,
        session_id: &SessionId,
        record_ids: &[String],
    ) -> Vec<TurnMetricsView> {
        if record_ids.is_empty() {
            return Vec::new();
        }
        let entries = lock_or_recover(&self.entries);
        let Some(session_entries) = entries.get(session_id) else {
            return Vec::new();
        };
        let mut views = Vec::new();
        let mut seen = HashSet::new();
        for record_id in record_ids {
            if !seen.insert(record_id.as_str()) {
                continue;
            }
            let Some(snapshot) = session_entries.get(record_id) else {
                continue;
            };
            let record = TurnMetricsRecord {
                record_id: record_id.clone(),
                parent_record_id: snapshot.parent_record_id.clone(),
                agent_id: snapshot.agent_id.clone(),
                turn_id: snapshot.turn_id.clone(),
                status: TurnCompletionStatus::Completed,
                completed_at_ms: snapshot.completed_at_ms,
                duration_ms: snapshot.duration_ms,
                totals: snapshot.totals,
                response_ledger: true,
                intervals: snapshot.intervals.clone(),
            };
            if record.validate_intervals().is_err() {
                continue;
            }
            views.push(TurnMetricsView::from(record));
        }
        views
    }

    fn retire(&self, session_id: &SessionId, record_id: &str) {
        let mut entries = lock_or_recover(&self.entries);
        if let Some(session_entries) = entries.get_mut(session_id) {
            session_entries.remove(record_id);
            if session_entries.is_empty() {
                entries.remove(session_id);
            }
        }
    }

    /// Removes every active snapshot belonging to one session on close, removal or shutdown.
    pub(crate) fn retire_session(&self, session_id: &SessionId) {
        lock_or_recover(&self.entries).remove(session_id);
    }

    /// Selects the latest frozen interval when no index is supplied, or the exact zero-based
    /// interval index when supplied, distinguishing an absent snapshot from a missing interval.
    pub(crate) fn lookup(
        &self,
        session_id: &SessionId,
        record_id: &str,
        interval_index: Option<u32>,
    ) -> ActiveIntervalLookup {
        let entries = lock_or_recover(&self.entries);
        let Some(snapshot) = entries.get(session_id).and_then(|rows| rows.get(record_id)) else {
            return ActiveIntervalLookup::Absent;
        };
        let interval = match interval_index {
            Some(index) => snapshot.intervals.get(index as usize),
            None => snapshot.intervals.last(),
        };
        let Some(interval) = interval else {
            return ActiveIntervalLookup::MissingInterval;
        };
        ActiveIntervalLookup::Selected(interval.to_view(
            &snapshot.agent_id,
            &snapshot.turn_id,
            snapshot.parent_record_id.clone(),
        ))
    }

    /// Selects the exact frozen interval carrying one terminal tool execution identity.
    ///
    /// Matching requires the same session entry, exact agent and turn identity, exact root/child
    /// lineage shape, and an interval whose `tool_execution_id` equals the supplied presentation
    /// identity. Absent, retired, cross-session, malformed, or ambiguous matches return `None`.
    pub(crate) fn matching_tool_interval(
        &self,
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        is_root: bool,
        tool_execution_id: &str,
    ) -> Option<TurnInterval> {
        if tool_execution_id.trim().is_empty() {
            return None;
        }
        let entries = lock_or_recover(&self.entries);
        let session_entries = entries.get(session_id)?;
        let mut matched: Option<TurnInterval> = None;
        for (record_id, snapshot) in session_entries {
            if &snapshot.agent_id != agent_id || &snapshot.turn_id != turn_id {
                continue;
            }
            if snapshot.parent_record_id.is_none() != is_root {
                continue;
            }
            for (position, interval) in snapshot.intervals.iter().enumerate() {
                let expected_index = u32::try_from(position).ok()?;
                if interval.record_id != *record_id || interval.index != expected_index {
                    return None;
                }
                if interval.tool_execution_id.as_deref() == Some(tool_execution_id) {
                    if matched.is_some() {
                        return None;
                    }
                    matched = Some(interval.clone());
                }
            }
        }
        matched
    }
}

/// Result of one exact active interval lookup for controller status reads.
pub(crate) enum ActiveIntervalLookup {
    Selected(TurnMetricsView),
    MissingInterval,
    Absent,
}

#[derive(Default)]
struct ExecutionMetricsState {
    totals: TurnMetricsTotals,
    /// Exclusive measurements for the one currently pending accepted real provider response.
    /// `None` means no response interval is open, so tool outcomes are kept in execution totals
    /// only and cannot bleed into the next response interval.
    pending: Option<TurnMetricsTotals>,
    intervals: Vec<TurnInterval>,
    last_elapsed_ms: u64,
}

/// Returns the process-local ordinal allocator shared by restored child continuations for one
/// exact (session, root execution) pair, seeded above already-assigned ordinals.
fn restored_reply_ordinals(
    session_id: &SessionId,
    root_record_id: &str,
    seed: u64,
) -> Arc<AtomicU64> {
    static ALLOCATORS: std::sync::LazyLock<
        Mutex<HashMap<(SessionId, String), std::sync::Weak<AtomicU64>>>,
    > = std::sync::LazyLock::new(|| Mutex::new(HashMap::new()));
    let mut allocators = lock_or_recover(&ALLOCATORS);
    allocators.retain(|_, allocator| allocator.strong_count() > 0);
    let key = (session_id.clone(), root_record_id.to_string());
    if let Some(existing) = allocators.get(&key).and_then(|allocator| allocator.upgrade()) {
        existing.fetch_max(seed, Ordering::Relaxed);
        return existing;
    }
    let allocator = Arc::new(AtomicU64::new(seed));
    allocators.insert(key, Arc::downgrade(&allocator));
    allocator
}

#[derive(Clone)]
pub(crate) struct ExecutionMetrics {
    record_id: String,
    parent_record_id: Option<String>,
    root_record_id: Option<String>,
    parent_agent_id: Option<AgentId>,
    root_reply_ordinals: Option<Arc<AtomicU64>>,
    agent_id: AgentId,
    turn_id: TurnId,
    session_id: SessionId,
    active_intervals: Arc<ActiveTurnIntervals>,
    started_at: Instant,
    started_at_ms: u64,
    state: Arc<Mutex<ExecutionMetricsState>>,
    recordable: bool,
}

impl ExecutionMetrics {
    /// Fresh per-execution identity retained even when metrics persistence is disabled.
    pub(crate) fn execution_record_id(&self) -> &str {
        &self.record_id
    }

    /// Direct parent execution identity, when this is a child execution.
    pub(crate) fn parent_record_id(&self) -> Option<&str> {
        self.parent_record_id.as_deref()
    }

    /// Direct parent agent identity, when this is a child execution.
    pub(crate) fn parent_agent_id(&self) -> Option<&AgentId> {
        self.parent_agent_id.as_ref()
    }

    pub(crate) fn root(
        agent_id: AgentId,
        turn_id: TurnId,
        session_id: SessionId,
        active_intervals: Arc<ActiveTurnIntervals>,
    ) -> Self {
        let record_id = Uuid::new_v4().to_string();
        let root_reply_ordinals = restored_reply_ordinals(&session_id, &record_id, 0);
        Self {
            root_record_id: Some(record_id.clone()),
            root_reply_ordinals: Some(root_reply_ordinals),
            record_id,
            parent_record_id: None,
            parent_agent_id: None,
            agent_id,
            turn_id,
            session_id,
            active_intervals,
            started_at: Instant::now(),
            started_at_ms: now_ms(),
            state: Arc::new(Mutex::new(ExecutionMetricsState::default())),
            recordable: true,
        }
    }

    pub(crate) fn child(
        agent_id: AgentId,
        turn_id: TurnId,
        parent: Option<&Self>,
        session_id: SessionId,
        active_intervals: Arc<ActiveTurnIntervals>,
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
            session_id,
            active_intervals,
            started_at: Instant::now(),
            started_at_ms: now_ms(),
            state: Arc::new(Mutex::new(ExecutionMetricsState::default())),
            recordable: parent.is_some(),
        }
    }

    /// Builds one fresh child execution that retains stored root/direct-parent lineage for an
    /// autonomous report continuation (`AGT-API-05`).
    ///
    /// `root_reply_ordinal_seed` is the highest already-assigned ordinal under
    /// `root_record_id`; the allocator is shared per (session, root execution) so concurrent
    /// restored child continuations never reuse an ordinal.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn restored_child(
        agent_id: AgentId,
        turn_id: TurnId,
        session_id: SessionId,
        root_record_id: String,
        parent_record_id: String,
        parent_agent_id: AgentId,
        root_reply_ordinal_seed: u64,
        active_intervals: Arc<ActiveTurnIntervals>,
    ) -> Self {
        let record_id = Uuid::new_v4().to_string();
        let root_reply_ordinals = restored_reply_ordinals(
            &session_id,
            &root_record_id,
            root_reply_ordinal_seed,
        );
        Self {
            record_id,
            parent_record_id: Some(parent_record_id),
            root_record_id: Some(root_record_id),
            parent_agent_id: Some(parent_agent_id),
            root_reply_ordinals: Some(root_reply_ordinals),
            agent_id,
            turn_id,
            session_id,
            active_intervals,
            started_at: Instant::now(),
            started_at_ms: now_ms(),
            state: Arc::new(Mutex::new(ExecutionMetricsState::default())),
            recordable: true,
        }
    }

    pub(crate) fn execution_input_anchor(
        &self,
        session_id: &SessionId,
    ) -> CoreResult<TurnDisplayAnchor> {
        self.display_anchor(session_id, TurnDisplayAnchorKind::ExecutionInput, None, None)
    }

    pub(crate) fn final_reply_anchor(
        &self,
        session_id: &SessionId,
        interval_index: u32,
    ) -> CoreResult<TurnDisplayAnchor> {
        let ordinal = if self.parent_record_id.is_some() {
            Some(self.next_root_reply_ordinal()?)
        } else {
            None
        };
        self.display_anchor(
            session_id,
            TurnDisplayAnchorKind::FinalReply,
            ordinal,
            Some(interval_index),
        )
    }

    fn display_anchor(
        &self,
        session_id: &SessionId,
        kind: TurnDisplayAnchorKind,
        root_reply_ordinal: Option<u64>,
        interval_index: Option<u32>,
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
        if (kind == TurnDisplayAnchorKind::FinalReply) != interval_index.is_some() {
            return Err(CoreError::Config(
                "turn display anchor interval index is invalid".to_string(),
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
            interval_index,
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
        if !self.recordable {
            return None;
        }
        let state = lock_or_recover(&self.state);
        let duration_ms = u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX);
        Some(TurnMetricsRecord {
            record_id: self.record_id.clone(),
            parent_record_id: self.parent_record_id.clone(),
            agent_id: self.agent_id.clone(),
            turn_id: self.turn_id.clone(),
            status,
            completed_at_ms: now_ms(),
            duration_ms,
            totals: state.totals,
            response_ledger: true,
            intervals: state.intervals.clone(),
        })
    }

    /// Returns the zero-based index that the pending accepted response interval will receive.
    pub(crate) fn next_interval_index(&self) -> CoreResult<u32> {
        let state = lock_or_recover(&self.state);
        if state.pending.is_none() {
            return Err(CoreError::Config(
                "no accepted provider response interval is pending".to_string(),
            ));
        }
        u32::try_from(state.intervals.len()).map_err(|_| CoreError::LimitExceeded {
            resource: "turn_interval".to_string(),
            limit: u32::MAX as usize,
        })
    }

    /// Verifies one runtime-authored reply anchor against this execution and returns its
    /// stamped response interval index.
    pub(crate) fn reply_interval_index(&self, anchor: &TurnDisplayAnchor) -> Option<u32> {
        if anchor.kind != TurnDisplayAnchorKind::FinalReply
            || anchor.session_id != self.session_id
            || anchor.agent_id != self.agent_id
            || anchor.turn_id != self.turn_id
            || anchor.record_id != self.record_id
            || self.root_record_id.as_deref() != Some(anchor.root_record_id.as_str())
            || anchor.parent_record_id.as_deref() != self.parent_record_id.as_deref()
            || anchor.parent_agent_id.as_ref() != self.parent_agent_id.as_ref()
        {
            return None;
        }
        anchor.interval_index
    }

    /// Freezes one exclusive interval window since the previous freeze, or from execution origin
    /// for the first interval.
    ///
    /// Returns `None` when no accepted real provider response is pending, so synthetic or
    /// non-response work creates no response interval and its pending usage cannot merge into a
    /// later response.
    pub(crate) fn freeze_interval(&self, tool_execution_id: Option<String>) -> Option<TurnInterval> {
        let mut state = lock_or_recover(&self.state);
        let index = u32::try_from(state.intervals.len()).ok()?;
        let pending = state.pending.take()?;
        Some(self.push_interval(&mut state, index, pending, tool_execution_id))
    }

    /// Freezes a displayed reply at its exact stamped interval index. Calling this after the
    /// retained append already froze the reply returns the existing interval; a failed append
    /// never calls this, retaining its usage only in execution totals.
    pub(crate) fn freeze_reply_interval(
        &self,
        expected_index: u32,
    ) -> CoreResult<TurnInterval> {
        let mut state = lock_or_recover(&self.state);
        if let Some(existing) = state.intervals.get(expected_index as usize) {
            if existing.index != expected_index {
                return Err(CoreError::Config(
                    "stamped response interval identity is inconsistent".to_string(),
                ));
            }
            return Ok(existing.clone());
        }
        let next_index = u32::try_from(state.intervals.len()).map_err(|_| {
            CoreError::LimitExceeded {
                resource: "turn_interval".to_string(),
                limit: u32::MAX as usize,
            }
        })?;
        if next_index != expected_index {
            return Err(CoreError::Config(
                "stamped response interval index does not match the next interval".to_string(),
            ));
        }
        let pending = state.pending.take().ok_or_else(|| {
            CoreError::Config("accepted provider response interval is unavailable".to_string())
        })?;
        Ok(self.push_interval(&mut state, expected_index, pending, None))
    }

    /// Drops the pending accepted response from interval accumulation while retaining its
    /// measurements in execution totals.
    pub(crate) fn discard_pending_interval(&self) {
        lock_or_recover(&self.state).pending = None;
    }

    fn push_interval(
        &self,
        state: &mut ExecutionMetricsState,
        index: u32,
        totals: TurnMetricsTotals,
        tool_execution_id: Option<String>,
    ) -> TurnInterval {
        let elapsed_ms = u64::try_from(self.started_at.elapsed().as_millis()).unwrap_or(u64::MAX);
        let duration_ms = elapsed_ms.saturating_sub(state.last_elapsed_ms);
        state.last_elapsed_ms = elapsed_ms;
        let completed_at_ms = self.started_at_ms.saturating_add(elapsed_ms);
        let interval = TurnInterval {
            record_id: self.record_id.clone(),
            index,
            tool_execution_id,
            duration_ms,
            completed_at_ms,
            totals,
        };
        state.intervals.push(interval.clone());
        if self.recordable {
            self.active_intervals.publish_snapshot(
                &self.session_id,
                &self.record_id,
                &self.agent_id,
                &self.turn_id,
                self.parent_record_id.as_deref(),
                &state.intervals,
                state.totals,
                elapsed_ms,
                completed_at_ms,
            );
        }
        interval
    }

    /// Retires the active snapshot after the terminal journal append attempt completes.
    pub(crate) fn retire_active(&self) {
        if self.recordable {
            self.active_intervals
                .retire(&self.session_id, &self.record_id);
        }
    }

    pub(crate) fn observe_provider_with_request_output(
        &self,
        measurements: TokenMeasurements,
        request_output_duration_ns: Option<NonZeroU64>,
    ) {
        let mut state = lock_or_recover(&self.state);
        state
            .totals
            .observe_provider_with_request_output(measurements, request_output_duration_ns);
        // Every accepted real provider response starts its own interval. Any prior pending
        // response stays in execution totals only, never attributed to this response.
        let mut pending = TurnMetricsTotals::default();
        pending.observe_provider_with_request_output(measurements, request_output_duration_ns);
        state.pending = Some(pending);
    }

    pub(crate) fn observe_tools(&self, results: &[ToolCallResult]) {
        let mut state = lock_or_recover(&self.state);
        observe_tool_results(&mut state.totals, results);
        if let Some(pending) = state.pending.as_mut() {
            observe_tool_results(pending, results);
        }
    }
}

fn observe_tool_results(totals: &mut TurnMetricsTotals, results: &[ToolCallResult]) {
    for result in results {
        if result.is_error {
            totals.tool_failures = totals.tool_failures.saturating_add(1);
        } else {
            totals.tool_successes = totals.tool_successes.saturating_add(1);
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn provider_measurements(input: u64, output: u64) -> TokenMeasurements {
        TokenMeasurements {
            input_tokens: Some(input),
            output_tokens: Some(output),
            cache_read_input_tokens: Some(0),
            cache_write_input_tokens: None,
        }
    }

    fn tool_result(call_id: &str, is_error: bool) -> ToolCallResult {
        ToolCallResult {
            call_id: call_id.to_string(),
            name: "tool".to_string(),
            output: "out".to_string(),
            is_error,
            truncated: false,
        }
    }

    #[test]
    fn root_reply_ordinal_exhaustion_does_not_wrap() {
        let session_id = SessionId::new("session");
        let active = Arc::new(ActiveTurnIntervals::default());
        let root = ExecutionMetrics::root(
            AgentId::new("root"),
            TurnId::new("root-turn"),
            session_id.clone(),
            Arc::clone(&active),
        );
        let child = ExecutionMetrics::child(
            AgentId::new("child"),
            TurnId::new("child-turn"),
            Some(&root),
            session_id.clone(),
            active,
        );

        root.root_reply_ordinals
            .as_ref()
            .expect("root reply sequence")
            .store(u64::MAX - 1, Ordering::Relaxed);
        let last = child
            .final_reply_anchor(&session_id, 0)
            .expect("maximum nonwrapping ordinal");
        assert_eq!(last.root_reply_ordinal, Some(u64::MAX));
        assert_eq!(last.interval_index, Some(0));
        assert!(matches!(
            child.final_reply_anchor(&session_id, 0),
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

    #[test]
    fn intervals_accumulate_exclusively_while_record_keeps_original_totals() {
        let session_id = SessionId::new("session");
        let active = Arc::new(ActiveTurnIntervals::default());
        let metrics = ExecutionMetrics::root(
            AgentId::new("root"),
            TurnId::new("turn"),
            session_id.clone(),
            Arc::clone(&active),
        );
        metrics.observe_provider_with_request_output(
            TokenMeasurements {
                input_tokens: Some(10),
                output_tokens: Some(4),
                cache_read_input_tokens: Some(3),
                cache_write_input_tokens: Some(1),
            },
            NonZeroU64::new(2_000_000_000),
        );
        metrics.observe_tools(&[tool_result("c1", false), tool_result("c2", true)]);

        let first = metrics
            .freeze_interval(Some("execution-1".to_string()))
            .expect("accepted response interval");
        assert_eq!(first.record_id, metrics.execution_record_id());
        assert_eq!(first.index, 0);
        assert_eq!(first.tool_execution_id.as_deref(), Some("execution-1"));
        assert_eq!(first.totals.completed_responses, 1);
        assert_eq!(first.totals.tool_successes, 1);
        assert_eq!(first.totals.tool_failures, 1);
        assert_eq!(first.totals.input_tokens.known_sum, 10);
        assert_eq!(first.totals.output_tokens.known_sum, 4);
        assert_eq!(first.totals.uncached_input_tokens.known_sum, 7);
        assert!(first.totals.request_output.is_some());
        let first_cache = first
            .totals
            .cache_usage
            .as_ref()
            .expect("paired cache usage for the first interval");
        assert_eq!(first_cache.input_tokens, 10);
        assert_eq!(first_cache.cache_read_input_tokens, 3);
        assert_eq!(first_cache.reported_responses, 1);
        assert!(!first_cache.overflowed);

        metrics.observe_provider_with_request_output(provider_measurements(5, 2), None);
        metrics.observe_tools(&[tool_result("c3", false)]);
        let second = metrics
            .freeze_interval(Some("execution-2".to_string()))
            .expect("second accepted response interval");
        assert_eq!(second.record_id, metrics.execution_record_id());
        assert_eq!(second.index, 1);
        assert_eq!(second.tool_execution_id.as_deref(), Some("execution-2"));
        assert_eq!(second.totals.completed_responses, 1);
        assert_eq!(second.totals.tool_successes, 1);
        assert_eq!(second.totals.tool_failures, 0);
        assert_eq!(second.totals.input_tokens.known_sum, 5);
        assert_eq!(second.totals.output_tokens.known_sum, 2);
        assert_eq!(second.totals.uncached_input_tokens.known_sum, 5);
        assert!(second.totals.request_output.is_none());
        let second_cache = second
            .totals
            .cache_usage
            .as_ref()
            .expect("paired cache usage for the second interval");
        assert_eq!(second_cache.input_tokens, 5);
        assert_eq!(second_cache.cache_read_input_tokens, 0);
        assert_eq!(second_cache.reported_responses, 1);
        assert!(!second_cache.overflowed);

        let record = metrics
            .record(TurnCompletionStatus::Completed)
            .expect("recordable root");
        assert_eq!(record.totals.completed_responses, 2);
        assert_eq!(record.totals.tool_successes, 2);
        assert_eq!(record.totals.tool_failures, 1);
        assert_eq!(record.totals.input_tokens.known_sum, 15);
        assert_eq!(record.totals.output_tokens.known_sum, 6);
        assert_eq!(record.totals.uncached_input_tokens.known_sum, 12);
        let record_cache = record
            .totals
            .cache_usage
            .as_ref()
            .expect("paired cache usage survives across intervals");
        assert_eq!(record_cache.input_tokens, 15);
        assert_eq!(record_cache.cache_read_input_tokens, 3);
        assert_eq!(record_cache.reported_responses, 2);
        assert!(!record_cache.overflowed);
        let request_output = record
            .totals
            .request_output
            .expect("paired request output totals");
        assert_eq!(request_output.output_tokens, 4);
        assert_eq!(request_output.duration_ns, 2_000_000_000);
        assert_eq!(request_output.reported_responses, 1);
        assert!(record.response_ledger);
        assert_eq!(record.intervals, vec![first, second]);
        record.validate_intervals().expect("ordered interval identity");
    }

    #[test]
    fn final_reply_interval_freezes_exactly_once() {
        let session_id = SessionId::new("session");
        let active = Arc::new(ActiveTurnIntervals::default());
        let metrics = ExecutionMetrics::root(
            AgentId::new("root"),
            TurnId::new("turn"),
            session_id,
            Arc::clone(&active),
        );
        metrics.observe_provider_with_request_output(provider_measurements(7, 3), None);
        let first = metrics
            .freeze_interval(Some("execution-last".to_string()))
            .expect("first interval");

        // Real tool outcomes without a pending accepted response belong to execution totals only.
        metrics.observe_tools(&[tool_result("synthetic", false)]);
        metrics.observe_provider_with_request_output(provider_measurements(4, 2), None);
        let final_interval = metrics
            .freeze_reply_interval(first.index + 1)
            .expect("final stamped interval");
        assert_eq!(final_interval.index, first.index + 1);
        assert!(final_interval.tool_execution_id.is_none());
        assert_eq!(final_interval.totals.completed_responses, 1);
        assert_eq!(final_interval.totals.input_tokens.known_sum, 4);
        assert_eq!(final_interval.totals.output_tokens.known_sum, 2);
        assert_eq!(final_interval.totals.tool_successes, 0);
        assert_eq!(
            metrics
                .freeze_reply_interval(final_interval.index)
                .expect("existing stamped interval"),
            final_interval
        );

        assert!(metrics.freeze_reply_interval(final_interval.index + 1).is_err());
        assert_eq!(metrics.freeze_interval(None), None);
        let record = metrics
            .record(TurnCompletionStatus::Completed)
            .expect("recordable root");
        assert_eq!(record.totals.tool_successes, 1);
        assert_eq!(record.intervals.len(), 2);
        assert_eq!(record.intervals[0], first);
        assert_eq!(record.intervals[1], final_interval);
        assert_eq!(record.intervals[1].index, 1);
    }

    #[test]
    fn discarded_pending_response_remains_only_in_execution_totals() {
        let session_id = SessionId::new("session");
        let active = Arc::new(ActiveTurnIntervals::default());
        let metrics = ExecutionMetrics::root(
            AgentId::new("root"),
            TurnId::new("turn"),
            session_id,
            active,
        );
        metrics.observe_provider_with_request_output(provider_measurements(6, 2), None);
        metrics.discard_pending_interval();
        assert_eq!(metrics.freeze_interval(None), None);

        let record = metrics
            .record(TurnCompletionStatus::Failed)
            .expect("recordable root");
        assert!(record.response_ledger);
        assert!(record.intervals.is_empty());
        assert_eq!(record.totals.completed_responses, 1);
        assert_eq!(record.totals.input_tokens.known_sum, 6);
        assert_eq!(record.totals.output_tokens.known_sum, 2);
        record.validate_intervals().expect("valid empty response ledger");
    }

    #[test]
    fn active_snapshots_select_latest_or_exact_and_retire_without_cross_session_leak() {
        let session_a = SessionId::new("session-a");
        let session_b = SessionId::new("session-b");
        let active = Arc::new(ActiveTurnIntervals::default());
        let metrics_a = ExecutionMetrics::root(
            AgentId::new("agent-a"),
            TurnId::new("turn-a"),
            session_a.clone(),
            Arc::clone(&active),
        );
        metrics_a.observe_provider_with_request_output(provider_measurements(9, 4), None);
        let first = metrics_a
            .freeze_interval(Some("execution-a".to_string()))
            .expect("first active interval");
        metrics_a.observe_provider_with_request_output(provider_measurements(3, 1), None);
        metrics_a.observe_tools(&[tool_result("c1", false)]);
        let second = metrics_a.freeze_interval(None).expect("second active interval");

        let selected_latest = match active.lookup(
            &session_a,
            metrics_a.execution_record_id(),
            None,
        ) {
            ActiveIntervalLookup::Selected(view) => view,
            _ => panic!("active latest snapshot must be selected"),
        };
        assert_eq!(selected_latest.record.record_id, metrics_a.execution_record_id());
        assert_eq!(selected_latest.record.agent_id, AgentId::new("agent-a"));
        assert_eq!(selected_latest.record.turn_id, TurnId::new("turn-a"));
        assert_eq!(selected_latest.record.status, TurnCompletionStatus::Completed);
        assert!(selected_latest.record.response_ledger);
        assert_eq!(selected_latest.record.totals, second.totals);
        assert_eq!(selected_latest.record.completed_at_ms, second.completed_at_ms);
        assert_eq!(selected_latest.record.duration_ms, second.duration_ms);
        assert!(selected_latest.record.intervals.is_empty());

        let selected_old = match active.lookup(
            &session_a,
            metrics_a.execution_record_id(),
            Some(0),
        ) {
            ActiveIntervalLookup::Selected(view) => view,
            _ => panic!("active indexed snapshot must be selected"),
        };
        assert_eq!(selected_old.record.totals, first.totals);
        assert!(selected_old.record.response_ledger);

        assert!(matches!(
            active.lookup(&session_a, metrics_a.execution_record_id(), Some(2)),
            ActiveIntervalLookup::MissingInterval
        ));
        assert!(matches!(
            active.lookup(&session_b, metrics_a.execution_record_id(), None),
            ActiveIntervalLookup::Absent
        ));

        let scoped = active.scoped_record_views(
            &session_a,
            &[
                metrics_a.execution_record_id().to_string(),
                metrics_a.execution_record_id().to_string(),
                "missing-record".to_string(),
            ],
        );
        assert_eq!(scoped.len(), 1);
        assert_eq!(scoped[0].record.record_id, metrics_a.execution_record_id());
        assert!(scoped[0].record.response_ledger);
        assert_eq!(
            scoped[0].record.intervals,
            vec![first.clone(), second.clone()]
        );
        assert_eq!(scoped[0].record.totals.completed_responses, 2);
        assert_eq!(scoped[0].record.totals.input_tokens.known_sum, 12);
        assert_eq!(scoped[0].record.totals.output_tokens.known_sum, 5);
        assert!(active
            .scoped_record_views(
                &session_b,
                &[metrics_a.execution_record_id().to_string()],
            )
            .is_empty());
        assert!(active
            .scoped_record_views(&session_a, &["missing-record".to_string()])
            .is_empty());

        // Identical record IDs in distinct sessions stay isolated.
        let shared_a = TurnInterval {
            record_id: "shared-record".to_string(),
            ..first.clone()
        };
        let shared_b = TurnInterval {
            record_id: "shared-record".to_string(),
            totals: TurnMetricsTotals {
                tool_successes: 5,
                ..TurnMetricsTotals::default()
            },
            ..second.clone()
        };
        active.publish(
            &session_a,
            "shared-record",
            &AgentId::new("agent-a"),
            &TurnId::new("turn-a"),
            None,
            &[shared_a.clone()],
        );
        active.publish(
            &session_b,
            "shared-record",
            &AgentId::new("agent-b"),
            &TurnId::new("turn-b"),
            Some("parent-b"),
            &[shared_b],
        );
        let view_a = match active.lookup(&session_a, "shared-record", None) {
            ActiveIntervalLookup::Selected(view) => view,
            _ => panic!("session-a snapshot"),
        };
        assert_eq!(view_a.record.agent_id, AgentId::new("agent-a"));
        assert_eq!(view_a.record.totals, shared_a.totals);
        assert_eq!(view_a.record.parent_record_id, None);
        let view_b = match active.lookup(&session_b, "shared-record", None) {
            ActiveIntervalLookup::Selected(view) => view,
            _ => panic!("session-b snapshot"),
        };
        assert_eq!(view_b.record.agent_id, AgentId::new("agent-b"));
        assert_eq!(view_b.record.parent_record_id.as_deref(), Some("parent-b"));
        assert_eq!(view_b.record.totals.tool_successes, 5);

        metrics_a.retire_active();
        assert!(matches!(
            active.lookup(&session_a, metrics_a.execution_record_id(), None),
            ActiveIntervalLookup::Absent
        ));
        assert!(matches!(
            active.lookup(&session_b, "shared-record", None),
            ActiveIntervalLookup::Selected(_)
        ));
        active.retire_session(&session_a);
        assert!(matches!(
            active.lookup(&session_a, "shared-record", None),
            ActiveIntervalLookup::Absent
        ));
        assert!(matches!(
            active.lookup(&session_b, "shared-record", None),
            ActiveIntervalLookup::Selected(_)
        ));
    }

    #[test]
    fn interval_windows_use_contiguous_monotonic_offsets_without_rounding_gaps() {
        let session_id = SessionId::new("session");
        let active = Arc::new(ActiveTurnIntervals::default());
        let started_at = Instant::now()
            .checked_sub(Duration::from_millis(40))
            .expect("representable instant");
        let metrics = ExecutionMetrics {
            record_id: "record".to_string(),
            parent_record_id: None,
            root_record_id: Some("record".to_string()),
            parent_agent_id: None,
            root_reply_ordinals: Some(Arc::new(AtomicU64::new(0))),
            agent_id: AgentId::new("agent"),
            turn_id: TurnId::new("turn"),
            session_id,
            active_intervals: active,
            started_at,
            started_at_ms: 1_000_000,
            state: Arc::new(Mutex::new(ExecutionMetricsState {
                totals: TurnMetricsTotals::default(),
                pending: None,
                intervals: Vec::new(),
                last_elapsed_ms: 0,
            })),
            recordable: true,
        };
        metrics.observe_provider_with_request_output(TokenMeasurements::default(), None);
        let first = metrics
            .freeze_interval(Some("tool-1".to_string()))
            .expect("first timed interval");
        assert!(first.duration_ms >= 40);
        assert_eq!(first.completed_at_ms, 1_000_000 + first.duration_ms);

        metrics.observe_provider_with_request_output(TokenMeasurements::default(), None);
        let second = metrics
            .freeze_interval(Some("tool-2".to_string()))
            .expect("second timed interval");
        assert!(second.completed_at_ms >= first.completed_at_ms);
        assert_eq!(
            second.completed_at_ms.saturating_sub(second.duration_ms),
            first.completed_at_ms
        );
        assert_eq!(
            second.completed_at_ms,
            first.completed_at_ms + second.duration_ms
        );
    }

    #[test]
    fn matching_tool_interval_requires_exact_identity_scope_and_absence() {
        let session_a = SessionId::new("match-session-a");
        let session_b = SessionId::new("match-session-b");
        let active = Arc::new(ActiveTurnIntervals::default());
        let root_agent = AgentId::new("match-root");
        let root_turn = TurnId::new("match-root-turn");
        let root = ExecutionMetrics::root(
            root_agent.clone(),
            root_turn.clone(),
            session_a.clone(),
            Arc::clone(&active),
        );
        root.observe_provider_with_request_output(provider_measurements(1, 1), None);
        let root_tool = root
            .freeze_interval(Some("root-tool-1".to_string()))
            .expect("root tool interval");
        let child_agent = AgentId::new("match-child");
        let child_turn = TurnId::new("match-child-turn");
        let child = ExecutionMetrics::child(
            child_agent.clone(),
            child_turn.clone(),
            Some(&root),
            session_a.clone(),
            Arc::clone(&active),
        );
        child.observe_provider_with_request_output(provider_measurements(1, 1), None);
        let child_tool = child
            .freeze_interval(Some("child-tool-1".to_string()))
            .expect("child tool interval");
        child.observe_provider_with_request_output(provider_measurements(1, 1), None);
        child.freeze_interval(None);

        assert_eq!(
            active.matching_tool_interval(
                &session_a,
                &root_agent,
                &root_turn,
                true,
                "root-tool-1"
            ),
            Some(root_tool.clone())
        );
        assert_eq!(
            active.matching_tool_interval(
                &session_a,
                &child_agent,
                &child_turn,
                false,
                "child-tool-1"
            ),
            Some(child_tool.clone())
        );

        // Exact session, agent, turn, lineage shape, and execution identity are all required.
        assert!(active
            .matching_tool_interval(
                &session_b,
                &root_agent,
                &root_turn,
                true,
                "root-tool-1"
            )
            .is_none());
        assert!(active
            .matching_tool_interval(
                &session_a,
                &AgentId::new("other-agent"),
                &root_turn,
                true,
                "root-tool-1"
            )
            .is_none());
        assert!(active
            .matching_tool_interval(
                &session_a,
                &root_agent,
                &TurnId::new("other-turn"),
                true,
                "root-tool-1"
            )
            .is_none());
        assert!(active
            .matching_tool_interval(
                &session_a,
                &root_agent,
                &root_turn,
                false,
                "root-tool-1"
            )
            .is_none());
        assert!(active
            .matching_tool_interval(
                &session_a,
                &root_agent,
                &root_turn,
                true,
                "root-tool-2"
            )
            .is_none());
        assert!(active
            .matching_tool_interval(&session_a, &root_agent, &root_turn, true, "")
            .is_none());

        // Ambiguous or malformed snapshots never select an arbitrary interval.
        let duplicate = TurnInterval {
            record_id: "dup-a".to_string(),
            tool_execution_id: Some("ambiguous-tool".to_string()),
            ..root_tool.clone()
        };
        let duplicate_other = TurnInterval {
            record_id: "dup-b".to_string(),
            tool_execution_id: Some("ambiguous-tool".to_string()),
            ..root_tool.clone()
        };
        active.publish(
            &session_a,
            "dup-a",
            &root_agent,
            &root_turn,
            None,
            &[duplicate.clone()],
        );
        active.publish(
            &session_a,
            "dup-b",
            &root_agent,
            &root_turn,
            None,
            &[duplicate_other],
        );
        assert!(active
            .matching_tool_interval(
                &session_a,
                &root_agent,
                &root_turn,
                true,
                "ambiguous-tool"
            )
            .is_none());

        let malformed = TurnInterval {
            record_id: "wrong-record".to_string(),
            index: 1,
            tool_execution_id: Some("malformed-tool".to_string()),
            ..root_tool
        };
        active.publish(
            &session_a,
            "malformed-record",
            &root_agent,
            &root_turn,
            None,
            &[malformed],
        );
        assert!(active
            .matching_tool_interval(
                &session_a,
                &root_agent,
                &root_turn,
                true,
                "malformed-tool"
            )
            .is_none());
        assert!(active
            .matching_tool_interval(
                &session_a,
                &root_agent,
                &root_turn,
                true,
                "root-tool-1"
            )
            .is_none());

        root.retire_active();
        assert!(active
            .matching_tool_interval(
                &session_a,
                &root_agent,
                &root_turn,
                true,
                "root-tool-1"
            )
            .is_none());
        child.retire_active();
    }

    #[test]
    fn non_recordable_child_does_not_publish_or_record() {
        let session_id = SessionId::new("session");
        let active = Arc::new(ActiveTurnIntervals::default());
        let child = ExecutionMetrics::child(
            AgentId::new("child"),
            TurnId::new("turn"),
            None,
            session_id.clone(),
            Arc::clone(&active),
        );
        child.observe_provider_with_request_output(provider_measurements(1, 1), None);
        let interval = child
            .freeze_interval(Some("execution".to_string()))
            .expect("non-recordable interval");
        assert_eq!(interval.record_id, child.execution_record_id());
        assert!(child.record(TurnCompletionStatus::Cancelled).is_none());
        assert!(matches!(
            active.lookup(&session_id, child.execution_record_id(), None),
            ActiveIntervalLookup::Absent
        ));
    }

    #[test]
    fn restored_child_continuations_share_root_ordinal_allocator() {
        let session_id = SessionId::new("restored-session");
        let active = Arc::new(ActiveTurnIntervals::default());
        let first = ExecutionMetrics::restored_child(
            AgentId::new("child"),
            TurnId::new("turn-1"),
            session_id.clone(),
            "root-exec".to_string(),
            "parent-exec".to_string(),
            AgentId::new("root"),
            1,
            Arc::clone(&active),
        );
        let second = ExecutionMetrics::restored_child(
            AgentId::new("child"),
            TurnId::new("turn-2"),
            session_id.clone(),
            "root-exec".to_string(),
            "parent-exec".to_string(),
            AgentId::new("root"),
            1,
            Arc::clone(&active),
        );
        let first_anchor = first
            .final_reply_anchor(&session_id, 0)
            .expect("first restored child anchor");
        let second_anchor = second
            .final_reply_anchor(&session_id, 0)
            .expect("second restored child anchor");
        assert_eq!(first_anchor.root_record_id, "root-exec");
        assert_eq!(first_anchor.parent_record_id.as_deref(), Some("parent-exec"));
        assert_eq!(first_anchor.parent_agent_id, Some(AgentId::new("root")));
        assert_ne!(first_anchor.record_id, second_anchor.record_id);
        let mut ordinals = vec![
            first_anchor.root_reply_ordinal.expect("first ordinal"),
            second_anchor.root_reply_ordinal.expect("second ordinal"),
        ];
        ordinals.sort_unstable();
        assert_eq!(ordinals, vec![2, 3]);

        let raised = ExecutionMetrics::restored_child(
            AgentId::new("child"),
            TurnId::new("turn-3"),
            session_id.clone(),
            "root-exec".to_string(),
            "parent-exec".to_string(),
            AgentId::new("root"),
            5,
            Arc::clone(&active),
        );
        let raised_anchor = raised
            .final_reply_anchor(&session_id, 1)
            .expect("raised seed anchor");
        assert_eq!(raised_anchor.interval_index, Some(1));
        assert_eq!(raised_anchor.root_reply_ordinal, Some(6));

        // A live root execution and its restored child continuations share one allocator, so a
        // concurrent reply cannot reuse the ordinal already assigned to a live child.
        let live_session = SessionId::new("live-restored-session");
        let root = ExecutionMetrics::root(
            AgentId::new("root"),
            TurnId::new("root-turn"),
            live_session.clone(),
            Arc::clone(&active),
        );
        let live_child = ExecutionMetrics::child(
            AgentId::new("child"),
            TurnId::new("live-turn"),
            Some(&root),
            live_session.clone(),
            Arc::clone(&active),
        );
        let live_anchor = live_child
            .final_reply_anchor(&live_session, 0)
            .expect("live child anchor");
        assert_eq!(live_anchor.root_reply_ordinal, Some(1));
        let root_record_id = root.execution_record_id().to_string();
        let restored = ExecutionMetrics::restored_child(
            AgentId::new("child"),
            TurnId::new("restored-turn"),
            live_session.clone(),
            root_record_id.clone(),
            root_record_id,
            AgentId::new("root"),
            live_anchor.root_reply_ordinal.expect("live ordinal"),
            Arc::clone(&active),
        );
        let restored_anchor = restored
            .final_reply_anchor(&live_session, 2)
            .expect("restored child anchor after live allocation");
        assert_eq!(restored_anchor.root_reply_ordinal, Some(2));
    }
}
