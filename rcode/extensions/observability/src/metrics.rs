//! Lock-free global counters plus a per-session metrics table implementing `MetricsReader`.
//!
//! Spec: OBS-API-03, OBS-ACC-01, PROTO-API-07, CTR-API-02

use rcode_protocol::{
    AgentId, AgentMetrics, MetricsReader, SessionId, TokenUsage, TurnCompletionStatus, TurnId,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

/// Tracking flags sampled from one effective `ConfigSnapshot` at observer processing entry.
///
/// Spec: OBS-API-04, OBS-ACC-07
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TrackingConfig {
    pub(crate) token_usage: bool,
    pub(crate) tool_latency: bool,
    pub(crate) subagent_tree: bool,
}

impl Default for TrackingConfig {
    fn default() -> Self {
        Self { token_usage: true, tool_latency: true, subagent_tree: true }
    }
}


const BUCKET_LIMITS_MS: [u64; 7] = [10, 50, 100, 500, 1_000, 5_000, 30_000];
const BUCKET_COUNT: usize = BUCKET_LIMITS_MS.len() + 1;

/// Schema version of the retained local observability stats payload (`OBS-API-05`).
///
/// The version pins the histogram bucket layout and the `TurnUsage` reconciliation meaning;
/// changing either requires a new schema.
pub(crate) const STATS_SCHEMA_VERSION: u32 = 1;

fn read<T>(table: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    table.read().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn write<T>(table: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    table.write().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn bucket_index(duration_ms: u64) -> usize {
    BUCKET_LIMITS_MS
        .iter()
        .position(|limit| duration_ms <= *limit)
        .unwrap_or(BUCKET_LIMITS_MS.len())
}

/// Tool latency histogram plus summary totals.
///
/// Spec: OBS-API-03
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct LatencySummary {
    pub(crate) count: u64,
    pub(crate) total_ms: u64,
    pub(crate) max_ms: u64,
    pub(crate) buckets: [u64; BUCKET_COUNT],
}

impl Default for LatencySummary {
    fn default() -> Self {
        Self { count: 0, total_ms: 0, max_ms: 0, buckets: [0; BUCKET_COUNT] }
    }
}

impl LatencySummary {
    fn record(&mut self, duration_ms: u64) {
        self.count += 1;
        self.total_ms = self.total_ms.saturating_add(duration_ms);
        self.max_ms = self.max_ms.max(duration_ms);
        self.buckets[bucket_index(duration_ms)] += 1;
    }

    pub(crate) fn average_ms(&self) -> u64 {
        if self.count == 0 {
            0
        } else {
            self.total_ms / self.count
        }
    }
}

struct GlobalLatency {
    count: AtomicU64,
    total_ms: AtomicU64,
    max_ms: AtomicU64,
    buckets: [AtomicU64; BUCKET_COUNT],
}

impl Default for GlobalLatency {
    fn default() -> Self {
        Self {
            count: AtomicU64::new(0),
            total_ms: AtomicU64::new(0),
            max_ms: AtomicU64::new(0),
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
        }
    }
}

impl GlobalLatency {
    fn record(&self, duration_ms: u64) {
        self.count.fetch_add(1, Ordering::Relaxed);
        self.total_ms.fetch_add(duration_ms, Ordering::Relaxed);
        self.max_ms.fetch_max(duration_ms, Ordering::Relaxed);
        self.buckets[bucket_index(duration_ms)].fetch_add(1, Ordering::Relaxed);
    }

    fn snapshot(&self) -> LatencySummary {
        LatencySummary {
            count: self.count.load(Ordering::Relaxed),
            total_ms: self.total_ms.load(Ordering::Relaxed),
            max_ms: self.max_ms.load(Ordering::Relaxed),
            buckets: std::array::from_fn(|index| self.buckets[index].load(Ordering::Relaxed)),
        }
    }

    fn restore(&self, summary: &LatencySummary) {
        self.count.store(summary.count, Ordering::Relaxed);
        self.total_ms.store(summary.total_ms, Ordering::Relaxed);
        self.max_ms.store(summary.max_ms, Ordering::Relaxed);
        for (slot, value) in self.buckets.iter().zip(summary.buckets.iter()) {
            slot.store(*value, Ordering::Relaxed);
        }
    }
}

#[derive(Default)]
struct GlobalMetrics {
    total_turns: AtomicU64,
    total_input_tokens: AtomicU64,
    total_output_tokens: AtomicU64,
    total_tool_calls: AtomicU64,
    failed_tool_calls: AtomicU64,
    total_subagents_spawned: AtomicU64,
    config_reloads_succeeded: AtomicU64,
    config_reloads_failed: AtomicU64,
    tool_latency: GlobalLatency,
}

impl GlobalMetrics {
    fn snapshot(&self) -> AgentMetrics {
        AgentMetrics {
            total_turns: self.total_turns.load(Ordering::Relaxed),
            total_input_tokens: self.total_input_tokens.load(Ordering::Relaxed),
            total_output_tokens: self.total_output_tokens.load(Ordering::Relaxed),
            total_tool_calls: self.total_tool_calls.load(Ordering::Relaxed),
            failed_tool_calls: self.failed_tool_calls.load(Ordering::Relaxed),
            total_subagents_spawned: self.total_subagents_spawned.load(Ordering::Relaxed),
            config_reloads_succeeded: self.config_reloads_succeeded.load(Ordering::Relaxed),
            config_reloads_failed: self.config_reloads_failed.load(Ordering::Relaxed),
        }
    }

    fn restore(&self, metrics: &AgentMetrics, latency: &LatencySummary) {
        self.total_turns.store(metrics.total_turns, Ordering::Relaxed);
        self.total_input_tokens.store(metrics.total_input_tokens, Ordering::Relaxed);
        self.total_output_tokens.store(metrics.total_output_tokens, Ordering::Relaxed);
        self.total_tool_calls.store(metrics.total_tool_calls, Ordering::Relaxed);
        self.failed_tool_calls.store(metrics.failed_tool_calls, Ordering::Relaxed);
        self.total_subagents_spawned
            .store(metrics.total_subagents_spawned, Ordering::Relaxed);
        self.config_reloads_succeeded
            .store(metrics.config_reloads_succeeded, Ordering::Relaxed);
        self.config_reloads_failed
            .store(metrics.config_reloads_failed, Ordering::Relaxed);
        self.tool_latency.restore(latency);
    }
}

/// Internal per-agent node used to reconstruct the subagent call tree.
///
/// Spec: OBS-API-01, OBS-API-03
#[derive(Debug, Clone)]
pub(crate) struct AgentNode {
    pub(crate) parent: Option<AgentId>,
    pub(crate) depth: u32,
    pub(crate) input_tokens: u64,
    pub(crate) output_tokens: u64,
    pub(crate) status: Option<TurnCompletionStatus>,
}

impl AgentNode {
    fn root() -> Self {
        Self {
            parent: None,
            depth: 0,
            input_tokens: 0,
            output_tokens: 0,
            status: None,
        }
    }
}

/// Order-independent token reconciliation for one `(AgentId, TurnId)` within a session.
///
/// `SessionId` is part of the effective key because instances live inside the per-session
/// [`SessionMetrics`] table (`HashMap<SessionId, SessionMetrics>`); agent/turn IDs are not assumed
/// globally unique, so two sessions may reuse the same IDs without sharing reconciliation state.
///
/// Observer drains are polled per topic, not in publish order, so a turn's aggregated
/// `total_usage` may be observed before or after its `llm.response.completed` events. The
/// authoritative target is `max(turn_total, observed_llm_usage)`; only the not-yet-added delta is
/// applied to session/global totals. Aggregation is therefore commutative and never double
/// counts regardless of dispatch order (`OBS-API-03`, `OBS-ACC-01`).
#[derive(Default, Serialize, Deserialize)]
struct TurnUsage {
    observed: TokenUsage,
    total: Option<TokenUsage>,
    added: TokenUsage,
}

impl TurnUsage {
    fn observe(&mut self, usage: TokenUsage) {
        self.observed.input_tokens =
            self.observed.input_tokens.saturating_add(usage.input_tokens);
        self.observed.output_tokens =
            self.observed.output_tokens.saturating_add(usage.output_tokens);
    }

    fn set_total(&mut self, usage: TokenUsage) {
        let previous = self.total.unwrap_or_default();
        self.total = Some(TokenUsage {
            input_tokens: previous.input_tokens.max(usage.input_tokens),
            output_tokens: previous.output_tokens.max(usage.output_tokens),
            ..TokenUsage::default()
        });
    }

    fn reconcile(&mut self) -> TokenUsage {
        let total = self.total.unwrap_or_default();
        let target = TokenUsage {
            input_tokens: total.input_tokens.max(self.observed.input_tokens),
            output_tokens: total.output_tokens.max(self.observed.output_tokens),
            ..TokenUsage::default()
        };
        let delta = TokenUsage {
            input_tokens: target.input_tokens.saturating_sub(self.added.input_tokens),
            output_tokens: target.output_tokens.saturating_sub(self.added.output_tokens),
            ..TokenUsage::default()
        };
        self.added.input_tokens = self.added.input_tokens.saturating_add(delta.input_tokens);
        self.added.output_tokens = self.added.output_tokens.saturating_add(delta.output_tokens);
        delta
    }
}

#[derive(Default)]
pub(crate) struct SessionMetrics {
    pub(crate) metrics: AgentMetrics,
    pub(crate) tool_latency: LatencySummary,
    pub(crate) agents: HashMap<AgentId, AgentNode>,
    /// Per-session turn reconciliation state. This map belongs to a single session's entry in
    /// the `HashMap<SessionId, SessionMetrics>` table, so its effective key is
    /// `(SessionId, AgentId, TurnId)`; agent/turn IDs need not be globally unique. Cleared when
    /// the session closes.
    turn_tokens: HashMap<(AgentId, TurnId), TurnUsage>,
}

/// Serialized form of [`LatencySummary`] for local stats schema version 1.
///
/// The bucket vector is validated against the schema-pinned layout on restore; a wrong bucket
/// count is rejected rather than reinterpreted (`OBS-API-05`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredLatency {
    pub(crate) count: u64,
    pub(crate) total_ms: u64,
    pub(crate) max_ms: u64,
    pub(crate) buckets: Vec<u64>,
}

impl StoredLatency {
    fn from_summary(summary: LatencySummary) -> Self {
        Self {
            count: summary.count,
            total_ms: summary.total_ms,
            max_ms: summary.max_ms,
            buckets: summary.buckets.to_vec(),
        }
    }

    fn into_summary(self) -> Result<LatencySummary, &'static str> {
        if self.buckets.len() != BUCKET_COUNT {
            return Err("latency bucket layout does not match schema version 1");
        }
        let mut observed = 0u64;
        for bucket in &self.buckets {
            observed = observed
                .checked_add(*bucket)
                .ok_or("latency histogram totals are inconsistent")?;
        }
        if observed != self.count {
            return Err("latency histogram totals are inconsistent");
        }
        if self.count == 0 {
            if self.total_ms != 0 || self.max_ms != 0 {
                return Err("latency histogram summaries are inconsistent");
            }
        } else {
            if self.max_ms > self.total_ms {
                return Err("latency histogram summaries are inconsistent");
            }
            if (self.max_ms == 0) != (self.total_ms == 0) {
                return Err("latency histogram summaries are inconsistent");
            }
            let max_bucket = bucket_index(self.max_ms);
            if self.buckets[max_bucket] == 0 {
                return Err("latency histogram summaries are inconsistent");
            }
            if self.buckets.iter().skip(max_bucket + 1).any(|bucket| *bucket != 0) {
                return Err("latency histogram summaries are inconsistent");
            }
            // Every sample above the max bucket would be impossible; every other sample has at
            // least its bucket's lower bound. The max sample contributes `max_ms` exactly.
            let mut minimum_total = self.max_ms;
            for (index, bucket) in self.buckets.iter().enumerate() {
                let remaining = if index == max_bucket { bucket.saturating_sub(1) } else { *bucket };
                if remaining == 0 {
                    continue;
                }
                let lower_bound =
                    if index == 0 { 0 } else { BUCKET_LIMITS_MS[index - 1].saturating_add(1) };
                minimum_total = minimum_total.saturating_add(remaining.saturating_mul(lower_bound));
            }
            if self.total_ms < minimum_total
                || self.total_ms > self.max_ms.saturating_mul(self.count)
            {
                return Err("latency histogram summaries are inconsistent");
            }
        }
        let buckets: [u64; BUCKET_COUNT] = self
            .buckets
            .try_into()
            .map_err(|_| "latency bucket layout does not match schema version 1")?;
        Ok(LatencySummary { count: self.count, total_ms: self.total_ms, max_ms: self.max_ms, buckets })
    }
}

/// Serialized agent-tree row for local stats schema version 1.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredAgent {
    pub(crate) agent_id: AgentId,
    pub(crate) parent: Option<AgentId>,
    pub(crate) depth: u32,
    pub(crate) input_tokens: u64,
    pub(crate) output_tokens: u64,
    pub(crate) status: Option<TurnCompletionStatus>,
}

/// Serialized token-reconciliation row for local stats schema version 1 (`OBS-API-05`).
///
/// `observed`, `total`, and `added` are preserved verbatim so a turn whose LLM usage and turn
/// completion straddle a graceful shutdown continues to reconcile to `max(total, observed)`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredTurnUsage {
    pub(crate) agent_id: AgentId,
    pub(crate) turn_id: TurnId,
    pub(crate) observed: TokenUsage,
    pub(crate) total: Option<TokenUsage>,
    pub(crate) added: TokenUsage,
}

/// Serialized per-session row for local stats schema version 1.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoredSession {
    pub(crate) session_id: SessionId,
    pub(crate) metrics: AgentMetrics,
    pub(crate) tool_latency: StoredLatency,
    pub(crate) agents: Vec<StoredAgent>,
    pub(crate) turns: Vec<StoredTurnUsage>,
}

/// Complete, deterministic versioned payload for the observability local stats snapshot.
///
/// Rows, agents, and turn entries are sorted by their keys during capture, so an unchanged
/// collector always yields equal payload values. It carries no log/config/sink state
/// (`OBS-API-05`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CollectorState {
    pub(crate) schema_version: u32,
    pub(crate) global: AgentMetrics,
    pub(crate) global_tool_latency: StoredLatency,
    pub(crate) sessions: Vec<StoredSession>,
}

/// Validated, ready-to-install retained state; no payload bytes are retained after validation.
pub(crate) struct RestoredCollector {
    global: AgentMetrics,
    global_tool_latency: LatencySummary,
    sessions: HashMap<SessionId, SessionMetrics>,
}

/// Validates decoded retained rows and rebuilds the live per-session table off to the side.
///
/// Fails closed on duplicate rows and inconsistent histogram/reconciliation values; performs no
/// live mutation, I/O, logging, or error echo of payload contents (`OBS-API-05`).
pub(crate) fn prepare_collector_state(
    state: CollectorState,
) -> Result<RestoredCollector, &'static str> {
    let global_tool_latency = state.global_tool_latency.into_summary()?;
    let mut sessions = HashMap::with_capacity(state.sessions.len());
    for session in state.sessions {
        let session_id = session.session_id;
        if sessions.contains_key(&session_id) {
            return Err("session rows are not uniquely keyed");
        }
        let tool_latency = session.tool_latency.into_summary()?;
        let mut agents = HashMap::with_capacity(session.agents.len());
        for agent in session.agents {
            let node = AgentNode {
                parent: agent.parent,
                depth: agent.depth,
                input_tokens: agent.input_tokens,
                output_tokens: agent.output_tokens,
                status: agent.status,
            };
            if agents.insert(agent.agent_id, node).is_some() {
                return Err("agent rows are not uniquely keyed");
            }
        }
        let mut turn_tokens = HashMap::with_capacity(session.turns.len());
        for turn in session.turns {
            let key = (turn.agent_id, turn.turn_id);
            let target = TokenUsage {
                input_tokens: turn
                    .total
                    .unwrap_or_default()
                    .input_tokens
                    .max(turn.observed.input_tokens),
                output_tokens: turn
                    .total
                    .unwrap_or_default()
                    .output_tokens
                    .max(turn.observed.output_tokens),
                ..TokenUsage::default()
            };
            if turn.added.input_tokens > target.input_tokens
                || turn.added.output_tokens > target.output_tokens
            {
                return Err("turn reconciliation values are inconsistent");
            }
            let usage = TurnUsage { observed: turn.observed, total: turn.total, added: turn.added };
            if turn_tokens.insert(key, usage).is_some() {
                return Err("turn rows are not uniquely keyed");
            }
        }
        let previous = sessions.insert(
            session_id,
            SessionMetrics {
                metrics: session.metrics,
                tool_latency,
                agents,
                turn_tokens,
            },
        );
        if previous.is_some() {
            return Err("session rows are not uniquely keyed");
        }
    }
    Ok(RestoredCollector { global: state.global, global_tool_latency, sessions })
}

/// Read-only metrics service registered in root `Services` as `dyn MetricsReader`.
///
/// Global counters are lock-free atomics; per-session values live behind a single `RwLock`
/// table (`OBS-API-03`). Updates are applied synchronously from the non-blocking observer loop so
/// producers never wait on metrics (`DIR-INV-02`, `CTR-EVT-01`).
///
/// Spec: OBS-API-03, OBS-ACC-01
pub(crate) struct MetricsCollector {
    global: GlobalMetrics,
    sessions: RwLock<HashMap<SessionId, SessionMetrics>>,
}

impl MetricsCollector {
    pub(crate) fn new() -> Self {
        Self {
            global: GlobalMetrics::default(),
            sessions: RwLock::new(HashMap::new()),
        }
    }

    /// Captures the complete collector state for local stats schema version 1.
    ///
    /// Read-only and deterministic: session rows, agent rows, and turn entries are sorted by
    /// their keys, so an unchanged collector always produces an equal payload. Callers must have
    /// completed the observer drain first so no handler can mutate during the read.
    pub(crate) fn capture_state(&self) -> CollectorState {
        let sessions = read(&self.sessions);
        let mut rows: Vec<StoredSession> = sessions
            .iter()
            .map(|(session_id, state)| {
                let mut agents: Vec<StoredAgent> = state
                    .agents
                    .iter()
                    .map(|(agent_id, node)| StoredAgent {
                        agent_id: agent_id.clone(),
                        parent: node.parent.clone(),
                        depth: node.depth,
                        input_tokens: node.input_tokens,
                        output_tokens: node.output_tokens,
                        status: node.status,
                    })
                    .collect();
                agents.sort_by(|left, right| left.agent_id.0.cmp(&right.agent_id.0));
                let mut turns: Vec<StoredTurnUsage> = state
                    .turn_tokens
                    .iter()
                    .map(|((agent_id, turn_id), usage)| StoredTurnUsage {
                        agent_id: agent_id.clone(),
                        turn_id: turn_id.clone(),
                        observed: usage.observed,
                        total: usage.total,
                        added: usage.added,
                    })
                    .collect();
                turns.sort_by(|left, right| {
                    left.agent_id
                        .0
                        .cmp(&right.agent_id.0)
                        .then_with(|| left.turn_id.0.cmp(&right.turn_id.0))
                });
                StoredSession {
                    session_id: session_id.clone(),
                    metrics: state.metrics.clone(),
                    tool_latency: StoredLatency::from_summary(state.tool_latency),
                    agents,
                    turns,
                }
            })
            .collect();
        rows.sort_by(|left, right| left.session_id.0.cmp(&right.session_id.0));
        CollectorState {
            schema_version: STATS_SCHEMA_VERSION,
            global: self.global.snapshot(),
            global_tool_latency: StoredLatency::from_summary(
                self.global.tool_latency.snapshot(),
            ),
            sessions: rows,
        }
    }

    /// Installs validated retained state wholesale, without replaying any event.
    ///
    /// Runs before any observer loop, so the global atomics and the replaced per-session table
    /// become visible together before admission opens (`OBS-API-05`).
    pub(crate) fn apply_restored(&self, restored: RestoredCollector) {
        let RestoredCollector { global, global_tool_latency, sessions } = restored;
        let mut current = write(&self.sessions);
        self.global.restore(&global, &global_tool_latency);
        *current = sessions;
    }

    pub(crate) fn record_session_created(&self, session_id: &SessionId) {
        write(&self.sessions).entry(session_id.clone()).or_default();
    }

    pub(crate) fn record_session_closed(&self, session_id: &SessionId) {
        let summary = {
            let mut sessions = write(&self.sessions);
            sessions.get_mut(session_id).map(|state| {
                let summary = (
                    state.metrics.clone(),
                    state.tool_latency,
                    state.agents.len(),
                );
                state.agents.clear();
                state.turn_tokens.clear();
                summary
            })
        };
        if let Some((metrics, latency, agents)) = summary {
            let session = session_id.0.as_str();
            tracing::info!(
                session_id = %session,
                turns = metrics.total_turns,
                input_tokens = metrics.total_input_tokens,
                output_tokens = metrics.total_output_tokens,
                tool_calls = metrics.total_tool_calls,
                failed_tool_calls = metrics.failed_tool_calls,
                subagents = metrics.total_subagents_spawned,
                agents,
                tool_latency_count = latency.count,
                tool_latency_avg_ms = latency.average_ms(),
                tool_latency_max_ms = latency.max_ms,
                "session summary"
            );
        }
    }

    pub(crate) fn record_turn_started(
        &self,
        tracking: TrackingConfig,
        session_id: &SessionId,
        agent_id: &AgentId,
    ) {
        if !tracking.subagent_tree {
            return;
        }
        let mut sessions = write(&self.sessions);
        let state = sessions.entry(session_id.clone()).or_default();
        state
            .agents
            .entry(agent_id.clone())
            .or_insert_with(AgentNode::root);
    }

    pub(crate) fn record_turn_completed(
        &self,
        tracking: TrackingConfig,
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        status: TurnCompletionStatus,
        total_usage: TokenUsage,
    ) {
        self.global.total_turns.fetch_add(1, Ordering::Relaxed);
        let track_tokens = tracking.token_usage;
        let track_tree = tracking.subagent_tree;
        let mut sessions = write(&self.sessions);
        let state = sessions.entry(session_id.clone()).or_default();
        state.metrics.total_turns += 1;

        if track_tokens {
            // The turn total and per-call LLM usage may be dispatched in either order; reconcile
            // against the same per-turn state and apply only the delta (`OBS-API-03`).
            let delta = {
                let turn = state
                    .turn_tokens
                    .entry((agent_id.clone(), turn_id.clone()))
                    .or_default();
                turn.set_total(total_usage);
                turn.reconcile()
            };
            if delta.input_tokens != 0 || delta.output_tokens != 0 {
                self.global
                    .total_input_tokens
                    .fetch_add(delta.input_tokens, Ordering::Relaxed);
                self.global
                    .total_output_tokens
                    .fetch_add(delta.output_tokens, Ordering::Relaxed);
                state.metrics.total_input_tokens += delta.input_tokens;
                state.metrics.total_output_tokens += delta.output_tokens;
            }
        } else {
            state.turn_tokens.remove(&(agent_id.clone(), turn_id.clone()));
        }

        if track_tree {
            if let Some(node) = state.agents.get_mut(agent_id) {
                node.status = Some(status);
            }
        }
    }

    pub(crate) fn record_llm_usage(
        &self,
        tracking: TrackingConfig,
        session_id: &SessionId,
        agent_id: &AgentId,
        turn_id: &TurnId,
        usage: TokenUsage,
    ) {
        if !tracking.token_usage {
            return;
        }
        let track_tree = tracking.subagent_tree;
        let mut sessions = write(&self.sessions);
        let state = sessions.entry(session_id.clone()).or_default();
        let delta = {
            let turn = state
                .turn_tokens
                .entry((agent_id.clone(), turn_id.clone()))
                .or_default();
            turn.observe(usage);
            turn.reconcile()
        };
        if delta.input_tokens != 0 || delta.output_tokens != 0 {
            self.global
                .total_input_tokens
                .fetch_add(delta.input_tokens, Ordering::Relaxed);
            self.global
                .total_output_tokens
                .fetch_add(delta.output_tokens, Ordering::Relaxed);
            state.metrics.total_input_tokens += delta.input_tokens;
            state.metrics.total_output_tokens += delta.output_tokens;
        }
        if track_tree {
            let node = state
                .agents
                .entry(agent_id.clone())
                .or_insert_with(AgentNode::root);
            node.input_tokens = node.input_tokens.saturating_add(usage.input_tokens);
            node.output_tokens = node.output_tokens.saturating_add(usage.output_tokens);
        }
    }

    pub(crate) fn record_tool_completed(
        &self,
        tracking: TrackingConfig,
        session_id: &SessionId,
        is_error: bool,
        duration_ms: u64,
    ) {
        let track_latency = tracking.tool_latency;
        self.global.total_tool_calls.fetch_add(1, Ordering::Relaxed);
        if is_error {
            self.global.failed_tool_calls.fetch_add(1, Ordering::Relaxed);
        }
        if track_latency {
            self.global.tool_latency.record(duration_ms);
        }

        let mut sessions = write(&self.sessions);
        let state = sessions.entry(session_id.clone()).or_default();
        state.metrics.total_tool_calls += 1;
        if is_error {
            state.metrics.failed_tool_calls += 1;
        }
        if track_latency {
            state.tool_latency.record(duration_ms);
        }
    }

    pub(crate) fn record_subagent_spawned(
        &self,
        tracking: TrackingConfig,
        session_id: &SessionId,
        parent_agent_id: &AgentId,
        child_agent_id: &AgentId,
        depth: u32,
    ) {
        self.global
            .total_subagents_spawned
            .fetch_add(1, Ordering::Relaxed);
        let mut sessions = write(&self.sessions);
        let state = sessions.entry(session_id.clone()).or_default();
        state.metrics.total_subagents_spawned += 1;
        if tracking.subagent_tree {
            state.agents.insert(
                child_agent_id.clone(),
                AgentNode {
                    parent: Some(parent_agent_id.clone()),
                    depth,
                    input_tokens: 0,
                    output_tokens: 0,
                    status: None,
                },
            );
        }
    }

    pub(crate) fn record_subagent_completed(
        &self,
        tracking: TrackingConfig,
        session_id: &SessionId,
        child_agent_id: &AgentId,
        status: TurnCompletionStatus,
        total_usage: TokenUsage,
    ) {
        if !tracking.subagent_tree {
            return;
        }
        let mut sessions = write(&self.sessions);
        let Some(state) = sessions.get_mut(session_id) else {
            return;
        };
        let Some(node) = state.agents.get_mut(child_agent_id) else {
            return;
        };
        node.status = Some(status);
        if tracking.token_usage {
            node.input_tokens = total_usage.input_tokens;
            node.output_tokens = total_usage.output_tokens;
        }
        let parent_agent_id = node.parent.as_ref().map(|parent| parent.0.as_str());
        tracing::debug!(
            parent_agent_id = ?parent_agent_id,
            depth = node.depth,
            input_tokens = node.input_tokens,
            output_tokens = node.output_tokens,
            status = ?status,
            "subagent call tree updated"
        );
    }

    pub(crate) fn record_config_reload_succeeded(&self) {
        self.global
            .config_reloads_succeeded
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn record_config_reload_failed(&self) {
        self.global
            .config_reloads_failed
            .fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn session_count(&self) -> usize {
        read(&self.sessions).len()
    }

    #[cfg(test)]
    pub(crate) fn session_tool_latency(&self, session_id: &SessionId) -> Option<LatencySummary> {
        read(&self.sessions).get(session_id).map(|state| state.tool_latency)
    }

    #[cfg(test)]
    pub(crate) fn session_agents(&self, session_id: &SessionId) -> Option<HashMap<AgentId, AgentNode>> {
        read(&self.sessions).get(session_id).map(|state| state.agents.clone())
    }

    pub(crate) fn global_tool_latency(&self) -> LatencySummary {
        self.global.tool_latency.snapshot()
    }
}

/// Read-only snapshots exposed to frontends and user extensions without depending on this crate.
///
/// Spec: OBS-API-03, PROTO-API-07, CTR-API-02
impl MetricsReader for MetricsCollector {
    fn global_snapshot(&self) -> AgentMetrics {
        self.global.snapshot()
    }

    fn session_snapshot(&self, session_id: &SessionId) -> Option<AgentMetrics> {
        read(&self.sessions).get(session_id).map(|state| state.metrics.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn session(id: &str) -> SessionId {
        SessionId(id.to_string())
    }

    fn agent(id: &str) -> AgentId {
        AgentId(id.to_string())
    }

    fn enabled() -> TrackingConfig {
        TrackingConfig::default()
    }

    fn disabled() -> TrackingConfig {
        TrackingConfig { token_usage: false, tool_latency: false, subagent_tree: false }
    }

    #[test]
    fn global_and_session_snapshots_aggregate_independently() {
        let metrics = MetricsCollector::new();
        let first = session("session-a");
        let second = session("session-b");
        metrics.record_session_created(&first);
        metrics.record_session_created(&second);

        let turn = TurnId("turn-a".to_string());
        metrics.record_turn_started(enabled(), &first, &agent("agent-a"));
        metrics.record_llm_usage(
            enabled(),
            &first,
            &agent("agent-a"),
            &turn,
            TokenUsage { input_tokens: 10, output_tokens: 4, ..TokenUsage::default() },
        );
        metrics.record_turn_completed(
            enabled(),
            &first,
            &agent("agent-a"),
            &turn,
            TurnCompletionStatus::Completed,
            TokenUsage { input_tokens: 10, output_tokens: 4, ..TokenUsage::default() },
        );
        metrics.record_tool_completed(enabled(), &first, false, 12);
        metrics.record_tool_completed(enabled(), &first, true, 1_200);
        metrics.record_subagent_spawned(
            enabled(),
            &first,
            &agent("agent-a"),
            &agent("agent-a-1"),
            1,
        );
        metrics.record_subagent_completed(
            enabled(),
            &first,
            &agent("agent-a-1"),
            TurnCompletionStatus::Completed,
            TokenUsage { input_tokens: 3, output_tokens: 2, ..TokenUsage::default() },
        );
        metrics.record_config_reload_succeeded();
        metrics.record_config_reload_failed();

        let first_snapshot = metrics.session_snapshot(&first).expect("session metrics");
        assert_eq!(first_snapshot.total_turns, 1);
        assert_eq!(first_snapshot.total_input_tokens, 10);
        assert_eq!(first_snapshot.total_output_tokens, 4);
        assert_eq!(first_snapshot.total_tool_calls, 2);
        assert_eq!(first_snapshot.failed_tool_calls, 1);
        assert_eq!(first_snapshot.total_subagents_spawned, 1);
        // Config reload counters are process-wide and therefore only in the global snapshot.
        assert_eq!(first_snapshot.config_reloads_succeeded, 0);
        assert_eq!(first_snapshot.config_reloads_failed, 0);

        let second_snapshot = metrics.session_snapshot(&second).expect("empty session metrics");
        assert_eq!(second_snapshot, AgentMetrics::default());

        let global = metrics.global_snapshot();
        assert_eq!(global.total_turns, 1);
        assert_eq!(global.total_input_tokens, 10);
        assert_eq!(global.total_output_tokens, 4);
        assert_eq!(global.total_tool_calls, 2);
        assert_eq!(global.failed_tool_calls, 1);
        assert_eq!(global.total_subagents_spawned, 1);
        assert_eq!(global.config_reloads_succeeded, 1);
        assert_eq!(global.config_reloads_failed, 1);

        let latency = metrics.session_tool_latency(&first).expect("latency");
        assert_eq!(latency.count, 2);
        assert_eq!(latency.total_ms, 1_212);
        assert_eq!(latency.max_ms, 1_200);
        assert_eq!(latency.average_ms(), 606);
        assert_eq!(latency.buckets[1], 1, "12ms falls into the <=50ms bucket");
        assert_eq!(latency.buckets[5], 1, "1200ms falls into the <=5000ms bucket");

        let agents = metrics.session_agents(&first).expect("agent tree");
        assert_eq!(agents.len(), 2);
        let child = agents.get(&agent("agent-a-1")).expect("child agent");
        assert_eq!(child.parent, Some(agent("agent-a")));
        assert_eq!(child.depth, 1);
        assert_eq!(child.status, Some(TurnCompletionStatus::Completed));
        assert_eq!(child.input_tokens, 3);
        assert_eq!(child.output_tokens, 2);

        assert!(metrics.session_snapshot(&session("missing")).is_none());
        assert_eq!(metrics.session_count(), 2);
    }

    #[test]
    fn turn_totals_are_authoritative_without_double_counting_llm_usage() {
        let metrics = MetricsCollector::new();
        let session_id = session("session-usage");
        let agent_id = agent("agent-usage");

        let reconciled = TurnId("turn-reconciled".to_string());
        metrics.record_llm_usage(
            enabled(),
            &session_id,
            &agent_id,
            &reconciled,
            TokenUsage { input_tokens: 5, output_tokens: 2, ..TokenUsage::default() },
        );
        metrics.record_turn_completed(
            enabled(),
            &session_id,
            &agent_id,
            &reconciled,
            TurnCompletionStatus::Completed,
            TokenUsage { input_tokens: 8, output_tokens: 3, ..TokenUsage::default() },
        );

        let unreported = TurnId("turn-unreported".to_string());
        metrics.record_turn_completed(
            enabled(),
            &session_id,
            &agent_id,
            &unreported,
            TurnCompletionStatus::ShortCircuited,
            TokenUsage { input_tokens: 4, output_tokens: 1, ..TokenUsage::default() },
        );

        let snapshot = metrics.session_snapshot(&session_id).expect("metrics");
        assert_eq!(snapshot.total_turns, 2);
        assert_eq!(snapshot.total_input_tokens, 12);
        assert_eq!(snapshot.total_output_tokens, 4);
        assert_eq!(metrics.global_snapshot().total_input_tokens, 12);
        assert_eq!(metrics.global_snapshot().total_output_tokens, 4);
    }

    #[test]
    fn llm_usage_after_turn_completion_is_not_double_counted() {
        let metrics = MetricsCollector::new();
        let session_id = session("session-order");
        let agent_id = agent("agent-order");
        let turn_id = TurnId("turn-order".to_string());
        let usage = TokenUsage { input_tokens: 10, output_tokens: 5, ..TokenUsage::default() };

        // Observer drains are per-topic, so the turn completion may be processed before the
        // LLM usage that belongs to it.
        metrics.record_turn_completed(
            enabled(),
            &session_id,
            &agent_id,
            &turn_id,
            TurnCompletionStatus::Completed,
            usage,
        );
        metrics.record_llm_usage(enabled(), &session_id, &agent_id, &turn_id, usage);

        let snapshot = metrics.session_snapshot(&session_id).expect("metrics");
        assert_eq!(snapshot.total_turns, 1);
        assert_eq!(snapshot.total_input_tokens, 10);
        assert_eq!(snapshot.total_output_tokens, 5);
        assert_eq!(metrics.global_snapshot().total_input_tokens, 10);
        assert_eq!(metrics.global_snapshot().total_output_tokens, 5);
    }

    #[test]
    fn sessions_sharing_agent_and_turn_ids_reconcile_independently() {
        let metrics = MetricsCollector::new();
        let agent_id = agent("agent-shared");
        let turn_id = TurnId("turn-shared".to_string());
        let first = session("session-shared-a");
        let second = session("session-shared-b");

        // Completion-first in session A.
        metrics.record_turn_completed(
            enabled(),
            &first,
            &agent_id,
            &turn_id,
            TurnCompletionStatus::Completed,
            TokenUsage { input_tokens: 10, output_tokens: 5, ..TokenUsage::default() },
        );
        // LLM-first in session B. If reconciliation state were keyed only by `(AgentId, TurnId)`
        // across the collector, session A's already-added total would suppress this usage.
        metrics.record_llm_usage(
            enabled(),
            &second,
            &agent_id,
            &turn_id,
            TokenUsage { input_tokens: 4, output_tokens: 2, ..TokenUsage::default() },
        );
        metrics.record_turn_completed(
            enabled(),
            &second,
            &agent_id,
            &turn_id,
            TurnCompletionStatus::Completed,
            TokenUsage { input_tokens: 4, output_tokens: 2, ..TokenUsage::default() },
        );

        let first_snapshot = metrics.session_snapshot(&first).expect("first session");
        assert_eq!(first_snapshot.total_turns, 1);
        assert_eq!(first_snapshot.total_input_tokens, 10);
        assert_eq!(first_snapshot.total_output_tokens, 5);

        let second_snapshot = metrics.session_snapshot(&second).expect("second session");
        assert_eq!(second_snapshot.total_turns, 1);
        assert_eq!(second_snapshot.total_input_tokens, 4);
        assert_eq!(second_snapshot.total_output_tokens, 2);

        let global = metrics.global_snapshot();
        assert_eq!(global.total_turns, 2);
        assert_eq!(global.total_input_tokens, 14);
        assert_eq!(global.total_output_tokens, 7);
    }

    #[test]
    fn disabled_tracking_ignores_tokens_latency_and_tree_updates() {
        let metrics = MetricsCollector::new();
        let tracking = disabled();

        let session_id = session("session-c");
        let agent_id = agent("agent-c");
        metrics.record_session_created(&session_id);
        metrics.record_turn_started(tracking, &session_id, &agent_id);
        metrics.record_llm_usage(
            tracking,
            &session_id,
            &agent_id,
            &TurnId("turn-c".to_string()),
            TokenUsage { input_tokens: 99, output_tokens: 1, ..TokenUsage::default() },
        );
        metrics.record_tool_completed(tracking, &session_id, true, 42);
        metrics.record_subagent_spawned(
            tracking,
            &session_id,
            &agent_id,
            &agent("child"),
            1,
        );

        let snapshot = metrics.session_snapshot(&session_id).expect("metrics");
        assert_eq!(snapshot.total_input_tokens, 0);
        assert_eq!(snapshot.total_output_tokens, 0);
        // Tool counts are always tracked; only the latency histogram is gated.
        assert_eq!(snapshot.total_tool_calls, 1);
        assert_eq!(snapshot.failed_tool_calls, 1);
        assert_eq!(snapshot.total_subagents_spawned, 1);
        assert_eq!(metrics.session_tool_latency(&session_id).expect("latency").count, 0);
        assert_eq!(metrics.global_tool_latency().count, 0);
        assert!(metrics.session_agents(&session_id).expect("agents").is_empty());
    }

    #[test]
    fn session_close_clears_agent_tree_but_keeps_aggregate_metrics() {
        let metrics = MetricsCollector::new();
        let session_id = session("session-d");
        let agent_id = agent("agent-d");
        metrics.record_session_created(&session_id);
        metrics.record_turn_started(enabled(), &session_id, &agent_id);
        metrics.record_subagent_spawned(enabled(), &session_id, &agent_id, &agent("child"), 1);

        metrics.record_session_closed(&session_id);

        let snapshot = metrics.session_snapshot(&session_id).expect("retained metrics");
        assert_eq!(snapshot.total_subagents_spawned, 1);
        assert!(metrics.session_agents(&session_id).expect("agents").is_empty());
    }
}
